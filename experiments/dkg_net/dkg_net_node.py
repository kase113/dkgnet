#!/usr/bin/env python3
"""Full single-round NI-DKG node runner: DEAL -> Broadcast -> Pipeline(VERIFY+DECRYPT+AGG) -> FINALIZE."""
import argparse
import asyncio
import json
import os
import random
import resource
import shlex
import struct
import subprocess
import time

HDR_FMT = "!III"  # dealer_id, payload_len, flags
HDR_LEN = struct.calcsize(HDR_FMT)


def r3(val):
    return round(val, 3) if val is not None else None


def raise_nofile(target=65536):
    try:
        _soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        new_hard = max(hard, target) if hard != resource.RLIM_INFINITY else hard
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, new_hard))
    except Exception:
        pass


def read_net_counters(nic="eth0"):
    tx = rx = 0
    try:
        with open(f"/sys/class/net/{nic}/statistics/tx_bytes", "r") as f:
            tx = int(f.read().strip())
        with open(f"/sys/class/net/{nic}/statistics/rx_bytes", "r") as f:
            rx = int(f.read().strip())
    except Exception:
        pass
    retrans = 0
    try:
        with open("/proc/net/snmp", "r") as f:
            lines = f.read().splitlines()
        for i in range(len(lines) - 1):
            if lines[i].startswith("Tcp:") and lines[i + 1].startswith("Tcp:"):
                hdr = lines[i].split()
                vals = lines[i + 1].split()
                if "RetransSegs" in hdr:
                    retrans = int(vals[hdr.index("RetransSegs")])
                break
    except Exception:
        pass
    return (tx, rx, retrans)


class WorkerClient:
    def __init__(self, binary, n, t, seed, node_id, extra_args=None):
        env = os.environ.copy()
        env["RAYON_NUM_THREADS"] = "1"
        env["GOMAXPROCS"] = "1"
        cmd = [binary, "--n", str(n), "--t", str(t), "--seed", str(seed), "--node-id", str(node_id)]
        if extra_args:
            cmd.extend(extra_args)
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=env,
        )
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read()
            raise RuntimeError(f"Worker exited before ready: {err}")
        self.ready_info = json.loads(line)
        if not self.ready_info.get("ready"):
            raise RuntimeError(f"Worker bad ready message: {line}")

    def cmd(self, text):
        self.proc.stdin.write(text + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read()
            raise RuntimeError(f"Worker died on '{text}': {err}")
        return json.loads(line)

    def close(self):
        try:
            self.proc.stdin.write("QUIT\n")
            self.proc.stdin.flush()
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()


async def send_one(peer, port, my_id, payload, t0, timeout_s, send_sem):
    ip = peer["overlay_ip"]
    pid = peer["id"]
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            async with send_sem:
                reader, writer = await asyncio.open_connection(ip, port)
                hdr = struct.pack(HDR_FMT, my_id, len(payload), 0)
                writer.write(hdr)
                writer.write(payload)
                await writer.drain()
                ack = await asyncio.wait_for(reader.readexactly(1), timeout=timeout_s)
                writer.close()
                await writer.wait_closed()
                if ack != b"\x01":
                    raise RuntimeError(f"bad ack from {pid}: {ack!r}")
                return (pid, (time.time() - t0) * 1000.0, None)
        except (ConnectionRefusedError, OSError, asyncio.TimeoutError) as e:
            last_err = str(e)
            await asyncio.sleep(0.05)
    return (pid, None, f"send timeout to {pid}: {last_err}")


async def run_node(args):
    raise_nofile(65536)
    with open(args.manifest, "r", encoding="utf-8") as f:
        manifest = json.load(f)
    nodes = manifest["nodes"]
    me = nodes[args.node_id]
    n = len(nodes)
    t = args.t
    dealer_ids = set(int(x) for x in args.dealers.split(",") if x.strip() != "")
    expected_from = dealer_ids - {args.node_id}
    run_dir = args.run_dir
    os.makedirs(run_dir, exist_ok=True)

    extra_args = shlex.split(args.worker_args) if args.worker_args else []
    loop = asyncio.get_running_loop()
    worker = await loop.run_in_executor(
        None, WorkerClient, args.worker, n, t, args.seed, args.node_id, extra_args
    )

    worker_lock = asyncio.Lock()
    deal_done_evt = asyncio.Event()
    if args.node_id not in dealer_ids:
        deal_done_evt.set()

    recv_queue = asyncio.Queue()
    received_set = set()

    async def handle_conn(reader, writer):
        try:
            hdr = await reader.readexactly(HDR_LEN)
            dealer_id, plen, _flags = struct.unpack(HDR_FMT, hdr)
            data = await reader.readexactly(plen)
            recv_at = time.time()
            writer.write(b"\x01")
            await writer.drain()
            if dealer_id not in expected_from or dealer_id in received_set:
                return
            received_set.add(dealer_id)
            rx_path = os.path.join(run_dir, f"rx_{args.node_id}_from_{dealer_id}.bin")
            with open(rx_path, "wb") as rf:
                rf.write(data)
            await recv_queue.put({
                "dealer_id": dealer_id,
                "path": rx_path,
                "bytes": plen,
                "recv_at": recv_at,
            })
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(handle_conn, me["overlay_ip"], args.port, backlog=2048)

    ready_path = os.path.join(run_dir, f"ready_{args.node_id}.json")
    with open(ready_path, "w", encoding="utf-8") as rf:
        json.dump({"id": args.node_id, "setup_ms": worker.ready_info["setup_ms"]}, rf)

    wait_deadline = time.monotonic() + max(180.0, args.timeout)
    start_at = None
    while time.monotonic() < wait_deadline:
        if os.path.exists(args.go_file):
            try:
                with open(args.go_file, "r", encoding="utf-8") as gf:
                    start_at = float(json.load(gf)["start_at"])
                break
            except Exception:
                pass
        await asyncio.sleep(0.1)
    if start_at is None:
        raise RuntimeError(f"Timed out waiting for go-file: {args.go_file}")

    while True:
        rem = start_at - time.time()
        if rem <= 0:
            break
        await asyncio.sleep(min(rem, 0.2))

    tx0, rx0, ret0 = read_net_counters(args.nic)
    t0 = start_at
    result = {
        "id": args.node_id,
        "scheme": worker.ready_info["scheme"],
        "setup_ms": r3(worker.ready_info["setup_ms"]),
        "is_dealer": args.node_id in dealer_ids,
        "deal": None,
        "broadcast": None,
        "verify_ok": 0,
        "verify_total": len(expected_from),
        "deser_sum_ms": 0.0,
        "verify_sum_ms": 0.0,
        "decrypt_sum_ms": 0.0,
        "agg_step_sum_ms": 0.0,
        "all_recv_done_ms": None,
        "all_verify_done_ms": None,
        "finalize": None,
        "node_e2e_ms": None,
        "eth0_tx_bytes": 0,
        "eth0_rx_bytes": 0,
        "tcp_retrans_segs": 0,
        "ok": True,
        "errors": [],
    }

    async def dealer_task():
        tx_path = os.path.join(run_dir, f"tx_{args.node_id}.bin")
        payload = None
        dresp = None
        try:
            async with worker_lock:
                dresp = await loop.run_in_executor(
                    None, worker.cmd, f"DEAL {tx_path} {args.node_id}"
                )
            if not dresp.get("ok"):
                result["ok"] = False
                result["errors"].append(str(dresp))
                return
            with open(tx_path, "rb") as tf:
                payload = tf.read()
        finally:
            try:
                if os.path.exists(tx_path):
                    os.remove(tx_path)
            except OSError:
                pass
            deal_done_evt.set()

        deal_done_ms = (time.time() - t0) * 1000.0
        result["deal"] = {
            "deal_ms": r3(dresp["deal_ms"]),
            "ser_ms": r3(dresp["ser_ms"]),
            "bytes": dresp["bytes"],
            "deal_done_ms": r3(deal_done_ms),
        }
        peers = [p for p in nodes if p["id"] != args.node_id]
        random.Random(args.seed * 10007 + args.node_id).shuffle(peers)
        send_start_ms = (time.time() - t0) * 1000.0
        send_sem = asyncio.Semaphore(64)
        outcomes = await asyncio.gather(
            *[send_one(p, args.port, args.node_id, payload, t0, args.timeout, send_sem) for p in peers]
        )
        send_done_ms = (time.time() - t0) * 1000.0
        errs = [e for _, _, e in outcomes if e is not None]
        if errs:
            result["ok"] = False
            result["errors"].extend(errs[:5])
        ack_times = [ms for _, ms, e in outcomes if e is None and ms is not None]
        result["broadcast"] = {
            "peers": len(peers),
            "acked": len(ack_times),
            "send_duration_ms": r3(send_done_ms - send_start_ms),
            "first_ack_ms": r3(min(ack_times)) if ack_times else None,
            "last_ack_ms": r3(max(ack_times)) if ack_times else None,
        }

    async def recv_verify_task():
        if not expected_from:
            return
        await deal_done_evt.wait()
        max_recv_ms = 0.0
        for _ in range(len(expected_from)):
            info = await asyncio.wait_for(recv_queue.get(), timeout=args.timeout)
            did = info["dealer_id"]
            recv_done_ms = (info["recv_at"] - t0) * 1000.0
            if recv_done_ms > max_recv_ms:
                max_recv_ms = recv_done_ms
            try:
                async with worker_lock:
                    vresp = await loop.run_in_executor(
                        None, worker.cmd, f"VERIFY {info['path']} {args.node_id}"
                    )
            finally:
                try:
                    if os.path.exists(info["path"]):
                        os.remove(info["path"])
                except OSError:
                    pass
            if vresp.get("ok"):
                result["verify_ok"] += 1
                result["deser_sum_ms"] += float(vresp.get("deser_ms") or 0.0)
                result["verify_sum_ms"] += float(vresp.get("verify_ms") or 0.0)
                result["decrypt_sum_ms"] += float(vresp.get("decrypt_ms") or 0.0)
                result["agg_step_sum_ms"] += float(vresp.get("agg_step_ms") or 0.0)
            else:
                result["ok"] = False
                result["errors"].append(f"verify {did}: {vresp}")
        result["all_recv_done_ms"] = r3(max_recv_ms)
        result["all_verify_done_ms"] = r3((time.time() - t0) * 1000.0)

    try:
        tasks = [recv_verify_task()]
        if args.node_id in dealer_ids:
            tasks.append(dealer_task())
        await asyncio.gather(*tasks)

        async with worker_lock:
            fresp = await loop.run_in_executor(None, worker.cmd, f"FINALIZE {args.node_id}")
        result["node_e2e_ms"] = r3((time.time() - t0) * 1000.0)
        result["deser_sum_ms"] = r3(result["deser_sum_ms"])
        result["verify_sum_ms"] = r3(result["verify_sum_ms"])
        result["decrypt_sum_ms"] = r3(result["decrypt_sum_ms"])
        result["agg_step_sum_ms"] = r3(result["agg_step_sum_ms"])
        result["finalize"] = fresp
        if not fresp.get("ok") or not fresp.get("share_consistent"):
            result["ok"] = False
            result["errors"].append(f"finalize failed: {fresp}")
    except Exception as e:
        result["ok"] = False
        result["errors"].append(repr(e))
    finally:
        tx1, rx1, ret1 = read_net_counters(args.nic)
        result["eth0_tx_bytes"] = max(0, tx1 - tx0)
        result["eth0_rx_bytes"] = max(0, rx1 - rx0)
        result["tcp_retrans_segs"] = max(0, ret1 - ret0)
        server.close()
        await server.wait_closed()
        worker.close()
        with open(os.path.join(run_dir, f"res_{args.node_id}.json"), "w", encoding="utf-8") as rf:
            json.dump(result, rf)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", required=True)
    p.add_argument("--node-id", type=int, required=True)
    p.add_argument("--worker", required=True)
    p.add_argument("--worker-args", default="")
    p.add_argument("--t", type=int, required=True)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dealers", required=True)
    p.add_argument("--port", type=int, default=19000)
    p.add_argument("--go-file", required=True)
    p.add_argument("--run-dir", required=True)
    p.add_argument("--timeout", type=float, default=900.0)
    p.add_argument("--nic", default="eth0")
    args = p.parse_args()
    asyncio.run(run_node(args))


if __name__ == "__main__":
    main()
