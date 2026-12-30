#!/usr/bin/env python3
"""Runs ON the VPC Controller to orchestrate pure-private workers via ephemeral /root/.ssh/id_ed25519."""
import argparse
import concurrent.futures
import json
import math
import os
import re
import subprocess
import time

DEFAULT_MANIFEST = "/opt/pvss-dkg/active_dkg_cluster.json"
DEFAULT_KEY = "/root/.ssh/id_ed25519"
BIN_DIR = "/opt/pvss-dkg/bin"


def load_manifest(path=DEFAULT_MANIFEST):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def ssh_w(ip, cmd, key=DEFAULT_KEY, timeout=180, check=True):
    opts = [
        "-i", key,
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=10",
        "-o", "LogLevel=ERROR",
    ]
    r = None
    for attempt in range(3):
        r = subprocess.run(["ssh"] + opts + [f"root@{ip}", cmd], text=True, capture_output=True, timeout=timeout, check=False)
        if r.returncode != 255 or attempt == 2:
            break
        time.sleep(1.5)
    if check and r.returncode != 0:
        raise RuntimeError(f"SSH worker {ip} failed ({r.returncode}): {cmd}\nstdout: {r.stdout}\nstderr: {r.stderr}")
    return r


def cmd_distribute(args):
    m = load_manifest(args.manifest)
    ctrl_ip = m["controller"]["private_ip"]
    workers = m["workers"]
    bundle = args.bundle
    serve_dir = os.path.dirname(bundle) or "/tmp"
    fname = os.path.basename(bundle)
    port = args.port
    pid_file = f"/tmp/dkg_http_{port}.pid"

    if os.path.exists(pid_file):
        subprocess.run(f"kill $(cat {pid_file}) 2>/dev/null || true; rm -f {pid_file}", shell=True, check=False)
    proc = subprocess.Popen(
        ["python3", "-m", "http.server", str(port), "--bind", ctrl_ip, "--directory", serve_dir],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    with open(pid_file, "w", encoding="utf-8") as pf:
        pf.write(str(proc.pid))
    time.sleep(0.5)
    try:
        url = f"http://{ctrl_ip}:{port}/{fname}"
        def pull(w):
            cmd = (
                f"mkdir -p /opt/pvss-dkg && "
                f"curl -fsS --retry 3 --retry-delay 1 -o /tmp/{fname} {url} && "
                f"tar -xzf /tmp/{fname} -C /opt/pvss-dkg && "
                f"chmod +x /opt/pvss-dkg/bin/worker_* /opt/pvss-dkg/*.py && "
                f"rm -f /tmp/{fname} && echo DIST_OK:{w['node_id']}"
            )
            return ssh_w(w["private_ip"], cmd, timeout=120).stdout.strip()
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(64, len(workers))) as ex:
            outs = list(ex.map(pull, workers))
        print(f"DISTRIBUTE_OK workers={len(outs)} ({outs[0]} .. {outs[-1]})", flush=True)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        if os.path.exists(pid_file):
            os.remove(pid_file)


def cmd_check_deps(args):
    m = load_manifest(args.manifest)
    workers = m["workers"]

    def check_ldd(w):
        cmd = r"""
set -e
missing=0
for b in /opt/pvss-dkg/bin/worker_*; do
  out=$(ldd "$b" 2>&1 || true)
  if echo "$out" | grep -q "not found"; then
    echo "MISSING $b:"
    echo "$out" | grep "not found"
    missing=1
  fi
done
df -h / | tail -n 1
exit $missing
"""
        r = ssh_w(w["private_ip"], cmd, timeout=60)
        return {"node_id": w["node_id"], "private_ip": w["private_ip"], "disk": r.stdout.strip().splitlines()[-1]}

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(64, len(workers))) as ex:
        ldd_rows = list(ex.map(check_ldd, workers))
    print(f"LDD_OK workers={len(ldd_rows)} sample_disk='{ldd_rows[0]['disk']}'", flush=True)

    w0 = workers[0]
    smoke = r"""
set -e
mkdir -p /tmp/dkg_dep_smoke
for b in worker_chunky worker_groth21_l16 worker_cgvss; do
  echo "=== $b ==="
  printf 'DEAL /tmp/dkg_dep_smoke/%s.bin 0\nVERIFY /tmp/dkg_dep_smoke/%s.bin 1\nQUIT\n' "$b" "$b" | \
    env RAYON_NUM_THREADS=1 /opt/pvss-dkg/bin/$b --n 16 --t 8 --seed 42
done
echo "=== worker_ghl21e ==="
/opt/pvss-dkg/bin/worker_ghl21e --gen-ctx /tmp/dkg_dep_smoke/ghl.ctx /tmp/dkg_dep_smoke/ghl.tx --n 16 --t 8 --seed 42
printf 'VERIFY /tmp/dkg_dep_smoke/ghl.tx 1\nQUIT\n' | /opt/pvss-dkg/bin/worker_ghl21e --role verifier --ctx-path /tmp/dkg_dep_smoke/ghl.ctx --n 16 --t 8
rm -rf /tmp/dkg_dep_smoke
echo "DEPS_SMOKE_ALL_OK"
"""
    r = ssh_w(w0["private_ip"], smoke, timeout=240)
    print(r.stdout, flush=True)
    report = {"ldd_workers": ldd_rows, "smoke_output": r.stdout}
    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)


def parse_ping(stdout):
    m = re.search(r"min/avg/max/mdev = ([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+)", stdout)
    loss = re.search(r"(\d+)% packet loss", stdout)
    return {
        "min_ms": float(m.group(1)) if m else None,
        "avg_ms": float(m.group(2)) if m else None,
        "max_ms": float(m.group(3)) if m else None,
        "mdev_ms": float(m.group(4)) if m else None,
        "loss_pct": int(loss.group(1)) if loss else -1,
    }


def parse_iperf_mbps(raw_json, key="sum_received"):
    data = json.loads(raw_json)
    end = data.get("end", {})
    if key in end and "bits_per_second" in end[key]:
        return round(end[key]["bits_per_second"] / 1e6, 2)
    if "sum_sent" in end and "bits_per_second" in end["sum_sent"]:
        return round(end["sum_sent"]["bits_per_second"] / 1e6, 2)
    return None


def parse_iperf_bidir(raw_json):
    data = json.loads(raw_json)
    end = data.get("end", {})
    tx = end.get("sum_sent", {}).get("bits_per_second")
    rx = end.get("sum_received", {}).get("bits_per_second")
    tx_b = end.get("sum_sent_bidir_reverse", {}).get("bits_per_second")
    rx_b = end.get("sum_received_bidir_reverse", {}).get("bits_per_second")
    return {
        "fwd_rx_mbps": round(rx / 1e6, 2) if rx else None,
        "fwd_tx_mbps": round(tx / 1e6, 2) if tx else None,
        "rev_rx_mbps": round(rx_b / 1e6, 2) if rx_b else None,
        "rev_tx_mbps": round(tx_b / 1e6, 2) if tx_b else None,
    }


def apply_tc_all(workers, ctrl_ip, bw_mbps, rtt_ms, jitter_ms=0.0):
    def one(w):
        cmd = (
            f"python3 /opt/pvss-dkg/eth0_tc_setup.py setup "
            f"--ctrl-ip {ctrl_ip} --bw-mbps {bw_mbps} --rtt-ms {rtt_ms} --jitter-ms {jitter_ms}"
        )
        return ssh_w(w["private_ip"], cmd, timeout=60).stdout.strip()
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(64, len(workers))) as ex:
        return list(ex.map(one, workers))


def teardown_tc_all(workers):
    def one(w):
        return ssh_w(w["private_ip"], "python3 /opt/pvss-dkg/eth0_tc_setup.py teardown", timeout=30, check=False).stdout.strip()
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(64, len(workers))) as ex:
        return list(ex.map(one, workers))


def cmd_verify_net(args):
    m = load_manifest(args.manifest)
    ctrl_ip = m["controller"]["private_ip"]
    workers = m["workers"]
    if len(workers) < 2:
        raise RuntimeError("Need at least 2 workers for verify-net")
    w0, w1 = workers[0], workers[1]
    profiles = [
        ("raw_unshaped", 0, 0.0, 0.0),
        ("lan_1000m_1ms", 1000, 1.0, 0.0),
        ("wan_100m_20ms", 100, 20.0, 2.0),
        ("lowbw_10m_20ms", 10, 20.0, 2.0),
        ("highrtt_100m_100ms", 100, 100.0, 3.0),
    ]
    rows = []
    ssh_w(w1["private_ip"], "pkill -f '[i]perf3 -s' 2>/dev/null || true", timeout=15, check=False)
    ssh_w(w1["private_ip"], "nohup iperf3 -s -D -p 5201 >/dev/null 2>&1", timeout=20)
    time.sleep(0.5)
    try:
        for name, bw, rtt, jit in profiles:
            apply_tc_all(workers, ctrl_ip, bw, rtt, jit)
            p_peer = parse_ping(ssh_w(w0["private_ip"], f"ping -c 10 -i 0.1 -q {w1['private_ip']}", timeout=30).stdout)
            p_ctrl_r = subprocess.run(["ping", "-c", "5", "-i", "0.1", "-q", w0["private_ip"]], text=True, capture_output=True, timeout=20, check=False)
            p_ctrl = parse_ping(p_ctrl_r.stdout)

            fwd_raw = ssh_w(w0["private_ip"], f"iperf3 -c {w1['private_ip']} -p 5201 -t 5 -J", timeout=30).stdout
            rev_raw = ssh_w(w0["private_ip"], f"iperf3 -c {w1['private_ip']} -p 5201 -t 5 -R -J", timeout=30).stdout
            bi_raw = ssh_w(w0["private_ip"], f"iperf3 -c {w1['private_ip']} -p 5201 -t 5 --bidir -J", timeout=30).stdout

            row = {
                "profile": name,
                "cfg_bw_mbps": bw,
                "cfg_rtt_ms": rtt,
                "cfg_jitter_ms": jit,
                "w0_zone": w0.get("zone_id"),
                "w1_zone": w1.get("zone_id"),
                "peer_ping": p_peer,
                "ctrl_ping": p_ctrl,
                "fwd_mbps": parse_iperf_mbps(fwd_raw),
                "rev_mbps": parse_iperf_mbps(rev_raw),
                "bidir": parse_iperf_bidir(bi_raw),
            }
            rows.append(row)
            print(json.dumps(row), flush=True)
    finally:
        ssh_w(w1["private_ip"], "pkill -f '[i]perf3 -s' 2>/dev/null || true", timeout=15, check=False)
        teardown_tc_all(workers)
        qdisc = ssh_w(w0["private_ip"], "tc qdisc show dev eth0", timeout=15).stdout.strip()
        print("CLEAN_QDISC:", qdisc.replace("\n", " | "), flush=True)

    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(rows, f, indent=2)


def cmd_smoke_dkg(args):
    m = load_manifest(args.manifest)
    ctrl_ip = m["controller"]["private_ip"]
    workers = m["workers"]
    n = len(workers)
    t = max(1, math.ceil(n / 2))
    dealers = ",".join(str(w["node_id"]) for w in workers)
    schemes = [s.strip() for s in args.schemes.split(",") if s.strip()]
    summaries = []

    apply_tc_all(workers, ctrl_ip, args.bw_mbps, args.rtt_ms, args.jitter_ms)
    try:
        for scheme in schemes:
            run_dir = f"/tmp/dkg_smoke/n{n}_{scheme}"
            worker_bin = f"{BIN_DIR}/worker_{scheme}"
            def launch(w):
                gid = w["node_id"]
                ssh_w(w["private_ip"], "pkill -f '[p]vss_net_node.py' 2>/dev/null || true", timeout=15, check=False)
                cmd = (
                    f"rm -rf {run_dir} && mkdir -p {run_dir}\n"
                    f"nohup bash -c \"ulimit -n 65536; exec env RAYON_NUM_THREADS=1 GOMAXPROCS=1 "
                    f"python3 /opt/pvss-dkg/pvss_net_node.py "
                    f"--manifest {args.manifest} --node-id {gid} --worker {worker_bin} "
                    f"--t {t} --seed 42 --dealers {dealers} --port 19000 "
                    f"--go-file {run_dir}/go.json --run-dir {run_dir} --timeout 180\" "
                    f"> {run_dir}/node_{gid}.log 2>&1 < /dev/null &\n"
                    f"echo LAUNCHED"
                )
                ssh_w(w["private_ip"], cmd, timeout=30)
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(workers)) as ex:
                list(ex.map(launch, workers))

            deadline = time.time() + 90
            while time.time() < deadline:
                cnt = sum(
                    1 for w in workers
                    if ssh_w(w["private_ip"], f"test -f {run_dir}/ready_{w['node_id']}.json", timeout=10, check=False).returncode == 0
                )
                if cnt == n:
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"Smoke {scheme}: not all nodes ready")

            go_payload = json.dumps({"start_at": time.time() + 1.5})
            for w in workers:
                ssh_w(w["private_ip"], f"printf '%s' '{go_payload}' > {run_dir}/go.json.tmp && mv {run_dir}/go.json.tmp {run_dir}/go.json", timeout=15)

            deadline = time.time() + 180
            while time.time() < deadline:
                cnt = sum(
                    1 for w in workers
                    if ssh_w(w["private_ip"], f"test -f {run_dir}/res_{w['node_id']}.json", timeout=10, check=False).returncode == 0
                )
                if cnt == n:
                    break
                time.sleep(0.5)
            else:
                raise RuntimeError(f"Smoke {scheme}: not all nodes finished")

            results = [json.loads(ssh_w(w["private_ip"], f"cat {run_dir}/res_{w['node_id']}.json", timeout=15).stdout) for w in workers]
            ok_nodes = sum(1 for r in results if r.get("ok"))
            ver_list = [v for r in results for v in r.get("verifies", [])]
            ver_ok = sum(1 for v in ver_list if v.get("ok"))
            summary = {
                "scheme": scheme,
                "n": n,
                "t": t,
                "k_dealers": n,
                "bw_mbps": args.bw_mbps,
                "rtt_ms": args.rtt_ms,
                "ok_nodes": ok_nodes,
                "verify_ok": ver_ok,
                "verify_total": len(ver_list),
                "bytes": results[0]["deal"]["bytes"] if results and results[0].get("deal") else 0,
                "e2e_max_ms": max((r["node_e2e_ms"] for r in results if r.get("node_e2e_ms") is not None), default=None),
                "errors": [e for r in results for e in r.get("errors", [])][:5],
            }
            summaries.append(summary)
            print("SMOKE_DKG:", json.dumps(summary), flush=True)
            if ok_nodes != n or ver_ok != n * (n - 1):
                raise RuntimeError(f"Smoke {scheme} failed: {summary}")
    finally:
        teardown_tc_all(workers)

    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(summaries, f, indent=2)



PROFILE_MAP = {
    "lan_1000m_rtt0": (1000, 0.0, 0.0),
    "wan_100m_rtt20": (100, 20.0, 0.0),
    "lowbw_10m_rtt20": (10, 20.0, 0.0),
    "wan_100m_rtt100": (100, 100.0, 0.0),
}


def pct_val(arr, q):
    if not arr:
        return None
    return arr[min(len(arr) - 1, int(round(q * (len(arr) - 1))))]


def avg_val(arr):
    return (sum(arr) / len(arr)) if arr else None


def cmd_run_dkg_suite(args):
    m = load_manifest(args.manifest)
    ctrl_ip = m["controller"]["private_ip"]
    workers = m["workers"]
    n = len(workers)
    t = max(1, n // 2)
    dealers = ",".join(str(w["node_id"]) for w in workers)
    profiles = [p.strip() for p in args.profiles.split(",") if p.strip()]
    schemes = [x.strip() for x in args.schemes.split(",") if x.strip()]
    out_dir = args.out_dir
    os.makedirs(out_dir, exist_ok=True)
    max_mw = min(64, n)

    clk = []
    for w in workers[:6]:
        r = ssh_w(w["private_ip"], "chronyc tracking 2>/dev/null | grep 'System time' || date +%s.%N", timeout=15, check=False)
        clk.append((w["node_id"], w.get("zone_id"), r.stdout.strip()))
    with open(os.path.join(out_dir, "clock_sync.json"), "w", encoding="utf-8") as f:
        json.dump(clk, f, indent=2)
    print("CLOCK_SYNC_SAMPLE:", clk[:3], flush=True)

    keys_cache = f"/opt/pvss-dkg/cgdkg_keys_{n}.bin"
    if "cgdkg" in schemes:
        print(f"Generating cgDKG key cache (n={n}) on Controller...", flush=True)
        r = subprocess.run(
            [f"{BIN_DIR}/worker_dkg_cgdkg", "--gen-keys", keys_cache, "--n", str(n), "--t", str(t), "--seed", "42"],
            text=True, capture_output=True, timeout=300, check=True,
        )
        print("  " + r.stdout.strip(), flush=True)
        pid_file = "/tmp/dkg_http_18890.pid"
        proc = subprocess.Popen(
            ["python3", "-m", "http.server", "18890", "--bind", ctrl_ip, "--directory", os.path.dirname(keys_cache)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        with open(pid_file, "w") as pf:
            pf.write(str(proc.pid))
        time.sleep(0.5)
        try:
            url = f"http://{ctrl_ip}:18890/{os.path.basename(keys_cache)}"
            def pull_k(w):
                ssh_w(w["private_ip"], f"curl -fsS --retry 3 --retry-delay 1 -o {keys_cache} {url}", timeout=90)
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                list(ex.map(pull_k, workers))
            print(f"  cgDKG key cache distributed to {n} workers.", flush=True)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
            if os.path.exists(pid_file):
                os.remove(pid_file)

    net_checks = []
    summaries = []
    case_idx = 0
    w0 = workers[0]
    w_same = workers[1] if len(workers) > 1 else w0
    w_cross = next((w for w in workers if w.get("zone_id") != w0.get("zone_id")), w_same)

    try:
        for pname in profiles:
            bw, rtt, jit = PROFILE_MAP[pname]
            print(f"\n=== PROFILE {pname} (bw={bw}Mbps, rtt={rtt}ms, jit={jit}ms) across {n} workers ===", flush=True)
            apply_tc_all(workers, ctrl_ip, bw, rtt, jit)

            ssh_w(w_cross["private_ip"], "pkill -f '[i]perf3 -s' 2>/dev/null || true", timeout=15, check=False)
            ssh_w(w_cross["private_ip"], "nohup iperf3 -s -D -p 5201 >/dev/null 2>&1", timeout=20)
            time.sleep(0.4)
            p_same = parse_ping(ssh_w(w0["private_ip"], f"ping -c 6 -i 0.1 -q {w_same['private_ip']}", timeout=25).stdout)
            p_cross = parse_ping(ssh_w(w0["private_ip"], f"ping -c 6 -i 0.1 -q {w_cross['private_ip']}", timeout=25).stdout)
            p_ctrl = parse_ping(subprocess.run(["ping", "-c", "5", "-i", "0.1", "-q", w0["private_ip"]], text=True, capture_output=True, timeout=20).stdout)
            ip_fwd = parse_iperf_mbps(ssh_w(w0["private_ip"], f"iperf3 -c {w_cross['private_ip']} -p 5201 -t 4 -J", timeout=30).stdout)
            ip_rev = parse_iperf_mbps(ssh_w(w0["private_ip"], f"iperf3 -c {w_cross['private_ip']} -p 5201 -t 4 -R -J", timeout=30).stdout)
            ssh_w(w_cross["private_ip"], "pkill -f '[i]perf3 -s' 2>/dev/null || true", timeout=15, check=False)
            nc = {
                "profile": pname, "cfg_bw_mbps": bw, "cfg_rtt_ms": rtt,
                "same_az_ping": p_same, "cross_az_ping": p_cross, "ctrl_ping": p_ctrl,
                "cross_az_fwd_mbps": ip_fwd, "cross_az_rev_mbps": ip_rev,
            }
            net_checks.append(nc)
            print("NET_CHECK:", json.dumps(nc), flush=True)
            with open(os.path.join(out_dir, "net_checks.json"), "w", encoding="utf-8") as f:
                json.dump(net_checks, f, indent=2)

            for scheme in schemes:
                worker_bin = f"{BIN_DIR}/worker_dkg_{scheme}"
                wargs = f"--worker-args '--keys-cache {keys_cache}'" if scheme == "cgdkg" else ""
                for rep in range(args.repeats):
                    seed = 100 + rep * 37
                    port = 19000 + case_idx
                    case_idx += 1
                    tag = f"n{n}_{scheme}_{pname}_r{rep}"
                    run_dir = f"/tmp/dkg_run/{tag}"
                    print(f"--- START {tag} (t={t}, K={n}, seed={seed}, port={port}) ---", flush=True)

                    t_launch = time.time()
                    def launch_w(w):
                        gid = w["node_id"]
                        ssh_w(w["private_ip"], "pkill -f '[d]kg_net_node.py' 2>/dev/null || true", timeout=15, check=False)
                        cmd = (
                            f"rm -rf {run_dir} && mkdir -p {run_dir}\n"
                            f"nohup bash -c \"ulimit -n 65536; exec env RAYON_NUM_THREADS=1 GOMAXPROCS=1 "
                            f"python3 /opt/pvss-dkg/dkg_net_node.py "
                            f"--manifest {args.manifest} --node-id {gid} --worker {worker_bin} {wargs} "
                            f"--t {t} --seed {seed} --dealers {dealers} --port {port} "
                            f"--go-file {run_dir}/go.json --run-dir {run_dir} --timeout {args.timeout}\" "
                            f"> {run_dir}/node_{gid}.log 2>&1 < /dev/null &\n"
                            f"echo LAUNCHED"
                        )
                        ssh_w(w["private_ip"], cmd, timeout=45)
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                        list(ex.map(launch_w, workers))

                    r_deadline = time.time() + 180
                    ready_cnt = 0
                    while time.time() < r_deadline:
                        def chk_r(w):
                            return 1 if ssh_w(w["private_ip"], f"test -f {run_dir}/ready_{w['node_id']}.json", timeout=15, check=False).returncode == 0 else 0
                        with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                            ready_cnt = sum(ex.map(chk_r, workers))
                        if ready_cnt >= n:
                            break
                        time.sleep(1.0)
                    ready_wait_s = round(time.time() - t_launch, 2)
                    if ready_cnt < n:
                        print(f"WARN {tag}: only {ready_cnt}/{n} ready after {ready_wait_s}s", flush=True)

                    start_at = time.time() + 4.0
                    go_payload = json.dumps({"start_at": start_at})
                    def write_go(w):
                        ssh_w(w["private_ip"], f"printf '%s' '{go_payload}' > {run_dir}/go.json.tmp && mv {run_dir}/go.json.tmp {run_dir}/go.json", timeout=20)
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                        list(ex.map(write_go, workers))

                    d_deadline = start_at + args.timeout + 60
                    done_cnt = 0
                    while time.time() < d_deadline:
                        def chk_d(w):
                            return 1 if ssh_w(w["private_ip"], f"test -f {run_dir}/res_{w['node_id']}.json", timeout=15, check=False).returncode == 0 else 0
                        with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                            done_cnt = sum(ex.map(chk_d, workers))
                        if done_cnt >= n:
                            break
                        time.sleep(2.5)

                    def fetch_res(w):
                        r = ssh_w(w["private_ip"], f"cat {run_dir}/res_{w['node_id']}.json 2>/dev/null || true", timeout=30, check=False)
                        s = r.stdout.strip()
                        return json.loads(s) if s.startswith("{") else None
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                        raw_res = [x for x in ex.map(fetch_res, workers) if x is not None]
                    raw_res.sort(key=lambda x: x["id"])

                    def clean_w(w):
                        ssh_w(w["private_ip"], f"rm -rf {run_dir}", timeout=20, check=False)
                    with concurrent.futures.ThreadPoolExecutor(max_workers=max_mw) as ex:
                        list(ex.map(clean_w, workers))

                    ok_nodes = sum(1 for x in raw_res if x.get("ok"))
                    ver_ok = sum(x.get("verify_ok", 0) for x in raw_res)
                    ver_tot = sum(x.get("verify_total", 0) for x in raw_res)
                    fins = [x["finalize"] for x in raw_res if x.get("finalize") and x["finalize"].get("ok")]
                    unique_pks = sorted(set(f.get("agg_pk_hex", "") for f in fins if f.get("agg_pk_hex")))
                    cons_nodes = sum(1 for f in fins if f.get("share_consistent"))
                    rss_vals = [f.get("peak_rss_kib", 0) / 1024.0 for f in fins if f.get("peak_rss_kib", 0) > 0]

                    deals = [x["deal"] for x in raw_res if x.get("deal")]
                    bcasts = [x["broadcast"] for x in raw_res if x.get("broadcast")]
                    bytes_val = deals[0]["bytes"] if deals else 0
                    deal_vals = [d["deal_ms"] for d in deals]
                    ser_vals = [d["ser_ms"] for d in deals]
                    send_durs = [b["send_duration_ms"] for b in bcasts if b.get("send_duration_ms") is not None]
                    all_recv = sorted(x["all_recv_done_ms"] for x in raw_res if x.get("all_recv_done_ms") is not None)
                    all_ver = sorted(x["all_verify_done_ms"] for x in raw_res if x.get("all_verify_done_ms") is not None)
                    e2e_vals = sorted(x["node_e2e_ms"] for x in raw_res if x.get("ok") and x.get("node_e2e_ms") is not None)

                    d_sums = [x["deser_sum_ms"] for x in raw_res if x.get("verify_ok", 0) > 0]
                    v_sums = [x["verify_sum_ms"] for x in raw_res if x.get("verify_ok", 0) > 0]
                    dec_sums = [x["decrypt_sum_ms"] for x in raw_res if x.get("verify_ok", 0) > 0]
                    agg_sums = [x["agg_step_sum_ms"] for x in raw_res if x.get("verify_ok", 0) > 0]
                    fin_vals = [f["finalize_ms"] for f in fins if f.get("finalize_ms") is not None]
                    setup_vals = [x["setup_ms"] for x in raw_res if x.get("setup_ms") is not None]
                    denom = max(1, n - 1)

                    summary = {
                        "case": tag, "scheme": scheme, "profile": pname,
                        "bw_mbps": bw, "rtt_ms": rtt, "n": n, "t": t, "rep": rep, "seed": seed,
                        "ready_wait_s": ready_wait_s, "ready_count": ready_cnt, "done_count": len(raw_res),
                        "ok_nodes": ok_nodes, "verify_ok": ver_ok, "verify_total": ver_tot,
                        "unique_agg_pks": len(unique_pks), "agg_pk_prefix": unique_pks[0][:16] if unique_pks else "",
                        "share_consistent_nodes": cons_nodes,
                        "setup_avg_ms": avg_val(setup_vals),
                        "bytes": bytes_val,
                        "logical_bcast_mib": round(n * bytes_val / (1024 ** 2), 3),
                        "app_unicast_mib": round(n * (n - 1) * bytes_val / (1024 ** 2), 3),
                        "eth0_tx_total_mib": round(sum(x.get("eth0_tx_bytes", 0) for x in raw_res) / (1024 ** 2), 3),
                        "eth0_rx_total_mib": round(sum(x.get("eth0_rx_bytes", 0) for x in raw_res) / (1024 ** 2), 3),
                        "tcp_retrans_total": sum(x.get("tcp_retrans_segs", 0) for x in raw_res),
                        "peak_rss_avg_mib": avg_val(rss_vals),
                        "peak_rss_max_mib": max(rss_vals) if rss_vals else None,
                        "deal_avg_ms": avg_val(deal_vals),
                        "deal_max_ms": max(deal_vals) if deal_vals else None,
                        "ser_avg_ms": avg_val(ser_vals),
                        "send_dur_avg_ms": avg_val(send_durs),
                        "send_dur_max_ms": max(send_durs) if send_durs else None,
                        "all_recv_med_ms": pct_val(all_recv, 0.5),
                        "all_recv_max_ms": max(all_recv) if all_recv else None,
                        "deser_avg_ms": (avg_val(d_sums) / denom) if d_sums else None,
                        "verify_avg_ms": (avg_val(v_sums) / denom) if v_sums else None,
                        "decrypt_avg_ms": (avg_val(dec_sums) / denom) if dec_sums else None,
                        "agg_step_avg_ms": (avg_val(agg_sums) / denom) if agg_sums else None,
                        "node_deser_sum_avg_ms": avg_val(d_sums),
                        "node_verify_sum_avg_ms": avg_val(v_sums),
                        "node_decrypt_sum_avg_ms": avg_val(dec_sums),
                        "node_agg_sum_avg_ms": avg_val(agg_sums),
                        "finalize_avg_ms": avg_val(fin_vals),
                        "all_verify_med_ms": pct_val(all_ver, 0.5),
                        "all_verify_max_ms": max(all_ver) if all_ver else None,
                        "e2e_med_ms": pct_val(e2e_vals, 0.5),
                        "e2e_p95_ms": pct_val(e2e_vals, 0.95),
                        "e2e_max_ms": max(e2e_vals) if e2e_vals else None,
                        "sample_errors": [e for x in raw_res for e in x.get("errors", [])][:5],
                    }
                    summaries.append(summary)
                    with open(os.path.join(out_dir, f"{tag}.json"), "w", encoding="utf-8") as f:
                        json.dump({"summary": summary, "nodes": raw_res}, f)
                    with open(os.path.join(out_dir, "summary.json"), "w", encoding="utf-8") as f:
                        json.dump(summaries, f, indent=2)
                    print("CASE_DONE:", json.dumps(summary), flush=True)
    finally:
        teardown_tc_all(workers)
        print("SUITE_TC_CLEANED", flush=True)
    print(f"DKG_SUITE_SAVED={out_dir}", flush=True)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)

    pd = sub.add_parser("distribute")
    pd.add_argument("--manifest", default=DEFAULT_MANIFEST)
    pd.add_argument("--bundle", default="/tmp/dkg_bundle.tar.gz")
    pd.add_argument("--port", type=int, default=18888)

    pc = sub.add_parser("check-deps")
    pc.add_argument("--manifest", default=DEFAULT_MANIFEST)
    pc.add_argument("--out", default="")

    pn = sub.add_parser("verify-net")
    pn.add_argument("--manifest", default=DEFAULT_MANIFEST)
    pn.add_argument("--out", default="")

    ps = sub.add_parser("smoke-dkg")
    ps.add_argument("--manifest", default=DEFAULT_MANIFEST)
    ps.add_argument("--schemes", default="groth21_l16,cgvss")
    ps.add_argument("--bw-mbps", type=int, default=100)
    ps.add_argument("--rtt-ms", type=float, default=20.0)
    ps.add_argument("--jitter-ms", type=float, default=2.0)
    ps.add_argument("--out", default="")

    pr = sub.add_parser("run-dkg-suite")
    pr.add_argument("--manifest", default=DEFAULT_MANIFEST)
    pr.add_argument("--profiles", default="lan_1000m_rtt0,wan_100m_rtt20")
    pr.add_argument("--schemes", default="groth21_l16,cgdkg")
    pr.add_argument("--repeats", type=int, default=3)
    pr.add_argument("--timeout", type=float, default=900.0)
    pr.add_argument("--out-dir", default="/tmp/dkg_results")

    args = p.parse_args()
    if args.cmd == "distribute":
        cmd_distribute(args)
    elif args.cmd == "check-deps":
        cmd_check_deps(args)
    elif args.cmd == "verify-net":
        cmd_verify_net(args)
    elif args.cmd == "smoke-dkg":
        cmd_smoke_dkg(args)
    elif args.cmd == "run-dkg-suite":
        cmd_run_dkg_suite(args)


if __name__ == "__main__":
    main()
