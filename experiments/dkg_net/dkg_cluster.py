#!/usr/bin/env python3
"""WSL-side orchestrator for 1 Public Controller + N Pure-Private Workers (direct eth0 tc)."""
import argparse
import base64
import concurrent.futures
import json
import math
import os
import sys
from pathlib import Path
import time
import uuid

DKG_DIR = Path(__file__).resolve().parent
RESULTS_DIR = Path(os.environ.get("PVSS_RESULTS_DIR", str(DKG_DIR.parents[1] / "results")))
sys.path.insert(0, str(DKG_DIR))
from aliyun_helpers import call_ecs, load_infra, scp_to, ssh

STATE_PATH = str(DKG_DIR / "active_dkg_cluster.json")


def load_state():
    with open(STATE_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def wait_running(ids, need_pub=False, timeout=300):
    deadline = time.time() + timeout
    while time.time() < deadline:
        found = []
        for i in range(0, len(ids), 100):
            res = call_ecs("DescribeInstances", {"InstanceIds": json.dumps(ids[i:i + 100]), "PageSize": 100})
            found.extend(res.get("Instances", {}).get("Instance", []))
        if len(found) == len(ids):
            ok = True
            for inst in found:
                if inst.get("Status") != "Running":
                    ok = False
                    break
                if need_pub and not (inst.get("PublicIpAddress", {}).get("IpAddress") or []):
                    ok = False
                    break
            if ok:
                return found
        time.sleep(4)
    raise RuntimeError(f"Timed out waiting for {len(ids)} instances Running (need_pub={need_pub})")


def cmd_launch(args):
    infra = load_infra()
    pem = infra["pem_path"]
    slim_img = infra.get("slim_worker_image_id")
    if not slim_img:
        raise RuntimeError("Missing slim_worker_image_id in ~/.pvss_sz_infra.json; run build_slim_image.py first")
    zones = [z.strip() for z in args.zones.split(",") if z.strip()]

    ctrl_zone = zones[0]
    c_params = {
        "ZoneId": ctrl_zone,
        "ImageId": infra["custom_image_id"],
        "InstanceType": args.ctrl_type,
        "SecurityGroupId": infra["ctrl_sg_id"],
        "VSwitchId": infra["vswitches"][ctrl_zone]["id"],
        "KeyPairName": infra["key_pair_name"],
        "InstanceName": "dkg-ctrl",
        "HostName": "dkg-ctrl",
        "InstanceChargeType": "PostPaid",
        "InternetChargeType": "PayByTraffic",
        "InternetMaxBandwidthOut": 50,
        "SystemDisk.Category": "cloud_essd",
        "SystemDisk.PerformanceLevel": "PL0",
        "SystemDisk.Size": 80,
        "Amount": 1,
        "ClientToken": str(uuid.uuid4()),
    }
    if args.spot:
        c_params["SpotStrategy"] = "SpotAsPriceGo"
    ctrl_id = call_ecs("RunInstances", c_params)["InstanceIdSets"]["InstanceIdSet"][0]
    print(f"CTRL_LAUNCHED={ctrl_id} zone={ctrl_zone}", flush=True)
    ctrl_inst = wait_running([ctrl_id], need_pub=True)[0]
    ctrl_pub = ctrl_inst["PublicIpAddress"]["IpAddress"][0]
    ctrl_priv = ctrl_inst["VpcAttributes"]["PrivateIpAddress"]["IpAddress"][0]

    for _ in range(36):
        if ssh(ctrl_pub, pem, "true", timeout=15, check=False).returncode == 0:
            break
        time.sleep(3)
    else:
        raise RuntimeError("Controller SSH timeout")

    ssh(ctrl_pub, pem, "rm -f /root/.ssh/id_ed25519 /root/.ssh/id_ed25519.pub && ssh-keygen -t ed25519 -N '' -f /root/.ssh/id_ed25519 >/dev/null")
    eph_pub = ssh(ctrl_pub, pem, "cat /root/.ssh/id_ed25519.pub").stdout.strip()
    user_data_sh = (
        "#!/bin/bash\n"
        "mkdir -p /root/.ssh && chmod 700 /root/.ssh\n"
        f"echo '{eph_pub}' >> /root/.ssh/authorized_keys\n"
        "chmod 600 /root/.ssh/authorized_keys\n"
    )
    user_data_b64 = base64.b64encode(user_data_sh.encode("utf-8")).decode("ascii")

    worker_ids = []
    remaining = args.workers
    z_idx = 0
    batch = 0
    zone_quotas = []
    for zi, z in enumerate(zones):
        q = args.workers // len(zones) + (1 if zi < (args.workers % len(zones)) else 0)
        while q > 0:
            take = min(q, 100)
            zone_quotas.append((z, take))
            q -= take
    for zone, cnt in zone_quotas:
        w_params = {
            "ZoneId": zone,
            "ImageId": slim_img,
            "InstanceType": args.worker_type,
            "SecurityGroupId": infra["worker_sg_id"],
            "VSwitchId": infra["vswitches"][zone]["id"],
            "KeyPairName": infra["key_pair_name"],
            "InstanceName": f"dkg-w-b{batch}",
            "HostName": f"dkg-w{batch}",
            "InstanceChargeType": "PostPaid",
            "SystemDisk.Category": "cloud_essd",
            "SystemDisk.PerformanceLevel": "PL0",
            "SystemDisk.Size": 20,
            "UserData": user_data_b64,
            "Amount": cnt,
            "UniqueSuffix": "true",
            "ClientToken": str(uuid.uuid4()),
        }
        if args.spot:
            w_params["SpotStrategy"] = "SpotAsPriceGo"
        res = call_ecs("RunInstances", w_params)
        ids = res["InstanceIdSets"]["InstanceIdSet"]
        worker_ids.extend(ids)
        batch += 1
        print(f"WORKERS_BATCH_{batch} count={len(ids)} zone={zone} (no public IP)", flush=True)

    w_insts = wait_running(worker_ids, need_pub=False)
    w_insts.sort(key=lambda x: (x["ZoneId"], x["InstanceId"]))
    workers = []
    nodes = []
    for idx, inst in enumerate(w_insts):
        priv = inst["VpcAttributes"]["PrivateIpAddress"]["IpAddress"][0]
        pub_list = inst.get("PublicIpAddress", {}).get("IpAddress", [])
        if pub_list:
            raise RuntimeError(f"Worker {inst['InstanceId']} unexpectedly got public IP {pub_list}")
        workers.append({
            "node_id": idx,
            "instance_id": inst["InstanceId"],
            "zone_id": inst["ZoneId"],
            "instance_type": inst["InstanceType"],
            "private_ip": priv,
        })
        nodes.append({
            "id": idx,
            "host_idx": idx,
            "region_idx": 0,
            "region": inst["ZoneId"],
            "overlay_ip": priv,
        })

    manifest = {
        "n": len(workers),
        "pem_path": pem,
        "controller": {
            "instance_id": ctrl_id,
            "zone_id": ctrl_zone,
            "instance_type": args.ctrl_type,
            "public_ip": ctrl_pub,
            "private_ip": ctrl_priv,
        },
        "workers": workers,
        "nodes": nodes,
        "slim_worker_image_id": slim_img,
    }
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    ssh(ctrl_pub, pem, "mkdir -p /opt/pvss-dkg/bin")
    scp_to(ctrl_pub, pem, [STATE_PATH], "/opt/pvss-dkg/active_dkg_cluster.json")

    check_py = (
        "python3 - << 'EOF'\n"
        "import json, subprocess, time, concurrent.futures\n"
        "m = json.load(open('/opt/pvss-dkg/active_dkg_cluster.json'))\n"
        "def chk(w):\n"
        "    for _ in range(30):\n"
        "        r = subprocess.run(['ssh','-i','/root/.ssh/id_ed25519','-o','StrictHostKeyChecking=no',"
        "'-o','UserKnownHostsFile=/dev/null','-o','ConnectTimeout=5','-o','LogLevel=ERROR',"
        "f\"root@{w['private_ip']}\",'true'], capture_output=True)\n"
        "        if r.returncode == 0: return f\"OK:{w['node_id']}:{w['private_ip']}:{w['zone_id']}\"\n"
        "        time.sleep(3)\n"
        "    raise RuntimeError(f\"Private SSH timeout on {w}\")\n"
        "with concurrent.futures.ThreadPoolExecutor(max_workers=min(64,len(m['workers']))) as ex:\n"
        "    for msg in ex.map(chk, m['workers']): print(msg)\n"
        "EOF"
    )
    print(ssh(ctrl_pub, pem, check_py, timeout=180).stdout, flush=True)
    print(f"LAUNCH_COMPLETE ctrl={ctrl_pub}({ctrl_priv}) workers={len(workers)} (0 public IPs)", flush=True)


def cmd_deploy(_args):
    st = load_state()
    pem = st["pem_path"]
    ctrl_pub = st["controller"]["public_ip"]

    ssh(ctrl_pub, pem,
        "mkdir -p /opt/pvss-dkg/bin /opt/pvss-bench/aptos-core/crates/aptos-dkg/examples "
        "/opt/pvss-bench/groth21-rs/examples /opt/pvss-bench/cgdkg_artifact/examples")
    scp_to(ctrl_pub, pem, [f"{DKG_DIR}/worker_dkg_groth21.rs"], "/opt/pvss-bench/groth21-rs/examples/dkg_worker.rs")
    scp_to(ctrl_pub, pem, [f"{DKG_DIR}/worker_dkg_cgdkg.rs"], "/opt/pvss-bench/cgdkg_artifact/examples/dkg_worker.rs")
    scp_to(ctrl_pub, pem, [
        f"{DKG_DIR}/dkg_net_node.py",
        f"{DKG_DIR}/eth0_tc_setup.py",
        f"{DKG_DIR}/ctrl_runner.py",
        STATE_PATH,
    ], "/opt/pvss-dkg/")

    build_cmd = r"""
set -euo pipefail
export PATH=/usr/local/go/bin:$HOME/.cargo/bin:$PATH
rm -f /opt/pvss-dkg/bin/worker_dkg_*

cd /opt/pvss-bench/groth21-rs
CARGO_BUILD_JOBS=$(nproc) cargo build --offline --release --example dkg_worker
cp target/release/examples/dkg_worker /opt/pvss-dkg/bin/worker_dkg_groth21_l16

cd /opt/pvss-bench/cgdkg_artifact
CARGO_BUILD_JOBS=$(nproc) RUSTFLAGS="-A warnings" cargo build --offline --release --example dkg_worker
cp target/release/examples/dkg_worker /opt/pvss-dkg/bin/worker_dkg_cgdkg

chmod +x /opt/pvss-dkg/bin/worker_dkg_* /opt/pvss-dkg/*.py

rm -rf /tmp/dkg_bin_smoke && mkdir -p /tmp/dkg_bin_smoke
for s in groth21_l16 cgdkg; do
  echo "=== SMOKE $s (n=4, t=2) ==="
  python3 - << PY
import json, subprocess
bin_p = "/opt/pvss-dkg/bin/worker_dkg_$s"
ws = []
for i in range(4):
    p = subprocess.Popen([bin_p, "--n", "4", "--t", "2", "--seed", "77", "--node-id", str(i)],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    r = json.loads(p.stdout.readline())
    assert r["ready"], r
    ws.append(p)
for i, p in enumerate(ws):
    p.stdin.write(f"DEAL /tmp/dkg_bin_smoke/${s}_{i}.bin {i}\n"); p.stdin.flush()
    d = json.loads(p.stdout.readline()); assert d["ok"], d
for i, p in enumerate(ws):
    for j in range(4):
        if i == j: continue
        p.stdin.write(f"VERIFY /tmp/dkg_bin_smoke/${s}_{j}.bin {i}\n"); p.stdin.flush()
        v = json.loads(p.stdout.readline()); assert v["ok"], v
pks = set()
for i, p in enumerate(ws):
    p.stdin.write(f"FINALIZE {i}\n"); p.stdin.flush()
    f = json.loads(p.stdout.readline()); assert f["ok"] and f["count"] == 4 and f["share_consistent"], f
    pks.add(f["agg_pk_hex"])
    p.stdin.write("QUIT\n"); p.stdin.flush(); p.wait(5)
assert len(pks) == 1, f"PK mismatch: {pks}"
print("SMOKE_CONSISTENT_OK", "$s", "pk=", list(pks)[0][:16])
PY
done
rm -rf /tmp/dkg_bin_smoke

tar -czf /tmp/dkg_bundle.tar.gz -C /opt/pvss-dkg bin dkg_net_node.py eth0_tc_setup.py active_dkg_cluster.json
ls -lh /opt/pvss-dkg/bin/ /tmp/dkg_bundle.tar.gz
"""
    print(ssh(ctrl_pub, pem, build_cmd, timeout=600).stdout, flush=True)
    print(ssh(ctrl_pub, pem, "python3 /opt/pvss-dkg/ctrl_runner.py distribute --bundle /tmp/dkg_bundle.tar.gz", timeout=240).stdout, flush=True)
    print("DEPLOY_COMPLETE", flush=True)


def cmd_verify(_args):
    st = load_state()
    pem = st["pem_path"]
    ctrl_pub = st["controller"]["public_ip"]
    ts = time.strftime("%Y%m%d-%H%M%S")
    out_dir = str(RESULTS_DIR / f"dkg-net-verify-{ts}")
    os.makedirs(out_dir, exist_ok=True)

    r_deps = ssh(ctrl_pub, pem, "python3 /opt/pvss-dkg/ctrl_runner.py check-deps --out /tmp/deps.json", timeout=300)
    print("=== CHECK-DEPS ===\n" + r_deps.stdout, flush=True)
    r_net = ssh(ctrl_pub, pem, "python3 /opt/pvss-dkg/ctrl_runner.py verify-net --out /tmp/net.json", timeout=300)
    print("=== VERIFY-NET ===\n" + r_net.stdout, flush=True)
    r_smk = ssh(ctrl_pub, pem, "python3 /opt/pvss-dkg/ctrl_runner.py smoke-dkg --out /tmp/smoke.json", timeout=300)
    print("=== SMOKE-DKG ===\n" + r_smk.stdout, flush=True)

    for name in ["deps.json", "net.json", "smoke.json"]:
        raw = ssh(ctrl_pub, pem, f"cat /tmp/{name}", timeout=30).stdout
        with open(os.path.join(out_dir, name), "w", encoding="utf-8") as f:
            f.write(raw)
    print(f"VERIFY_SAVED={out_dir}", flush=True)


def cmd_destroy(_args):
    st = load_state()
    ids = [st["controller"]["instance_id"]] + [w["instance_id"] for w in st["workers"]]
    def del_one(iid):
        last_err = None
        for attempt in range(8):
            try:
                call_ecs("DeleteInstance", {"InstanceId": iid, "Force": "true"})
                return f"OK:{iid}"
            except Exception as e:
                last_err = str(e)
                if "InvalidInstanceId.NotFound" in last_err:
                    return f"GONE:{iid}"
                time.sleep(2 + attempt)
        return f"WARN:{iid}:{last_err}"
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        msgs = list(ex.map(del_one, ids))
    ok_cnt = sum(1 for m in msgs if m.startswith(("OK:", "GONE:")))
    print(f"Delete requested: {ok_cnt}/{len(ids)}", flush=True)
    for m in msgs:
        if m.startswith("WARN:"):
            print("  " + m, flush=True)
    deadline = time.time() + 300
    while time.time() < deadline:
        res = call_ecs("DescribeInstances", {"PageSize": 100})
        total = int(res.get("TotalCount", len(res.get("Instances", {}).get("Instance", []))))
        if total == 0:
            print("REGION_CHECK remaining=0", flush=True)
            print("ALL_DESTROYED_OK (0 remaining in cn-shenzhen)", flush=True)
            return
        print(f"Waiting for termination... {total} remaining", flush=True)
        time.sleep(5)
    raise RuntimeError(f"Instances still remaining in cn-shenzhen: {total}")



def cmd_run_dkg_suite(args):
    st = load_state()
    pem = st["pem_path"]
    ctrl_pub = st["controller"]["public_ip"]
    ts = time.strftime("%Y%m%d-%H%M%S")
    remote_out = f"/tmp/dkg_n{st['n']}_{ts}"
    local_out = str(RESULTS_DIR / f"dkg-n{st['n']}-{ts}")
    os.makedirs(local_out, exist_ok=True)
    cmd = (
        f"python3 -u /opt/pvss-dkg/ctrl_runner.py run-dkg-suite "
        f"--profiles {args.profiles} --schemes {args.schemes} "
        f"--repeats {args.repeats} --timeout {args.timeout} --out-dir {remote_out}"
    )
    print(f"REMOTE_OUT={remote_out} LOCAL_OUT={local_out}", flush=True)
    import subprocess as sp
    p = sp.Popen(
        ["ssh", "-i", pem, "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
         "-o", "ServerAliveInterval=20", "-o", "LogLevel=ERROR", f"root@{ctrl_pub}", cmd],
        stdout=sp.PIPE, stderr=sp.STDOUT, text=True, bufsize=1,
    )
    for line in p.stdout:
        print(line, end="", flush=True)
    rc = p.wait()
    sp.run(
        ["scp", "-r", "-i", pem, "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
         "-o", "LogLevel=ERROR", f"root@{ctrl_pub}:{remote_out}/.", local_out],
        check=False,
    )
    print(f"RESULTS_PULLED={local_out} (rc={rc})", flush=True)
    if rc != 0:
        raise RuntimeError(f"run-dkg-suite exited with rc={rc}")


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)

    pl = sub.add_parser("launch")
    pl.add_argument("--workers", type=int, required=True)
    pl.add_argument("--worker-type", default="ecs.g8i.large")
    pl.add_argument("--ctrl-type", default="ecs.g8i.2xlarge")
    pl.add_argument("--zones", default="cn-shenzhen-c,cn-shenzhen-d")
    pl.add_argument("--spot", action="store_true")

    sub.add_parser("deploy")
    sub.add_parser("verify")
    prs = sub.add_parser("run-dkg-suite")
    prs.add_argument("--profiles", default="lan_1000m_rtt0,wan_100m_rtt20")
    prs.add_argument("--schemes", default="groth21_l16,cgdkg")
    prs.add_argument("--repeats", type=int, default=3)
    prs.add_argument("--timeout", type=float, default=900.0)
    sub.add_parser("destroy")

    args = p.parse_args()
    if args.cmd == "launch":
        cmd_launch(args)
    elif args.cmd == "deploy":
        cmd_deploy(args)
    elif args.cmd == "verify":
        cmd_verify(args)
    elif args.cmd == "run-dkg-suite":
        cmd_run_dkg_suite(args)
    elif args.cmd == "destroy":
        cmd_destroy(args)


if __name__ == "__main__":
    main()
