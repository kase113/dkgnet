#!/usr/bin/env python3
"""Direct eth0 bidirectional tc shaping (egress HTB+netem, ingress IFB HTB+fq_codel) with Controller exemption."""
import argparse
import subprocess


def run(cmd, check=True):
    r = subprocess.run(cmd, text=True, capture_output=True, check=False)
    if check and r.returncode != 0:
        raise RuntimeError(f"cmd failed ({r.returncode}): {' '.join(cmd)}\nstdout: {r.stdout}\nstderr: {r.stderr}")
    return r


def detect_nic():
    r = run(["ip", "-o", "-4", "route", "show", "to", "default"])
    for line in r.stdout.splitlines():
        parts = line.split()
        if "dev" in parts:
            return parts[parts.index("dev") + 1]
    return "eth0"


def burst_for_bw(bw_mbps):
    if bw_mbps <= 0 or bw_mbps >= 500:
        return ("256k", "512k")
    if bw_mbps >= 50:
        return ("128k", "256k")
    return ("32k", "64k")


def build_commands(nic, ctrl_ip, bw_mbps, rtt_ms, jitter_ms=0.0, vpc_cidr="10.0.0.0/16"):
    """Return ordered list of shell command argument lists for egress + optional IFB ingress shaping."""
    cmds = []
    if bw_mbps <= 0 and rtt_ms <= 0:
        return cmds

    burst, cburst = burst_for_bw(bw_mbps)
    peer_rate = bw_mbps if bw_mbps > 0 else 10000

    # Egress on nic: default 1:10 unshaped (Controller / SSH / non-VPC), 1:20 shaped VPC peer traffic
    cmds.extend([
        ["tc", "qdisc", "replace", "dev", nic, "root", "handle", "1:", "htb", "default", "10"],
        ["tc", "class", "add", "dev", nic, "parent", "1:", "classid", "1:10", "htb",
         "rate", "10000mbit", "ceil", "10000mbit", "burst", "256k", "cburst", "512k"],
        ["tc", "class", "add", "dev", nic, "parent", "1:", "classid", "1:20", "htb",
         "rate", f"{peer_rate}mbit", "ceil", f"{peer_rate}mbit", "burst", burst, "cburst", cburst],
    ])
    if rtt_ms > 0:
        one_way = rtt_ms / 2.0
        netem = ["tc", "qdisc", "add", "dev", nic, "parent", "1:20", "handle", "20:",
                 "netem", "delay", f"{one_way:.2f}ms"]
        if jitter_ms > 0:
            netem.append(f"{jitter_ms:.2f}ms")
        netem.extend(["limit", "20000"])
        cmds.append(netem)
    else:
        cmds.append(["tc", "qdisc", "add", "dev", nic, "parent", "1:20", "handle", "20:", "fq_codel"])

    cmds.extend([
        ["tc", "filter", "add", "dev", nic, "protocol", "ip", "parent", "1:0", "prio", "1",
         "u32", "match", "ip", "dst", f"{ctrl_ip}/32", "flowid", "1:10"],
        ["tc", "filter", "add", "dev", nic, "protocol", "ip", "parent", "1:0", "prio", "2",
         "u32", "match", "ip", "dst", vpc_cidr, "flowid", "1:20"],
    ])

    # Ingress on ifb0 (only when bandwidth limit is active)
    if bw_mbps > 0:
        cmds.extend([
            ["tc", "qdisc", "add", "dev", nic, "handle", "ffff:", "ingress"],
            ["tc", "filter", "add", "dev", nic, "parent", "ffff:", "protocol", "ip", "prio", "1",
             "u32", "match", "ip", "src", f"{ctrl_ip}/32", "action", "pass"],
            ["tc", "filter", "add", "dev", nic, "parent", "ffff:", "protocol", "ip", "prio", "2",
             "u32", "match", "ip", "src", vpc_cidr, "action", "mirred", "egress", "redirect", "dev", "ifb0"],
            ["tc", "qdisc", "replace", "dev", "ifb0", "root", "handle", "1:", "htb", "default", "10"],
            ["tc", "class", "add", "dev", "ifb0", "parent", "1:", "classid", "1:10", "htb",
             "rate", f"{bw_mbps}mbit", "ceil", f"{bw_mbps}mbit", "burst", burst, "cburst", cburst],
            ["tc", "qdisc", "add", "dev", "ifb0", "parent", "1:10", "handle", "10:", "fq_codel"],
        ])
    return cmds


def teardown(nic):
    run(["tc", "qdisc", "del", "dev", nic, "root"], check=False)
    run(["tc", "qdisc", "del", "dev", nic, "ingress"], check=False)
    run(["tc", "qdisc", "del", "dev", "ifb0", "root"], check=False)
    run(["ip", "link", "set", "ifb0", "down"], check=False)


def setup(nic, ctrl_ip, bw_mbps, rtt_ms, jitter_ms, vpc_cidr):
    for mod in ["sch_netem", "sch_htb", "sch_fq_codel", "cls_u32", "ifb", "act_mirred"]:
        run(["modprobe", mod], check=False)
    for k, v in [
        ("net.core.rmem_max", "16777216"),
        ("net.core.wmem_max", "16777216"),
        ("net.ipv4.tcp_rmem", "4096 131072 16777216"),
        ("net.ipv4.tcp_wmem", "4096 131072 16777216"),
        ("net.core.somaxconn", "4096"),
        ("net.ipv4.tcp_max_syn_backlog", "4096"),
        ("net.core.netdev_max_backlog", "16384"),
    ]:
        run(["sysctl", "-q", "-w", f"{k}={v}"], check=False)

    teardown(nic)
    if bw_mbps <= 0 and rtt_ms <= 0:
        print(f"ETH0_TC_CLEAN nic={nic}")
        return

    if bw_mbps > 0:
        if run(["ip", "link", "show", "ifb0"], check=False).returncode != 0:
            run(["ip", "link", "add", "ifb0", "type", "ifb"])
        run(["ip", "link", "set", "ifb0", "up"])

    for cmd in build_commands(nic, ctrl_ip, bw_mbps, rtt_ms, jitter_ms, vpc_cidr):
        run(cmd)

    print(f"ETH0_TC_OK nic={nic} ctrl={ctrl_ip} bw_mbps={bw_mbps} rtt_ms={rtt_ms} jitter_ms={jitter_ms}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["setup", "teardown"])
    p.add_argument("--ctrl-ip", default="10.0.1.250")
    p.add_argument("--bw-mbps", type=int, default=0)
    p.add_argument("--rtt-ms", type=float, default=0.0)
    p.add_argument("--jitter-ms", type=float, default=0.0)
    p.add_argument("--vpc-cidr", default="10.0.0.0/16")
    p.add_argument("--nic", default="")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    nic = args.nic or ("eth0" if args.dry_run else detect_nic())
    if args.dry_run:
        if args.action == "teardown":
            print(f"TEARDOWN nic={nic}")
            return
        cmds = build_commands(nic, args.ctrl_ip, args.bw_mbps, args.rtt_ms, args.jitter_ms, args.vpc_cidr)
        for c in cmds:
            print(" ".join(c))
        return

    if args.action == "teardown":
        teardown(nic)
        print(f"ETH0_TC_TEARDOWN_OK nic={nic}")
    else:
        setup(nic, args.ctrl_ip, args.bw_mbps, args.rtt_ms, args.jitter_ms, args.vpc_cidr)


if __name__ == "__main__":
    main()
