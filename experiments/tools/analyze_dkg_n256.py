#!/usr/bin/env python3
"""Zero-dependency summary script for the n = 256 NI-DKG baseline results."""
import json
import math
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RESULTS_ROOT = ROOT / "results" / "dkg_n256"

RUN_FILES = [
    ("Groth21 LAN (r0)", RESULTS_ROOT / "lan_groth21_r0_r1" / "n256_groth21_l16_lan_1000m_rtt0_r0.json"),
    ("Groth21 LAN (r1)", RESULTS_ROOT / "lan_groth21_r0_r1" / "n256_groth21_l16_lan_1000m_rtt0_r1.json"),
    ("Groth21 WAN", RESULTS_ROOT / "wan_100m_rtt20_r0" / "n256_groth21_l16_wan_100m_rtt20_r0.json"),
    ("cgDKG LAN (r0)", RESULTS_ROOT / "lan_cgdkg_r0" / "n256_cgdkg_lan_1000m_rtt0_r0.json"),
    ("cgDKG WAN", RESULTS_ROOT / "wan_100m_rtt20_r0" / "n256_cgdkg_wan_100m_rtt20_r0.json"),
]


def pct(vals, p):
    s = sorted(vals)
    k = (len(s) - 1) * p / 100.0
    f, c = math.floor(k), math.ceil(k)
    return s[f] if f == c else s[f] + (s[c] - s[f]) * (k - f)


def main():
    print("=== n = 256 NI-DKG Baseline Summary (Extreme Spot >Med+3% filtered) ===")
    header = (
        f"{'Run':18s} | {'Valid':7s} | {'Deal(ms)':>8s} | {'Ser(ms)':>7s} | "
        f"{'Recv(s)':>7s} | {'Deser(s)':>8s} | {'Verify(s)':>9s} | {'Dec(s)':>6s} | "
        f"{'Clean E2E (s)':>16s} | {'Clean/Raw Max':>14s}"
    )
    print(header)
    print("-" * len(header))

    traffic_rows = []
    for label, fp in RUN_FILES:
        data = json.loads(fp.read_text(encoding="utf-8"))
        nodes = data["nodes"]
        summary = data["summary"]
        e2e_s = [r["node_e2e_ms"] / 1000.0 for r in nodes]
        med = pct(e2e_s, 50)
        clean = [r for r in nodes if (r["node_e2e_ms"] / 1000.0) <= med * 1.03]

        c_e2e = [r["node_e2e_ms"] / 1000.0 for r in clean]
        c_deal = statistics.mean(r["deal"]["deal_ms"] for r in clean)
        c_ser = statistics.mean(r["deal"]["ser_ms"] for r in clean)
        c_recv = statistics.mean(r["all_recv_done_ms"] / 1000.0 for r in clean)
        c_deser = statistics.mean(r["deser_sum_ms"] / 1000.0 for r in clean)
        c_ver = statistics.mean(r["verify_sum_ms"] / 1000.0 for r in clean)
        c_dec = statistics.mean(r["decrypt_sum_ms"] / 1000.0 for r in clean)
        c_agg = statistics.mean(r["agg_step_sum_ms"] for r in clean)
        c_fin = statistics.mean(r["finalize"]["finalize_ms"] for r in clean)
        verify_ok = sum(r["verify_ok"] for r in nodes)
        verify_tot = sum(r["verify_total"] for r in nodes)
        dropped = sorted(
            [(r["id"], round(r["node_e2e_ms"] / 1000.0, 2)) for r in nodes if r["node_e2e_ms"] / 1000.0 > med * 1.03],
            key=lambda x: -x[1],
        )

        print(
            f"{label:18s} | {len(clean):3d}/{len(nodes):<3d} | {c_deal:8.1f} | {c_ser:7.1f} | "
            f"{c_recv:7.2f} | {c_deser:8.2f} | {c_ver:9.2f} | {c_dec:6.2f} | "
            f"{statistics.mean(c_e2e):6.2f} +/- {statistics.stdev(c_e2e):4.2f}  | "
            f"{max(c_e2e):6.2f}/{max(e2e_s):6.2f}"
        )

        tx_mib = sum(r["eth0_tx_bytes"] for r in nodes) / (1024 ** 2)
        rx_mib = sum(r["eth0_rx_bytes"] for r in nodes) / (1024 ** 2)
        retrans = sum(r["tcp_retrans_segs"] for r in nodes)
        setup_s = statistics.mean(r["setup_ms"] / 1000.0 for r in nodes)
        rss_max = max(r["finalize"]["peak_rss_kib"] / 1024.0 for r in nodes)
        b_sz = nodes[0]["deal"]["bytes"]
        n = len(nodes)
        c_logical_mib = (n * b_sz) / (1024 ** 2)
        c_send_mib = (n * (n - 1) * b_sz) / (1024 ** 2)
        traffic_rows.append(
            f"{label:18s} | {b_sz:7d} B ({b_sz/1024:6.2f} KiB) | "
            f"log={c_logical_mib:5.2f} MiB | send={c_send_mib:8.2f} MiB | "
            f"eth0={tx_mib:7.1f}/{rx_mib:7.1f} MiB | ret={retrans:6d} | "
            f"setup={setup_s:5.2f}s | rss={rss_max:5.1f} MiB | "
            f"ver={verify_ok}/{verify_tot} | pks={summary.get('unique_agg_pks')} | "
            f"agg={c_agg:5.1f}ms fin={c_fin:4.2f}ms | dropped={dropped}"
        )

    print("\n=== Traffic, Resources & Integrity Checks ===")
    for row in traffic_rows:
        print(row)


if __name__ == "__main__":
    main()
