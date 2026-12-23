#!/usr/bin/env python3
# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
"""Reproduce the ATP dust study on the published firehose dataset — the
study whose backtest measured +125%/premium-$ and whose live probe went
0-for-78 settled markets. Both numbers are true. Understanding why is the
point of this example.

Usage:
    # download firehose_*.csv.gz from the dataset release into ./data first
    python -m backtest.examples.reproduce_dust_study data/firehose_*.csv.gz

Pipeline: load prints -> filter family -> fetch official results (keyless,
cached) -> ladder replay + capacity curve -> methodology guards.
"""
import sys

from backtest import evaluate, firehose, replay, results

FAMILY = "KXATPMATCH"


def main(paths):
    print(f"loading prints from {len(paths)} file(s)...")
    prints = [p for p in firehose.iter_prints(paths) if p.family == FAMILY]
    markets = firehose.by_market(prints)
    print(f"{len(prints):,} {FAMILY} prints across {len(markets):,} markets")

    res = results.fetch_results(markets.keys(), cache_path="atp_results.json")
    print(f"official results resolved for {len(res):,} markets")

    # --- Ladder replay (what a 1-lot resting book would have captured) ---
    ladder = replay.replay_ladder(markets, res)
    prem = sum(m.premium for m in ladder.values())
    pnl = sum(m.pnl for m in ladder.values())
    print(f"\nladder replay: {len(ladder)} settled fill-markets | "
          f"premium ${prem:.2f} | PnL ${pnl:+.2f} | EV/$ {pnl/prem:+.3f}")

    # --- Capacity curve (does the edge survive size?) ---
    print("\ncapacity curve (per-print cap -> EV/$):")
    for cap, (p, e, evd) in replay.capacity_curve(markets, res).items():
        print(f"  cap {cap!s:>5}: premium ${p:>12,.0f} | EV/$ {evd:+.3f}")

    # --- Methodology guards ---
    pnls = [m.pnl for m in ladder.values()]
    print(f"\ntop-5% market concentration: "
          f"{evaluate.top_share(pnls, 0.05):.0%} of gross-positive")

    # Pre-registered falsification math for a hypothetical live probe on
    # this book (deduplicate mirror markets: same match = same bet).
    win_prob_by_deepest = {1: .053, 2: .077, 3: .122, 4: .143, 5: .172,
                           6: .189, 7: .195, 8: .195, 9: .195, 10: .195}
    deepest = {}
    for t, m in ladder.items():
        match_key = t.rsplit("-", 1)[0]
        d = min(r for _, r, _ in m.fills)
        deepest[match_key] = min(deepest.get(match_key, 99), d)
    probs = [win_prob_by_deepest[min(10, d)] for d in deepest.values()]
    exp, p_zero = evaluate.expected_wins(probs)
    print(f"\nlive-probe pre-registration: {len(probs)} independent matches, "
          f"expected wins {exp:.1f}, P(zero)={p_zero:.1%}")
    print("=> declare the falsification line BEFORE the probe: zero wins "
          "with expected >= 3.0 falsifies at ~95% confidence.")
    print("\nRemember: everything above is an UPPER BOUND on live capture. "
          "The live version of this exact study went 0-for-78.")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
