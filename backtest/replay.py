# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""Passive-fill ladder replay over firehose prints.

Simulates resting maker dust ladders (both sides, configurable band and
lots) against recorded prints, settles against official results, and
reports EV per premium dollar plus capacity curves by per-print cap.

THE CAVEAT THAT MUST TRAVEL WITH EVERY NUMBER FROM THIS MODULE:
print-replay EV of passive fills is an UPPER BOUND. Live capture is a
biased sample of the tape — sweeps deep enough to reach real resting
orders skew toward true one-way moves. A book this module scored at
+125%/premium-$ went 0-for-78 live. Use evaluate.expected_wins() to
pre-register a falsification line, run a small live probe, and believe
the probe.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

from .firehose import Print, harvestable


@dataclass
class LadderConfig:
    band_lo_c: int = 1
    band_hi_c: int = 10
    lots_per_rung: float = 1.0
    per_print_cap: float | None = None   # None = rung-limited (one-shot fills)


@dataclass
class MarketResult:
    ticker: str
    premium: float = 0.0          # dollars paid
    payout: float = 0.0           # dollars received at settlement
    fills: list = field(default_factory=list)   # (side, cost_c, lots)

    @property
    def pnl(self) -> float:
        return self.payout - self.premium


def replay_ladder(prints_by_market: dict[str, list[Print]],
                  results: dict[str, str],
                  cfg: LadderConfig = LadderConfig()) -> dict[str, MarketResult]:
    """One-shot ladder semantics: each (side, rung) fills at most
    `lots_per_rung` per market, on the first print at-or-through it."""
    out: dict[str, MarketResult] = {}
    for ticker, prints in prints_by_market.items():
        res = results.get(ticker)
        if res not in ("yes", "no"):
            continue
        mr = MarketResult(ticker)
        filled: set[tuple[str, int]] = set()
        for p in sorted(prints, key=lambda x: x.ts_ms):
            h = harvestable(p, max_cost_c=cfg.band_hi_c)
            if h is None:
                continue
            side, cost = h
            for rung in range(max(cfg.band_lo_c, int(cost + 0.999)),
                              cfg.band_hi_c + 1):
                key = (side, rung)
                if key in filled:
                    continue
                filled.add(key)
                lots = cfg.lots_per_rung
                mr.premium += rung * lots / 100.0
                mr.fills.append((side, rung, lots))
                if res == side:
                    mr.payout += lots
        if mr.fills:
            out[ticker] = mr
    return out


def replay_per_print(prints_by_market, results, cap: float,
                     max_cost_c: float = 10.0):
    """Per-print capture semantics (capacity-curve mode): take
    min(print size, cap) of EVERY harvestable print. Returns
    (total_premium, total_ev, ev_per_dollar)."""
    prem = ev = 0.0
    for ticker, prints in prints_by_market.items():
        res = results.get(ticker)
        if res not in ("yes", "no"):
            continue
        for p in prints:
            h = harvestable(p, max_cost_c)
            if h is None:
                continue
            side, cost = h
            take = min(p.count, cap)
            prem += cost * take / 100.0
            ev += ((100.0 - cost) if res == side else -cost) * take / 100.0
    return prem, ev, (ev / prem if prem else 0.0)


def capacity_curve(prints_by_market, results,
                   caps=(1, 10, 50, 100, 500, float("inf"))):
    """EV/$ by per-print cap — where an edge thins with size, and whether
    large prints are informed (EV/$ falls) or mechanical (it holds)."""
    return {cap: replay_per_print(prints_by_market, results, cap)
            for cap in caps}
