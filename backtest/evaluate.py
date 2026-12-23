# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
"""Methodology guards — the anti-phantom-edge machinery, as code.

Every function here exists because a plausible-looking edge died without
it. Run ALL of them before believing a backtest; pre-register the
falsification line before running anything live.
"""
from __future__ import annotations

import math
from collections import defaultdict


def train_holdout(items, key=lambda x: x["day"], frac: float = 0.7):
    """Chronological split. An edge must hold on BOTH sides; a conditioning
    scheme that flips sign between halves is a regime bet, not an edge."""
    days = sorted({key(x) for x in items})
    cut = days[int(len(days) * frac)]
    return ([x for x in items if key(x) < cut],
            [x for x in items if key(x) >= cut], cut)


def per_period(items, value, key=lambda x: x["day"]):
    """Per-day (or per-fold) breakdown. If performance is still climbing in
    late periods the strategy is data-limited; if one period carries the
    aggregate, see top_share()."""
    agg = defaultdict(float)
    for x in items:
        agg[key(x)] += value(x)
    return dict(sorted(agg.items()))


def top_share(pnls, top_frac: float = 0.01) -> float:
    """Share of gross-positive PnL carried by the top `top_frac` of units.
    High concentration means the 'edge' is a few outlier events — check
    whether those events are structural or luck before shipping."""
    vals = sorted(pnls, reverse=True)
    n = max(1, int(len(vals) * top_frac))
    pos = sum(v for v in vals if v > 0)
    return sum(vals[:n]) / pos if pos > 0 else 0.0


def expected_wins(per_unit_win_probs) -> tuple[float, float]:
    """(expected wins, P(zero wins)) for a set of independent binary
    positions with the given win probabilities.

    THIS is how you pre-register a falsification line for a
    lottery-payoff book: compute expected wins on YOUR OWN fill
    composition (not a blended average — composition matters enormously),
    and declare in advance the settled count at which zero observed wins
    falsifies at your chosen confidence (e.g. expected >= 3.0 for P<5%).
    Deduplicate mirror/complement markets first: they are the same bet.

    Also remember settlement-order selection: losers settle fast (the
    collapse ends the event), winners settle late. Never call a verdict
    on the fast-settling prefix.
    """
    probs = list(per_unit_win_probs)
    exp = sum(probs)
    p_zero = math.prod(1.0 - p for p in probs) if probs else 1.0
    return exp, p_zero


def walk_forward(items, feature, threshold, value,
                 key=lambda x: x["day"]):
    """Evaluate a feature-conditioned rule strictly walk-forward: for each
    period, the rule may only use information available before it. Returns
    per-period (conditioned value, unconditioned value) pairs so the rule
    must beat baseline consistently, not on average."""
    out = []
    for day in sorted({key(x) for x in items}):
        todays = [x for x in items if key(x) == day]
        cond = [x for x in todays if feature(x) >= threshold]
        out.append((day,
                    sum(value(x) for x in cond),
                    sum(value(x) for x in todays)))
    return out
