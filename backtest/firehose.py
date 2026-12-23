# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""Firehose dataset loading.

Format (one row per trade, from the market-mirror firehose recorder):
    ts_ms,ticker,yes_price_decicents,count_fp,taker_side

`yes_price_decicents` is the trade price on the unified YES book in tenths
of a cent (210 = 21.0c). `taker_side` is the aggressor's side.

Harvestable-print semantics: a resting maker bid on side S fills when a
taker SELLS S into the book. On the unified book that means:
  - yes bid at p fills on prints with yes-price <= p AND taker_side == "no"
  - no  bid at q fills on prints with yes-price >= 100-q AND taker_side == "yes"

IMPORTANT: replaying prints against hypothetical resting orders yields an
UPPER BOUND on capture, and the captured subset is adversely selected (see
evaluate.py and the repository README). Treat every number downstream
accordingly.
"""
from __future__ import annotations

import gzip
import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Iterable, Iterator

_FAMILY_RE = re.compile(r"^(KX[A-Z0-9]+?)-")


@dataclass(frozen=True)
class Print:
    ts_ms: int
    ticker: str
    yes_price_c: float      # cents
    count: float            # contracts (fractional allowed)
    taker_side: str         # "yes" | "no"

    @property
    def family(self) -> str:
        m = _FAMILY_RE.match(self.ticker)
        return m.group(1) if m else self.ticker.split("-")[0]


def iter_prints(paths: Iterable[str]) -> Iterator[Print]:
    """Stream prints from one or more firehose CSV / CSV.GZ files, in order."""
    for path in paths:
        opener = gzip.open if str(path).endswith(".gz") else open
        with opener(path, "rt") as fh:
            for line in fh:
                parts = line.rstrip("\n").split(",")
                if len(parts) != 5:
                    continue
                try:
                    yield Print(int(parts[0]), parts[1],
                                float(parts[2]) / 10.0, float(parts[3]), parts[4])
                except ValueError:
                    continue


def harvestable(p: Print, max_cost_c: float = 10.0):
    """If this print would fill a resting dust bid, return (side, cost_c);
    else None. `cost_c` is what the resting maker paid per contract."""
    if p.yes_price_c <= max_cost_c and p.taker_side == "no":
        return ("yes", p.yes_price_c)
    if p.yes_price_c >= 100.0 - max_cost_c and p.taker_side == "yes":
        return ("no", 100.0 - p.yes_price_c)
    return None


def by_market(prints: Iterable[Print]) -> dict[str, list[Print]]:
    out: dict[str, list[Print]] = defaultdict(list)
    for p in prints:
        out[p.ticker].append(p)
    return out
