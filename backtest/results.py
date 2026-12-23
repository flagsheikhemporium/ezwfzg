# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
"""Official settlement results, fetched keylessly and cached locally.

Kalshi market GETs are public (no authentication). Results are the ground
truth every backtest must settle against — never infer outcomes from prices.
"""
from __future__ import annotations

import json
import os
import time
import urllib.request

API = "https://api.elections.kalshi.com/trade-api/v2"


def fetch_results(tickers, cache_path="results_cache.json",
                  pace_s: float = 0.12, verbose: bool = True) -> dict[str, str]:
    """Return {ticker: "yes"|"no"} for settled markets. Unsettled/unknown
    tickers are omitted. Batches via the list endpoint, falls back to
    per-ticker GETs (finalized markets are not always returned by the
    filtered list endpoint), caches to disk."""
    cache: dict[str, str] = {}
    if os.path.exists(cache_path):
        try:
            cache = json.load(open(cache_path))
        except Exception:
            cache = {}

    missing = [t for t in dict.fromkeys(tickers) if t not in cache]
    for i, ticker in enumerate(missing):
        try:
            with urllib.request.urlopen(f"{API}/markets/{ticker}", timeout=10) as r:
                mk = json.load(r).get("market", {})
            if mk.get("result") in ("yes", "no"):
                cache[ticker] = mk["result"]
        except Exception:
            pass
        if verbose and i and i % 200 == 0:
            print(f"  results: {i}/{len(missing)} fetched")
            json.dump(cache, open(cache_path, "w"))
        time.sleep(pace_s)

    json.dump(cache, open(cache_path, "w"))
    return cache
