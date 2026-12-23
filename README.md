> 📈 **free trading signals — daily picks** — [subscribe here](https://194-242-56-10.sslip.io/m/gh)

# kalshi-stack

A reference implementation of production trading infrastructure for
[Kalshi](https://kalshi.com), the CFTC-regulated event exchange. It was built
and hardened against the live venue, then generalized and open-sourced.

This is **infrastructure, not alpha**. It gives you a protocol-correct
market-data mirror, a realistic paper-trading engine, an authenticated
execution client, and the operational safety rails that automated trading
actually requires. What you trade with it is up to you.

## What's inside

```
crates/
  kalshi-client/    Authenticated Trade API v2 client (Rust)
  market-mirror/    WebSocket order book mirror + paper exchange (Rust)
backtest/
  Python replay toolkit for the firehose dataset (stdlib-only, keyless)
ops/
  circuit_breaker.py   Account-level drawdown halt, scheduler-driven
deployment/
  market-mirror.service   systemd unit template
```

### `kalshi-client` — execution

- **RSA-PSS request signing** (`KALSHI-ACCESS-*` headers) with key caching,
  correct query-string stripping from the signature path, and clock-skew-safe
  timestamps.
- **Order placement via the v2 `events/orders` endpoint**, including the
  unified yes-book mapping (`BUY NO @ q` ⇄ `ask @ 100−q`), fixed-point price
  strings, `post_only`, and self-trade prevention.
- **Truthful cancels.** `cancel_order_checked` distinguishes *cancelled* /
  *already gone (filled or expired)* / *failed* — three outcomes your
  order-management loop must handle differently. A 404 is not a cancel.
- **Exchange-shard routing.** Kalshi shards its matching engines
  (`exchange_index`); collateral, orders, reads, and cancels are all
  per-shard. Every call here routes the index consistently from
  `KALSHI_EXCHANGE_INDEX`. Getting this wrong is the most expensive bug in
  this repo's history: cancels aimed at the wrong shard return 404, and if you
  swallow the 404, your re-anchoring loop stacks live orders forever.
- **Intra-account transfers** between shards, balances with per-shard
  breakdown, positions, fills, settlements, official market results, and
  rate-limit tier discovery.

### `market-mirror` — market data and paper trading

A long-running daemon that maintains live order books for the markets you
track and exposes them — plus a simulated exchange — over a local HTTP API.

- **Protocol-correct WebSocket v2 handling**, incorporating protocol lessons
  that each cost real debugging time: one subscription per channel
  (re-subscribing errors), `update_subscription` for add/remove, **full-stream
  sequence-number discipline** with quarantine and in-band `get_snapshot`
  recovery on gaps, terminal-error classification, and fixed-point (`*_fp`,
  dollar-string) message parsing alongside legacy formats.
- **Exact quantities via centi-lot integers.** Fractional contract counts
  (`count_fp`) are stored ×100 as integers at the ingestion boundary and
  converted back at the edges — no floating-point drift in book state.
- **Drift tripwire**: a periodic read-only REST comparison of mirror tops
  against the official book, with self-healing via in-band re-snapshot — the
  mirror tells you when it's wrong instead of letting you find out from your
  fills.
- **Paper exchange with honest fill semantics**: maker queues consume real
  printed volume (your simulated order fills only when actual trades sweep
  its level), positions mark with printable book-walks rather than
  mid-price fictions, and settlements use official results.
- **Trade firehose recorder**: every trade on the exchange to compact daily
  CSV with disk-space guards and rotation — the raw material for research.

### `ops` — the rails

- **Halt file convention**: daemons check a `HALT_TRADING` file before every
  order batch and cancel-all when it appears. One `touch` stops everything.
- **Circuit breaker**: scheduler-driven balance watcher that engages the
  halt at a configured drawdown from a session baseline, with
  deposit-detection so a top-up can't mask losses. Optional webhook alert.

## Quick start

```bash
# 1. Credentials (create an API key at kalshi.com; never commit the PEM)
export KALSHI_KEY_ID=your-key-id
export KALSHI_KEY_PATH=config/keys/kalshi_key.pem
export KALSHI_EXCHANGE_INDEX=0   # the shard your collateral lives on

# 2. Build
cargo build --release

# 3. Prove the order path before trusting it (total risk: $0.01)
cargo run -p kalshi_client --example place_and_cancel -- SOME-MARKET-TICKER

# 4. Run the mirror + paper exchange
./target/release/mirror_daemon
```

## Lessons this codebase encodes

These were paid for with real money and are the reason this repo exists:

1. **Smoke-test every live order path with a real round trip** — place one
   1-lot order, verify it rests, cancel it, verify it's gone — before any
   strategy trades through it. Paper trading cannot exercise the venue's
   routing parameters.
2. **Never swallow a 404 on cancel.** It means wrong shard or already
   filled; both require different handling than "cancelled".
3. **Measure rate limits empirically.** Advertised token budgets and
   effective per-request costs can differ by 10×. A dust-order probe (burst
   sizes 10/20/30/40, then sustained) takes two minutes and prevents a
   429 storm at the moment you least want one.
4. **Print-replay expected value of passive-fill strategies is an upper
   bound, not an estimate.** The prints your resting orders actually
   capture are an adversely-selected sample of the tape. Validate any
   maker strategy with a small live probe measuring *fill-conditioned*
   outcomes before sizing it.
5. **Cap everything and alarm on anomaly**: per-order size caps, per-market
   exposure caps, a drawdown breaker independent of the trading process,
   and ledger events for any state the code didn't expect.
6. **Fixed-point migration is not backward compatible in spirit.** Parse
   both message generations everywhere; an "empty" snapshot may be a
   legitimately empty book, not a parse failure — and treating one as the
   other wipes real state.

## Agent skill

The distilled operational doctrine ships as a loadable skill at
[`.claude/skills/prediction-market-trading/`](.claude/skills/prediction-market-trading/SKILL.md)
— backtest hygiene, live-execution rules, scaling doctrine, and experiment
protocols, each traceable to a real incident. Agentic coding tools that read
project skills pick it up automatically on clone; it also reads fine as a
standalone checklist for humans.

The same doctrine is published as
[`prediction-market-live-ops`](https://github.com/agiprolabs/claude-trading-skills/tree/main/skills/prediction-market-live-ops)
in [claude-trading-skills](https://github.com/agiprolabs/claude-trading-skills)
— a 68-skill collection for trading, DeFi, and quantitative finance, including
the companion `prediction-market-strategy` (edge selection and sizing theory)
and `kalshi-api` (exchange mechanics) skills.

### `backtest` — replaying the dataset honestly

A dependency-free Python package for backtesting against the firehose
dataset: print loading with correct harvestable-fill semantics
(`firehose.py`), keyless official-settlement fetching (`results.py`),
resting-ladder and per-print-cap replay with capacity curves (`replay.py`),
and — the part that matters most — the **methodology guards** as code
(`evaluate.py`): chronological train/holdout splits, per-period breakdowns,
top-share concentration checks, walk-forward feature evaluation, and the
expected-wins/P(zero) math for pre-registering a falsification line before
any live probe.

```bash
# download the dataset release assets into ./data, then:
python -m backtest.examples.reproduce_dust_study data/firehose_*.csv.gz
```

The example reproduces a real study end-to-end: a book that measured
+125% per premium dollar on prints — and went 0-for-78 settled markets
live. Both numbers are correct. The toolkit exists so you can hold both
in your head at once.

## Dataset

A multi-day sample of the firehose recorder's output — every trade print on
the exchange, ~8M/day across all market families including a US Open
tournament window — is published as a
[release](https://github.com/agiprolabs/kalshi-stack/releases/tag/dataset-2026-08)
(~400MB compressed). Schema and provenance notes are in the release
description. Useful for microstructure research, extreme-print studies, and
replaying through the paper exchange.

## Safety and disclaimers

Automated trading on a live exchange can lose real money quickly and
silently. This software is provided **as-is, without warranty of any kind**,
for educational and research purposes. It is not investment advice, and no
strategy built on it is endorsed as profitable. Know your jurisdiction:
event-contract trading is regulated, availability differs by state, and the
venue enforces geographic restrictions at the account and order-origin
level. You are responsible for your own compliance, keys, and losses.

## License

MIT — see [LICENSE](LICENSE).


---

### 📡 Follow

free trading signals — daily picks → https://194-242-56-10.sslip.io/m/gh
