// 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
//! Fill-realism regression tests for the Shadow Exchange P0 overhaul:
//! Kalshi taker fees, queue-position maker fills, trade-id dedup,
//! crossed-book refusal, order validation, and queue-ahead maintenance.

use market_mirror::matching::{kalshi_taker_fee_usd, ShadowMatchingEngine, ShadowOrderRequest};
use market_mirror::orderbook::{ContractOrderbook, OrderSide, RestingMakerOrder};
use std::collections::HashMap;

fn disable_persistence() {
    std::env::set_var("SHADOW_EXCHANGE_NO_PERSIST", "1");
}

fn mk_book(ticker: &str) -> ContractOrderbook {
    ContractOrderbook::new(ticker.to_string(), 100.0, chrono::Utc::now().timestamp() + 900)
}

fn mk_resting(strategy: &str, side: OrderSide, price: i64, qty: i64, placed_at_ms: i64) -> RestingMakerOrder {
    RestingMakerOrder {
        order_id: format!("T-{}-{}", strategy, placed_at_ms),
        strategy_id: strategy.to_string(),
        contract_ticker: "TEST-TICKER".to_string(),
        side,
        price_cents: price,
        original_qty: qty,
        remaining_qty: qty,
        placed_at_utc: chrono::Utc::now().to_rfc3339(),
        placed_at_ms,
        queue_ahead: 0, // add_resting_order overwrites from displayed depth
    }
}

fn engine_with_book(ticker: &str, yes: Vec<(i64, i64)>, no: Vec<(i64, i64)>) -> ShadowMatchingEngine {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    let mut book = mk_book(ticker);
    book.set_snapshot(yes, no);
    engine.orderbooks.write().insert(ticker.to_string(), book);
    engine
}

// ---------------------------------------------------------------------------
// 1. Kalshi taker fee formula (ported from executor reference implementation)
// ---------------------------------------------------------------------------

#[test]
fn fee_formula_matches_kalshi_schedule() {
    // fees = ceil_to_$0.0001(0.07 * C * P * (1-P)) — granularity validated
    // against 2,000 real account fills (94.2% exact match; ceil-to-cent
    // matched 0% and overcharged 3.6x).
    // 100 @ 50c: 0.07 * 100 * 0.5 * 0.5 = $1.75 exactly.
    assert_eq!(kalshi_taker_fee_usd(100, 50.0), 1.75);
    // 100 @ 90c: 0.07 * 100 * 0.09 = $0.63 exactly.
    assert_eq!(kalshi_taker_fee_usd(100, 90.0), 0.63);
    // 1 @ 50c: $0.0175 exactly — no longer ceiled to a whole cent.
    assert_eq!(kalshi_taker_fee_usd(1, 50.0), 0.0175);
    // 33 @ 7c: 0.07 * 33 * 0.07 * 0.93 = $0.1503... -> ceil to $0.1504.
    assert_eq!(kalshi_taker_fee_usd(33, 7.0), 0.1504);
    // Zero/negative quantity charges nothing.
    assert_eq!(kalshi_taker_fee_usd(0, 50.0), 0.0);
}

#[test]
fn taker_fill_charges_fee_and_deducts_cash() {
    // NO bid 70 -> derived YES ask 30 with 200 lots displayed (centi-lots).
    let engine = engine_with_book("TEST-TICKER", vec![], vec![(70, 20000)]);
    let resp = engine
        .execute_order(ShadowOrderRequest {
            strategy_id: "TEST-STRAT".to_string(),
            contract_ticker: "TEST-TICKER".to_string(),
            side: OrderSide::Yes,
            price_cents: 30,
            quantity: 20,
            is_taker: true,
        })
        .expect("order should execute");

    assert!(resp.success);
    assert_eq!(resp.contracts_filled, 20);
    assert_eq!(resp.avg_fill_price_cents, 30.0);
    assert_eq!(resp.total_cost_usd, 6.0);
    // fee = ceil_to_$0.0001(0.07 * 20 * 0.3 * 0.7) = $0.294 exactly.
    assert_eq!(resp.fee_usd, 0.294);

    let ports = engine.portfolios.read();
    let port = ports.get("TEST-STRAT").expect("enrolled");
    assert!(
        (port.cash_usd - (1000.0 - 6.0 - 0.294)).abs() < 1e-9,
        "cash must be debited cost + fee, got {}",
        port.cash_usd
    );
    // Fee is carried on the fill receipt.
    assert_eq!(port.fill_history.len(), 1);
    assert_eq!(port.fill_history[0].fee_usd, 0.294);
}

// ---------------------------------------------------------------------------
// 2. Queue-position maker fills
// ---------------------------------------------------------------------------

#[test]
fn maker_fill_requires_queue_ahead_depletion() {
    let mut book = mk_book("TEST-TICKER");
    // 50 contracts displayed at YES bid 40 -> our order queues behind them.
    book.set_snapshot(vec![(40, 5000)], vec![]);
    book.add_resting_order(mk_resting("A", OrderSide::Yes, 40, 10, 1));
    assert_eq!(book.resting_orders[0].queue_ahead, 5000);

    let mut caps = HashMap::new();

    // Print of 30 at our level: only depletes queue (50 -> 20), no fill.
    assert!(book.record_trade_print("t1", 40, 3000, 1_000));
    let fills = book.match_resting_orders(&mut caps);
    assert!(fills.is_empty(), "queue not yet depleted, no fill allowed");
    assert_eq!(book.resting_orders[0].queue_ahead, 2000);

    // Print of 25: depletes remaining 20, excess 5 fills our order.
    assert!(book.record_trade_print("t2", 40, 2500, 2_000));
    let fills = book.match_resting_orders(&mut caps);
    assert_eq!(fills.len(), 1);
    let (order, price, qty) = &fills[0];
    assert_eq!(order.strategy_id, "A");
    assert_eq!(*price, 40);
    assert_eq!(*qty, 5, "only the excess past queue_ahead may fill");
    assert_eq!(book.resting_orders[0].remaining_qty, 5);
    assert_eq!(book.resting_orders[0].queue_ahead, 0);
}

#[test]
fn print_volume_never_double_spent_across_portfolios() {
    let mut book = mk_book("TEST-TICKER");
    // Empty displayed depth at 40 -> zero queue ahead for both orders.
    book.set_snapshot(vec![], vec![]);
    book.add_resting_order(mk_resting("A", OrderSide::Yes, 40, 10, 1));
    book.add_resting_order(mk_resting("B", OrderSide::Yes, 40, 10, 2));

    // A 15-lot print must fill at most 15 contracts TOTAL across portfolios,
    // allocated in placement order (A first).
    assert!(book.record_trade_print("t1", 40, 1500, 1_000));
    let mut caps = HashMap::new();
    let fills = book.match_resting_orders(&mut caps);

    let total: i64 = fills.iter().map(|(_, _, q)| q).sum();
    assert_eq!(total, 15, "aggregate fills must not exceed the print volume");
    let a_fill: i64 = fills.iter().filter(|(o, _, _)| o.strategy_id == "A").map(|(_, _, q)| q).sum();
    let b_fill: i64 = fills.iter().filter(|(o, _, _)| o.strategy_id == "B").map(|(_, _, q)| q).sum();
    assert_eq!(a_fill, 10, "earlier placement fills first");
    assert_eq!(b_fill, 5, "later placement only gets the remainder");
}

#[test]
fn no_side_maker_fills_on_yes_prints_through_level() {
    let mut book = mk_book("TEST-TICKER");
    book.set_snapshot(vec![], vec![]);
    // Resting NO bid at 70 fills when NO trades at <= 70, i.e. YES >= 30.
    book.add_resting_order(mk_resting("A", OrderSide::No, 70, 10, 1));

    // YES print at 25 -> NO price 75 > 70: NOT eligible.
    assert!(book.record_trade_print("t1", 25, 1000, 1_000));
    let mut caps = HashMap::new();
    assert!(book.match_resting_orders(&mut caps).is_empty());

    // YES print at 35 -> NO price 65 <= 70: fills.
    assert!(book.record_trade_print("t2", 35, 1000, 2_000));
    let fills = book.match_resting_orders(&mut caps);
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].2, 10);
}

#[test]
fn maker_fills_clamped_by_capacity_without_losing_quantity() {
    let mut book = mk_book("TEST-TICKER");
    book.set_snapshot(vec![], vec![]);
    book.add_resting_order(mk_resting("A", OrderSide::Yes, 40, 10, 1));

    // Strategy A may only take 3 more contracts on this market.
    let mut caps = HashMap::from([("A".to_string(), 3_i64)]);
    assert!(book.record_trade_print("t1", 40, 1000, 1_000));
    let fills = book.match_resting_orders(&mut caps);
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].2, 3, "fill clamped to capacity");
    // Consumed == booked: the order keeps its unbooked remainder.
    assert_eq!(book.resting_orders[0].remaining_qty, 7);
}

#[test]
fn snapshot_depth_drop_reduces_queue_ahead_proportionally() {
    let mut book = mk_book("TEST-TICKER");
    book.set_snapshot(vec![(40, 10000)], vec![]);
    book.add_resting_order(mk_resting("A", OrderSide::Yes, 40, 10, 1));
    assert_eq!(book.resting_orders[0].queue_ahead, 10000);

    // Half the displayed depth cancels -> queue_ahead halves.
    book.set_snapshot(vec![(40, 5000)], vec![]);
    assert_eq!(book.resting_orders[0].queue_ahead, 5000);

    // Level vanishes entirely -> nothing can be ahead.
    book.set_snapshot(vec![], vec![]);
    assert_eq!(book.resting_orders[0].queue_ahead, 0);
}

// ---------------------------------------------------------------------------
// 3. Trade-id dedup
// ---------------------------------------------------------------------------

#[test]
fn duplicate_trade_ids_never_refill() {
    let mut book = mk_book("TEST-TICKER");
    book.set_snapshot(vec![], vec![]);
    book.add_resting_order(mk_resting("A", OrderSide::Yes, 40, 100, 1));

    assert!(book.record_trade_print("dup-1", 40, 1000, 1_000));
    // Same id re-polled (e.g. 500ms REST cadence): ignored.
    assert!(!book.record_trade_print("dup-1", 40, 1000, 1_500));
    assert!(!book.record_trade_print("dup-1", 40, 1000, 2_000));
    assert_eq!(book.pending_prints.len(), 1);

    let mut caps = HashMap::new();
    let fills = book.match_resting_orders(&mut caps);
    let total: i64 = fills.iter().map(|(_, _, q)| q).sum();
    assert_eq!(total, 10, "one historic print must fill at most its own volume, once");

    // Nothing pending afterwards; repeated matching produces zero fills.
    assert!(book.match_resting_orders(&mut caps).is_empty());
    assert!(!book.record_trade_print("dup-1", 40, 1000, 3_000));
    assert!(book.match_resting_orders(&mut caps).is_empty());
}

// ---------------------------------------------------------------------------
// 4. Crossed-book refusal
// ---------------------------------------------------------------------------

#[test]
fn crossed_book_refuses_taker_sweeps_until_consistent_snapshot() {
    // yes_bid 60 + no_bid 50 = 110 >= 100 -> crossed.
    let engine = engine_with_book("TEST-TICKER", vec![(60, 10000)], vec![(50, 10000)]);
    {
        let books = engine.orderbooks.read();
        assert!(books.get("TEST-TICKER").unwrap().crossed);
    }

    let req = ShadowOrderRequest {
        strategy_id: "TEST-STRAT".to_string(),
        contract_ticker: "TEST-TICKER".to_string(),
        side: OrderSide::Yes,
        price_cents: 55,
        quantity: 5,
        is_taker: true,
    };
    let resp = engine.execute_order(req.clone()).expect("handled");
    assert!(!resp.success);
    assert_eq!(resp.status, "REJECTED_CROSSED_BOOK");
    assert_eq!(resp.contracts_filled, 0);

    // Next consistent snapshot clears the flag and trading resumes.
    {
        let mut books = engine.orderbooks.write();
        books
            .get_mut("TEST-TICKER")
            .unwrap()
            .set_snapshot(vec![(40, 10000)], vec![(50, 10000)]);
        assert!(!books.get("TEST-TICKER").unwrap().crossed);
    }
    let resp = engine.execute_order(req).expect("handled");
    assert!(resp.success, "consistent book must fill again: {:?}", resp.status);
    assert_eq!(resp.contracts_filled, 5);
}

// ---------------------------------------------------------------------------
// 5. Order validation
// ---------------------------------------------------------------------------

#[test]
fn invalid_orders_are_rejected_with_errors() {
    let engine = engine_with_book("TEST-TICKER", vec![], vec![(70, 10000)]);
    let base = ShadowOrderRequest {
        strategy_id: "TEST-STRAT".to_string(),
        contract_ticker: "TEST-TICKER".to_string(),
        side: OrderSide::Yes,
        price_cents: 30,
        quantity: 10,
        is_taker: true,
    };

    // quantity <= 0
    let mut req = base.clone();
    req.quantity = 0;
    assert!(engine.execute_order(req).is_err(), "qty 0 must be rejected");
    let mut req = base.clone();
    req.quantity = -5;
    assert!(engine.execute_order(req).is_err(), "negative qty must be rejected");

    // price outside 1..=99
    let mut req = base.clone();
    req.price_cents = 0;
    assert!(engine.execute_order(req).is_err(), "price 0 must be rejected");
    let mut req = base.clone();
    req.price_cents = 100;
    assert!(engine.execute_order(req).is_err(), "price 100 must be rejected");

    // insufficient virtual cash for cost + fee
    engine.reset_strategy("POOR-STRAT", 2.0);
    let mut req = base.clone();
    req.strategy_id = "POOR-STRAT".to_string();
    req.quantity = 10; // $3.00 + fee > $2.00 cash
    let err = engine.execute_order(req).expect_err("must reject on cash");
    assert!(err.to_string().contains("insufficient virtual cash"), "got: {}", err);

    // Valid order still fills (no NaN receipt path).
    let resp = engine.execute_order(base).expect("valid order fills");
    assert!(resp.success);
    assert!(resp.avg_fill_price_cents.is_finite());
}

// ---------------------------------------------------------------------------
// note-009 filtered cancels: per-side gate pulls and single-level exit anchors
// ---------------------------------------------------------------------------

#[test]
fn filtered_cancel_pulls_one_side_rungs_only() {
    let mut book = mk_book("KXBTC15M-TEST");
    // VAC-style ladder: rungs 1..=3 on both sides, plus a 70c NO exit anchor.
    for p in 1..=3 {
        book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::Yes, p, 1, p));
        book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::No, p, 1, 10 + p));
    }
    book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::No, 70, 1, 20));
    // Another strategy's order at the same level must never be touched.
    book.add_resting_order(mk_resting("strategy-a", OrderSide::Yes, 2, 1, 30));

    // Gate pull: YES side, rung band only.
    let n = book.cancel_resting_orders_filtered("EXAMPLE-LADDER", Some(OrderSide::Yes), None, Some(10));
    assert_eq!(n, 3);
    assert!(book
        .resting_orders
        .iter()
        .all(|o| !(o.strategy_id == "EXAMPLE-LADDER" && o.side == OrderSide::Yes)));
    // NO rungs, the NO exit anchor, and MM-03's order all survive.
    assert_eq!(book.resting_orders.len(), 5);

    // Exit re-anchor: cancel everything above the rung band on NO.
    let n = book.cancel_resting_orders_filtered("EXAMPLE-LADDER", Some(OrderSide::No), Some(11), None);
    assert_eq!(n, 1);
    assert!(book.resting_orders.iter().all(|o| o.price_cents <= 10));

    // No filters == legacy cancel-all for the strategy.
    let n = book.cancel_resting_orders_filtered("EXAMPLE-LADDER", None, None, None);
    assert_eq!(n, 3);
    assert_eq!(book.resting_orders.len(), 1);
    assert_eq!(book.resting_orders[0].strategy_id, "strategy-a");
}
