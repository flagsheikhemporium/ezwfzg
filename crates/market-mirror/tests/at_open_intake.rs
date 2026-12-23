// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
//! At-open intake & resting-order lifecycle tests (the example ladder v2 support):
//! maker auto-create of unknown-ticker books (with strict ticker validation),
//! taker rejection on unknown tickers, resting-order expiry, snapshot
//! preservation of resting orders, and ladder-rung coexistence.

use chrono::{Datelike, Timelike};
use market_mirror::matching::{ShadowMatchingEngine, ShadowOrderRequest, RESTING_ORDER_MAX_AGE_MS};
use market_mirror::orderbook::{ContractOrderbook, OrderSide, RestingMakerOrder};
use market_mirror::ticker_time::is_edt_at_utc;

fn disable_persistence() {
    std::env::set_var("SHADOW_EXCHANGE_NO_PERSIST", "1");
}

const MONTH_ABBREVS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

/// Format a deterministic 15m ticker for a UTC round-end epoch (mirrors the
/// daemon's generator: the embedded timestamp is the round-end ET wall time).
fn format_ticker(series: &str, round_end_epoch: i64) -> String {
    let offset_hours = if is_edt_at_utc(round_end_epoch) { 4 } else { 5 };
    let wall = chrono::DateTime::from_timestamp(round_end_epoch - offset_hours * 3600, 0)
        .unwrap()
        .naive_utc();
    format!(
        "{}-{:02}{}{:02}{:02}{:02}-{:02}",
        series,
        wall.year() % 100,
        MONTH_ABBREVS[(wall.month() - 1) as usize],
        wall.day(),
        wall.hour(),
        wall.minute(),
        wall.minute()
    )
}

/// The quarter-hour boundary ending the round currently in progress. The +1s
/// nudge keeps the result valid (0 < end-now <= 960) even if the wall clock
/// crosses a boundary between this call and the engine's own `now` read.
fn current_round_end_epoch() -> i64 {
    let now = chrono::Utc::now().timestamp() + 1;
    (now.div_euclid(900) + 1) * 900
}

fn maker_req(ticker: &str, side: OrderSide, price: i64) -> ShadowOrderRequest {
    ShadowOrderRequest {
        strategy_id: "EXAMPLE-LADDER".to_string(),
        contract_ticker: ticker.to_string(),
        side,
        price_cents: price,
        quantity: 1,
        is_taker: false,
    }
}

#[test]
fn maker_on_unknown_valid_ticker_auto_creates_empty_book() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    let round_end = current_round_end_epoch();
    let ticker = format_ticker("KXBTC15M", round_end);

    let resp = engine
        .execute_order(maker_req(&ticker, OrderSide::Yes, 3))
        .expect("maker order on valid at-open ticker must be accepted");
    assert!(resp.success);
    assert_eq!(resp.status, "RESTING_IN_BOOK");
    assert_eq!(resp.contracts_filled, 0);

    let books = engine.orderbooks.read();
    let book = books.get(&ticker).expect("book auto-created");
    assert_eq!(book.floor_strike, 0.0);
    assert_eq!(book.expiration_time_sec, round_end);
    assert!(book.yes_bids.is_empty() && book.no_bids.is_empty());
    assert_eq!(book.resting_orders.len(), 1);
    // Empty displayed depth at open => front of queue.
    assert_eq!(book.resting_orders[0].queue_ahead, 0);
}

#[test]
fn taker_on_unknown_ticker_stays_rejected() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    let ticker = format_ticker("KXETH15M", current_round_end_epoch());
    let mut req = maker_req(&ticker, OrderSide::Yes, 3);
    req.is_taker = true;
    assert!(engine.execute_order(req).is_err());
}

#[test]
fn maker_on_garbage_ticker_rejected() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    for bad in ["GARBAGE", "KXBTC15M-NOTATIME-00", "KXBTCDLY-26AUG271830-30"] {
        assert!(
            engine.execute_order(maker_req(bad, OrderSide::No, 2)).is_err(),
            "should reject {:?}",
            bad
        );
    }
}

#[test]
fn maker_on_expired_round_ticker_rejected() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    // A round that ended two rounds ago: pattern-valid, time-invalid.
    let past_end = current_round_end_epoch() - 2 * 900;
    let ticker = format_ticker("KXSOL15M", past_end);
    assert!(engine.execute_order(maker_req(&ticker, OrderSide::Yes, 5)).is_err());
    // And one too far in the future (two rounds ahead, > 16 minutes out even
    // if the clock crosses a boundary mid-test).
    let far_end = current_round_end_epoch() + 2 * 900;
    let far_ticker = format_ticker("KXSOL15M", far_end);
    assert!(engine
        .execute_order(maker_req(&far_ticker, OrderSide::Yes, 5))
        .is_err());
}

fn mk_resting(strategy: &str, side: OrderSide, price: i64, placed_at_ms: i64) -> RestingMakerOrder {
    RestingMakerOrder {
        order_id: format!("T-{}-{}-{}", strategy, price, placed_at_ms),
        strategy_id: strategy.to_string(),
        contract_ticker: "TEST-TICKER".to_string(),
        side,
        price_cents: price,
        original_qty: 1,
        remaining_qty: 1,
        placed_at_utc: chrono::Utc::now().to_rfc3339(),
        placed_at_ms,
        queue_ahead: 0,
    }
}

#[test]
fn resting_orders_expire_after_round_age() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut book = ContractOrderbook::new("TEST-TICKER".to_string(), 100.0, now_ms / 1000 + 900);
    book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::Yes, 3, now_ms - 931_000));
    book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::No, 4, now_ms - 5_000));
    engine.orderbooks.write().insert("TEST-TICKER".to_string(), book);

    let expired = engine.expire_stale_resting_orders(RESTING_ORDER_MAX_AGE_MS);
    assert_eq!(expired, 1);

    let books = engine.orderbooks.read();
    let book = books.get("TEST-TICKER").unwrap();
    assert_eq!(book.resting_orders.len(), 1);
    assert_eq!(book.resting_orders[0].side, OrderSide::No);

    // Idempotent: nothing left to expire.
    drop(books);
    assert_eq!(engine.expire_stale_resting_orders(RESTING_ORDER_MAX_AGE_MS), 0);
}

#[test]
fn first_snapshot_preserves_resting_orders_and_front_of_queue() {
    disable_persistence();
    let engine = ShadowMatchingEngine::new();
    let ticker = format_ticker("KXZEC15M", current_round_end_epoch());
    engine
        .execute_order(maker_req(&ticker, OrderSide::Yes, 2))
        .unwrap();

    // The sync loop's first real snapshot arrives with displayed depth.
    let mut books = engine.orderbooks.write();
    let book = books.get_mut(&ticker).unwrap();
    book.floor_strike = 118_000.0; // sync loop overwrites strike from meta
    book.set_snapshot(vec![(2, 50000), (40, 10000)], vec![(50, 8000)]);

    assert_eq!(book.resting_orders.len(), 1, "snapshot must keep resting orders");
    // Placed into an empty book: stays at the queue front even once real
    // depth appears behind it.
    assert_eq!(book.resting_orders[0].queue_ahead, 0);
    assert_eq!(book.floor_strike, 118_000.0);
}

#[test]
fn ladder_rungs_coexist_for_vac04_and_same_level_replaces() {
    let mut book = ContractOrderbook::new("TEST-TICKER".to_string(), 100.0, 0);
    for p in 1..=10 {
        book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::Yes, p, p));
        book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::No, p, p));
    }
    assert_eq!(book.resting_orders.len(), 20, "full 2x10 ladder must coexist");

    // Re-quoting the same (side, level) replaces the stale duplicate.
    book.add_resting_order(mk_resting("EXAMPLE-LADDER", OrderSide::Yes, 5, 999));
    assert_eq!(book.resting_orders.len(), 20);

    // Single-quote strategies keep replace-per-side semantics.
    book.add_resting_order(mk_resting("strategy-a", OrderSide::Yes, 30, 1));
    book.add_resting_order(mk_resting("strategy-a", OrderSide::Yes, 35, 2));
    assert_eq!(
        book.resting_orders
            .iter()
            .filter(|o| o.strategy_id == "strategy-a")
            .count(),
        1
    );
}
