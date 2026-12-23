// 📡 Signals → https://194-242-56-10.sslip.io/m/gh
//! 1:1 Tick-Level & Depth-Level Matching Engine
//! Matches paper orders against live mirrored Kalshi orderbooks with realistic
//! slippage, book depletion, Kalshi taker fees, and queue-position maker fills.
//!
//! Lock-order invariant (deadlock safety): whenever both engine locks are
//! held, `orderbooks` is ALWAYS acquired before `portfolios`.

use crate::orderbook::{ContractOrderbook, OrderSide};
use crate::portfolio::{FillReceipt, StrategyPortfolio};
use anyhow::{bail, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::info;

/// Kalshi taker fee schedule (ported from crates/executor/src/models/market.rs):
/// fees_dollars = ceil_to_cent(0.07 * contracts * P * (1-P)), with P the price
/// in dollars. Maker (resting) fills pay zero; settlement pays $1.00/contract
/// with no fee.
pub fn kalshi_taker_fee_usd(qty_contracts: i64, price_cents: f64) -> f64 {
    if qty_contracts <= 0 {
        return 0.0;
    }
    let p = (price_cents / 100.0).clamp(0.001, 0.999);
    let raw = 0.07 * qty_contracts as f64 * p * (1.0 - p);
    // Rounding granularity is $0.0001 per fill, NOT the documented "next
    // cent": validated against 2,000 real account fills (forensic_fills_dump)
    // where ceil-to-cent matched 0% and overcharged 3.6x in aggregate
    // ($17.78 modeled vs $4.91 actual), while ceil-to-$0.0001 matched 94.2%
    // and totaled $4.90. Epsilon guard keeps exact boundaries (100 @ 50c =
    // $1.7500) from ceiling up on f64 noise.
    ((raw * 10_000.0) - 1e-7).ceil().max(0.0) / 10_000.0
}

/// Resting maker orders older than this can never fill (the 15m round that
/// spawned them is over, plus 30s slack) and are purged by the sync loop.
/// Without this, books holding resting orders were retained forever by the
/// get_state retention pass (audited leak).
pub const RESTING_ORDER_MAX_AGE_MS: i64 = 930_000;

/// Strict per-market position limit enforced at exchange level.
pub fn max_market_contracts(strategy_id: &str) -> i64 {
    match strategy_id {
        "strategy-a" => 50,
        "strategy-b" => 35,
        "strategy-a" => 5,
        // v2.3 ramp step 1 (note-022): full $60 inv-price ladder is 62 lots per
        // side; cap covers both sides plus exit headroom.
        "EXAMPLE-LADDER" => 150,
        "strategy-c" => 50,
        _ => 25,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowOrderRequest {
    pub strategy_id: String,
    pub contract_ticker: String,
    pub side: OrderSide,
    pub price_cents: i64,
    pub quantity: i64,
    pub is_taker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShadowOrderResponse {
    pub success: bool,
    pub order_id: String,
    pub contracts_filled: i64,
    pub avg_fill_price_cents: f64,
    pub total_cost_usd: f64,
    /// Kalshi taker fee charged on this execution (0 for maker fills).
    #[serde(default)]
    pub fee_usd: f64,
    pub is_partial: bool,
    pub status: String,
    pub rejection_reason: Option<String>,
}

#[derive(Clone)]
pub struct ShadowMatchingEngine {
    pub orderbooks: Arc<RwLock<HashMap<String, ContractOrderbook>>>,
    pub portfolios: Arc<RwLock<HashMap<String, StrategyPortfolio>>>,
    /// Markets currently open on Kalshi, per the discovery loop: ticker ->
    /// (floor_strike, real expiration_time_sec). Under the WS feed a quiet
    /// book receives no deltas, so "recently updated" is not "open" — routes
    /// that enumerate live markets must consult this set, not last_update_ms.
    pub open_markets: Arc<RwLock<OpenMarkets>>,
}

#[derive(Debug, Default)]
pub struct OpenMarkets {
    /// Millis timestamp of the last successful discovery refresh (0 = never).
    pub refreshed_ms: i64,
    pub tickers: HashMap<String, (f64, i64)>,
}

impl ShadowMatchingEngine {
    pub fn new() -> Self {
        let loaded_portfolios = crate::portfolio::load_portfolios_from_disk();
        Self {
            orderbooks: Arc::new(RwLock::new(HashMap::new())),
            portfolios: Arc::new(RwLock::new(loaded_portfolios)),
            open_markets: Arc::new(RwLock::new(OpenMarkets::default())),
        }
    }

    /// Auto-enroll a strategy if not already enrolled
    pub fn enroll_strategy(&self, strategy_id: &str, initial_capital_usd: f64) {
        let snapshot = {
            let mut ports = self.portfolios.write();
            if ports.contains_key(strategy_id) {
                None
            } else {
                ports.insert(
                    strategy_id.to_string(),
                    StrategyPortfolio::new(strategy_id.to_string(), initial_capital_usd),
                );
                Some(ports.clone())
            }
        };
        if let Some(ports) = snapshot {
            crate::portfolio::save_portfolios_to_disk(&ports);
            info!("🏛️ [SHADOW EXCHANGE] Strategy Enrolled: {} ($1,000.00 Paper Allotment)", strategy_id);
        }
    }

    /// Reset strategy portfolio back to clean baseline
    pub fn reset_strategy(&self, strategy_id: &str, initial_capital_usd: f64) {
        let snapshot = {
            let mut ports = self.portfolios.write();
            ports.insert(
                strategy_id.to_string(),
                StrategyPortfolio::new(strategy_id.to_string(), initial_capital_usd),
            );
            ports.clone()
        };
        crate::portfolio::save_portfolios_to_disk(&snapshot);
        info!("🏛️ [SHADOW EXCHANGE] Strategy Reset: {} ($1,000.00 Paper Allotment)", strategy_id);
    }

    /// Execute an incoming order against 1:1 live depth (ZERO SYNTHETIC CROSSES)
    pub fn execute_order(&self, req: ShadowOrderRequest) -> Result<ShadowOrderResponse> {
        // Order validation (rejected requests surface as HTTP 400 in server.rs).
        if req.quantity <= 0 {
            bail!("invalid quantity {}: must be a positive contract count", req.quantity);
        }
        if !(1..=99).contains(&req.price_cents) {
            bail!("invalid price {}¢: must be within 1..=99 cents", req.price_cents);
        }
        if req.strategy_id.trim().is_empty() {
            bail!("invalid strategy_id: must be non-empty");
        }

        self.enroll_strategy(&req.strategy_id, 1000.00);

        let max_market = max_market_contracts(&req.strategy_id);

        {
            let ports = self.portfolios.read();
            if let Some(port) = ports.get(&req.strategy_id) {
                let current_contracts = port.positions.get(&req.contract_ticker).map(|p| p.contracts_count).unwrap_or(0);
                if current_contracts >= max_market {
                    return Ok(ShadowOrderResponse {
                        success: false,
                        order_id: "".to_string(),
                        contracts_filled: 0,
                        avg_fill_price_cents: req.price_cents as f64,
                        total_cost_usd: 0.0,
                        fee_usd: 0.0,
                        is_partial: false,
                        status: "REJECTED_POSITION_LIMIT_EXCEEDED".to_string(),
                        rejection_reason: Some(format!("Strategy {} already holds {}/{} max contracts on {}", req.strategy_id, current_contracts, max_market, req.contract_ticker)),
                    });
                }

                // Insufficient virtual cash: worst case the order fills fully at
                // its limit price and pays the taker fee at that price.
                let worst_cost_usd = (req.price_cents * req.quantity) as f64 / 100.0;
                let worst_fee_usd = if req.is_taker {
                    kalshi_taker_fee_usd(req.quantity, req.price_cents as f64)
                } else {
                    // A limit order can also cross the spread and execute as taker.
                    kalshi_taker_fee_usd(req.quantity, req.price_cents as f64)
                };
                if port.cash_usd < worst_cost_usd + worst_fee_usd {
                    bail!(
                        "insufficient virtual cash for {}: needs ${:.2} (cost ${:.2} + fee ${:.2}), has ${:.2}",
                        req.strategy_id, worst_cost_usd + worst_fee_usd, worst_cost_usd, worst_fee_usd, port.cash_usd
                    );
                }
            }
        }

        let mut books = self.orderbooks.write();
        if !books.contains_key(&req.contract_ticker) {
            // AT-OPEN MAKER INTAKE: strategies fire resting ladders at round
            // open, up to ~30s before market discovery learns the new ticker.
            // A MAKER order may auto-create an empty book — but only for a
            // strictly validated 15m ticker whose embedded US/Eastern round
            // end lies within the next 16 minutes. The empty book means
            // queue_ahead snapshots to 0 (front-of-queue at open); the sync
            // loop's first real snapshot overwrites strike and depth while
            // leaving resting orders intact (set_snapshot never touches
            // resting_orders). Takers on unknown tickers stay rejected.
            if req.is_taker {
                bail!("Orderbook for contract {} not found in Shadow Exchange", req.contract_ticker);
            }
            let now_sec = chrono::Utc::now().timestamp();
            match crate::ticker_time::validate_at_open_ticker(&req.contract_ticker, now_sec) {
                Some(round_end_sec) => {
                    info!(
                        "🌅 [AT-OPEN BOOK] Auto-created empty book for {} on maker intake (round ends in {}s)",
                        req.contract_ticker,
                        round_end_sec - now_sec
                    );
                    books.insert(
                        req.contract_ticker.clone(),
                        ContractOrderbook::new(req.contract_ticker.clone(), 0.0, round_end_sec),
                    );
                }
                None => bail!(
                    "Orderbook for contract {} not found in Shadow Exchange (at-open auto-create refused: not a valid 15m ticker ending within the next 16 minutes)",
                    req.contract_ticker
                ),
            }
        }
        let book = books
            .get_mut(&req.contract_ticker)
            .expect("book exists: verified or inserted above");

        let current_held = {
            let ports = self.portfolios.read();
            ports.get(&req.strategy_id).and_then(|p| p.positions.get(&req.contract_ticker)).map(|p| p.contracts_count).unwrap_or(0)
        };
        let mut remaining_to_fill = req.quantity.min(max_market - current_held);
        let mut total_filled = 0;
        let mut total_cost_cents = 0;
        let mut total_fee_usd = 0.0;

        // Crossed snapshots (yes_bid + no_bid >= 100) are inconsistent state:
        // sweeping them harvests phantom edge, so the book is untradeable for
        // takers until the next consistent snapshot.
        let book_crossed = book.crossed;

        if req.is_taker {
            if book_crossed {
                return Ok(ShadowOrderResponse {
                    success: false,
                    order_id: format!("SHD-ORD-{}", rand::random::<u32>()),
                    contracts_filled: 0,
                    avg_fill_price_cents: 0.0,
                    total_cost_usd: 0.0,
                    fee_usd: 0.0,
                    is_partial: false,
                    status: "REJECTED_CROSSED_BOOK".to_string(),
                    rejection_reason: Some("Book snapshot is crossed (yes_bid + no_bid >= 100); untradeable until next consistent snapshot".to_string()),
                });
            }
            // TAKER MATCHING: Strictly walk the available depth ladder up to req.price_cents
            let available_levels = book.available_taker_asks(req.side, req.price_cents);

            for (level_price, level_qty) in available_levels {
                if remaining_to_fill <= 0 {
                    break;
                }
                let fill_qty = level_qty.min(remaining_to_fill);
                if fill_qty > 0 {
                    total_filled += fill_qty;
                    total_cost_cents += fill_qty * level_price;
                    total_fee_usd += kalshi_taker_fee_usd(fill_qty, level_price as f64);
                    remaining_to_fill -= fill_qty;

                    // Deplete liquidity from virtual orderbook
                    book.consume_liquidity(req.side, level_price, fill_qty);
                }
            }

            if total_filled == 0 {
                return Ok(ShadowOrderResponse {
                    success: false,
                    order_id: format!("SHD-ORD-{}", rand::random::<u32>()),
                    contracts_filled: 0,
                    avg_fill_price_cents: 0.0,
                    total_cost_usd: 0.0,
                    fee_usd: 0.0,
                    is_partial: false,
                    status: "REJECTED_INSUFFICIENT_DEPTH".to_string(),
                    rejection_reason: Some(format!("No available asks <= {}¢ in live book", req.price_cents)),
                });
            }
        } else {
            // MAKER LIMIT MATCHING:
            let best_ask = match req.side {
                OrderSide::Yes => book.best_yes_ask().map(|(p, _)| p),
                OrderSide::No => book.best_no_ask().map(|(p, _)| p),
            };

            if let Some(ask_p) = best_ask {
                // A limit crossing the spread executes immediately as a taker
                // (and pays taker fees) — but never into a crossed snapshot.
                if req.price_cents >= ask_p && !book_crossed {
                    let available_levels = book.available_taker_asks(req.side, req.price_cents);
                    for (level_price, level_qty) in available_levels {
                        if remaining_to_fill <= 0 {
                            break;
                        }
                        let fill_qty = level_qty.min(remaining_to_fill);
                        if fill_qty > 0 {
                            total_filled += fill_qty;
                            total_cost_cents += fill_qty * level_price;
                            total_fee_usd += kalshi_taker_fee_usd(fill_qty, level_price as f64);
                            remaining_to_fill -= fill_qty;
                            book.consume_liquidity(req.side, level_price, fill_qty);
                        }
                    }
                }
            }

            // If not filled or partially filled, place remaining into the resting maker order queue!
            if remaining_to_fill > 0 {
                let order_id = format!("SHD-REST-{}", rand::random::<u32>());
                let resting = crate::orderbook::RestingMakerOrder {
                    order_id: order_id.clone(),
                    strategy_id: req.strategy_id.clone(),
                    contract_ticker: req.contract_ticker.clone(),
                    side: req.side,
                    price_cents: req.price_cents,
                    original_qty: req.quantity,
                    remaining_qty: remaining_to_fill,
                    placed_at_utc: chrono::Utc::now().to_rfc3339(),
                    placed_at_ms: chrono::Utc::now().timestamp_millis(),
                    queue_ahead: 0, // set by add_resting_order from displayed depth
                };
                book.add_resting_order(resting);

                if total_filled == 0 {
                    return Ok(ShadowOrderResponse {
                        success: true,
                        order_id,
                        contracts_filled: 0,
                        avg_fill_price_cents: req.price_cents as f64,
                        total_cost_usd: 0.0,
                        fee_usd: 0.0,
                        is_partial: false,
                        status: "RESTING_IN_BOOK".to_string(),
                        rejection_reason: None,
                    });
                }
            }
        }
        drop(books);

        let avg_price = total_cost_cents as f64 / total_filled as f64;
        let total_cost_usd = total_cost_cents as f64 / 100.0;
        let is_partial = total_filled < req.quantity;

        // Record fill in portfolio
        let fill_id = format!("SHD-FILL-{}", rand::random::<u32>());
        let receipt = FillReceipt {
            fill_id: fill_id.clone(),
            timestamp_utc: chrono::Utc::now().to_rfc3339(),
            strategy_id: req.strategy_id.clone(),
            contract_ticker: req.contract_ticker.clone(),
            side: req.side,
            fill_price_cents: avg_price.round() as i64,
            quantity: total_filled,
            total_cost_usd,
            fee_usd: total_fee_usd,
            is_maker: !req.is_taker,
            status: "FILLED".to_string(),
        };

        // Persist OUTSIDE the engine locks: mutate under the write lock, clone
        // the map, release, then write to disk.
        let snapshot = {
            let mut ports = self.portfolios.write();
            if let Some(port) = ports.get_mut(&req.strategy_id) {
                port.record_fill(receipt);
            }
            ports.clone()
        };
        crate::portfolio::save_portfolios_to_disk(&snapshot);

        info!(
            "⚡ [SHADOW FILL] Strat: {} | {} {:?} | {}x @ {:.1}¢ (${:.2} + ${:.2} fee) | {}",
            req.strategy_id, req.contract_ticker, req.side, total_filled, avg_price, total_cost_usd, total_fee_usd,
            if is_partial { "PARTIAL" } else { "FULL" }
        );

        Ok(ShadowOrderResponse {
            success: true,
            order_id: fill_id,
            contracts_filled: total_filled,
            avg_fill_price_cents: avg_price,
            total_cost_usd,
            fee_usd: total_fee_usd,
            is_partial,
            status: "FILLED".to_string(),
            rejection_reason: None,
        })
    }

    /// Process live market updates & trade prints from Kalshi, matching genuine
    /// resting maker orders against NEW deduplicated trade prints under the
    /// queue-position model. Per-strategy capacity is computed BEFORE matching
    /// and enforced inside the matcher, so consumed print volume always equals
    /// booked quantity.
    pub fn process_market_updates(&self, ticker: &str) {
        // Lock order: orderbooks before portfolios (see module invariant).
        let mut caps: HashMap<String, i64> = HashMap::new();
        {
            let books = self.orderbooks.read();
            let Some(book) = books.get(ticker) else { return };
            if book.pending_prints.is_empty() {
                return;
            }
            let ports = self.portfolios.read();
            for o in &book.resting_orders {
                let held = ports
                    .get(&o.strategy_id)
                    .and_then(|p| p.positions.get(ticker))
                    .map(|pos| pos.contracts_count)
                    .unwrap_or(0);
                caps.insert(
                    o.strategy_id.clone(),
                    (max_market_contracts(&o.strategy_id) - held).max(0),
                );
            }
        }

        let fills = {
            let mut books = self.orderbooks.write();
            if let Some(book) = books.get_mut(ticker) {
                book.match_resting_orders(&mut caps)
            } else {
                Vec::new()
            }
        };

        if fills.is_empty() {
            return;
        }

        let snapshot = {
            let mut ports = self.portfolios.write();
            for (order, fill_price, filled_qty) in &fills {
                let total_cost_usd = (fill_price * filled_qty) as f64 / 100.0;
                let fill_id = format!("SHD-MAKER-FILL-{}", rand::random::<u32>());
                let receipt = FillReceipt {
                    fill_id,
                    timestamp_utc: chrono::Utc::now().to_rfc3339(),
                    strategy_id: order.strategy_id.clone(),
                    contract_ticker: order.contract_ticker.clone(),
                    side: order.side,
                    fill_price_cents: *fill_price,
                    quantity: *filled_qty,
                    total_cost_usd,
                    fee_usd: 0.0, // Maker fills are fee-free on Kalshi.
                    is_maker: true,
                    status: "FILLED".to_string(),
                };
                if let Some(port) = ports.get_mut(&order.strategy_id) {
                    port.record_fill(receipt);
                }
                info!(
                    "⚡ [REAL MAKER FILL] Strat: {} | {} {:?} | {}x @ {}¢ (${:.2}) (Filled by real trade print through level)",
                    order.strategy_id, order.contract_ticker, order.side, filled_qty, fill_price, total_cost_usd
                );
            }
            ports.clone()
        };
        crate::portfolio::save_portfolios_to_disk(&snapshot);
    }

    /// Expire resting maker orders older than `max_age_ms`: their round is
    /// over, so they can never fill. Books left without resting orders are
    /// then eligible for the existing 300s retention purge in get_state.
    /// Returns the total number of orders expired.
    pub fn expire_stale_resting_orders(&self, max_age_ms: i64) -> usize {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut books = self.orderbooks.write();
        let mut total = 0usize;
        for (ticker, book) in books.iter_mut() {
            let before = book.resting_orders.len();
            book.resting_orders
                .retain(|o| now_ms - o.placed_at_ms <= max_age_ms);
            let expired = before - book.resting_orders.len();
            if expired > 0 {
                total += expired;
                info!(
                    "🧹 [RESTING ORDER EXPIRY] {}: {} resting order(s) older than {}s removed (round over)",
                    ticker,
                    expired,
                    max_age_ms / 1000
                );
            }
        }
        total
    }

    /// Cancel all resting maker orders for a strategy (optionally for a specific ticker)
    pub fn cancel_strategy_orders(&self, strategy_id: &str, ticker: Option<&str>) -> usize {
        self.cancel_strategy_orders_filtered(strategy_id, ticker, None, None, None)
    }

    /// Cancel a strategy's resting orders with optional ticker, side, and
    /// price-range filters (note-009: per-side gate pulls cancel one side's
    /// dust rungs; exit re-anchoring cancels a single price level).
    pub fn cancel_strategy_orders_filtered(
        &self,
        strategy_id: &str,
        ticker: Option<&str>,
        side: Option<OrderSide>,
        min_price_cents: Option<i64>,
        max_price_cents: Option<i64>,
    ) -> usize {
        let mut books = self.orderbooks.write();
        let mut cancelled = 0;
        if let Some(t) = ticker {
            if let Some(book) = books.get_mut(t) {
                cancelled += book.cancel_resting_orders_filtered(
                    strategy_id,
                    side,
                    min_price_cents,
                    max_price_cents,
                );
            }
        } else {
            for book in books.values_mut() {
                cancelled += book.cancel_resting_orders_filtered(
                    strategy_id,
                    side,
                    min_price_cents,
                    max_price_cents,
                );
            }
        }
        if cancelled > 0 {
            info!("🚨 [RESTING ORDER CANCELLED] Strat: {} | Ticker: {:?} | {} order(s) pulled",
                strategy_id, ticker, cancelled);
        }
        cancelled
    }

    /// Settle all open positions across all strategies for a resolved contract.
    /// Settlement pays $1.00/contract with no fee.
    pub fn settle_market(&self, ticker: &str, outcome_is_yes: bool) {
        let snapshot = {
            let mut ports = self.portfolios.write();
            for (strat_id, port) in ports.iter_mut() {
                if let Some(rec) = port.settle_contract(ticker, outcome_is_yes) {
                    info!(
                        "🎯 [SHADOW SETTLEMENT] Strat: {} | {} ({:?}) | Outcome: {} | PnL: {}${:.2} | Win: {}",
                        strat_id, ticker, rec.side, rec.official_outcome,
                        if rec.net_pnl_usd >= 0.0 { "+" } else { "" },
                        rec.net_pnl_usd, rec.is_win
                    );
                }
            }
            ports.clone()
        };
        crate::portfolio::save_portfolios_to_disk(&snapshot);
    }
}
