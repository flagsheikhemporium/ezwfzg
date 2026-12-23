// 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
//! Strategy Virtual Portfolio & Accounting Ledger
//! Tracks cash balance, active inventory, fill receipts, and settlement PnL.

use crate::orderbook::{ContractOrderbook, OrderSide};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Reported profit_factor when a strategy has wins and zero losses. A true
/// profit factor would be +infinity, which JSON cannot carry; this finite cap
/// keeps the wire value serializable while signaling "loss-free so far".
pub const PROFIT_FACTOR_LOSS_FREE_CAP: f64 = 1000.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub contract_ticker: String,
    pub side: OrderSide,
    pub contracts_count: i64,
    pub total_cost_cents: i64,
    pub avg_price_cents: f64,
    pub opened_at_utc: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FillReceipt {
    pub fill_id: String,
    pub timestamp_utc: String,
    pub strategy_id: String,
    pub contract_ticker: String,
    pub side: OrderSide,
    pub fill_price_cents: i64,
    pub quantity: i64,
    pub total_cost_usd: f64,
    /// Kalshi taker fee charged on this fill (0 for maker fills).
    /// `serde(default)` keeps pre-fee persisted droplet JSON loadable.
    #[serde(default)]
    pub fee_usd: f64,
    pub is_maker: bool,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettlementRecord {
    pub settlement_id: String,
    pub timestamp_utc: String,
    pub strategy_id: String,
    pub contract_ticker: String,
    pub side: OrderSide,
    pub contracts_count: i64,
    pub entry_cost_usd: f64,
    pub settlement_payout_usd: f64,
    pub net_pnl_usd: f64,
    pub official_outcome: String,
    pub is_win: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyShadowMetrics {
    pub strategy_id: String,
    pub virtual_cash_usd: f64,
    pub allocated_capital_usd: f64,
    pub realized_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub total_trades: u32,
    pub wins_count: u32,
    pub losses_count: u32,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub ev_per_trade: f64,
    pub max_drawdown_usd: f64,
    pub rolling_regime_win_rate_pct: f64, // Last 10 trades win rate
    pub is_regime_favorable: bool,        // True if rolling win rate >= 75.0%
    pub pnl_history: Vec<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyPortfolio {
    pub strategy_id: String,
    pub initial_capital_usd: f64,
    pub cash_usd: f64,
    pub positions: HashMap<String, Position>, // Ticker -> Position
    pub fill_history: Vec<FillReceipt>,
    pub settlement_history: Vec<SettlementRecord>,
    pub pnl_history: Vec<f64>,
}

impl StrategyPortfolio {
    pub fn new(strategy_id: String, initial_capital_usd: f64) -> Self {
        Self {
            strategy_id,
            initial_capital_usd,
            cash_usd: initial_capital_usd,
            positions: HashMap::new(),
            fill_history: Vec::new(),
            settlement_history: Vec::new(),
            pnl_history: Vec::new(),
        }
    }

    /// Record a paper fill and update positions & cash
    pub fn record_fill(&mut self, receipt: FillReceipt) {
        self.cash_usd -= receipt.total_cost_usd + receipt.fee_usd;
        
        let entry = self.positions.entry(receipt.contract_ticker.clone()).or_insert_with(|| Position {
            contract_ticker: receipt.contract_ticker.clone(),
            side: receipt.side,
            contracts_count: 0,
            total_cost_cents: 0,
            avg_price_cents: 0.0,
            opened_at_utc: receipt.timestamp_utc.clone(),
        });

        // If accumulating same side
        if entry.side == receipt.side {
            entry.contracts_count += receipt.quantity;
            entry.total_cost_cents += receipt.fill_price_cents * receipt.quantity;
            entry.avg_price_cents = entry.total_cost_cents as f64 / entry.contracts_count as f64;
        } else {
            // Netting / Paired Spread Capture in Binary Options:
            // Holding 1 YES @ p_yes and buying 1 NO @ p_no guarantees $1.00 redemption at expiration!
            // Profit = 100¢ - (p_yes + p_no).
            let closed_contracts = entry.contracts_count.min(receipt.quantity);
            let entry_unit_cost_cents = entry.avg_price_cents;
            let receipt_unit_cost_cents = receipt.fill_price_cents as f64;
            let total_pair_cost_cents = entry_unit_cost_cents + receipt_unit_cost_cents;
            
            // Paired box redemption: $1.00 payout per paired contract
            let redemption_payout_usd = (closed_contracts as f64 * 100.0) / 100.0;
            let pair_entry_cost_usd = (closed_contracts as f64 * total_pair_cost_cents) / 100.0;
            let round_trip_net_pnl_usd = redemption_payout_usd - pair_entry_cost_usd;

            // Credit cash with guaranteed $1.00 paired redemption
            self.cash_usd += redemption_payout_usd;

            let current_cum_pnl = self.settlement_history.iter().map(|s| s.net_pnl_usd).sum::<f64>() + round_trip_net_pnl_usd;
            self.pnl_history.push(current_cum_pnl);

            let spread_rec = SettlementRecord {
                settlement_id: format!("SHD-SPREAD-{}", rand::random::<u32>()),
                timestamp_utc: chrono::Utc::now().to_rfc3339(),
                strategy_id: self.strategy_id.clone(),
                contract_ticker: receipt.contract_ticker.clone(),
                side: entry.side,
                contracts_count: closed_contracts,
                entry_cost_usd: pair_entry_cost_usd,
                settlement_payout_usd: redemption_payout_usd,
                net_pnl_usd: round_trip_net_pnl_usd,
                official_outcome: "PAIRED_SPREAD_CAPTURE".to_string(),
                is_win: round_trip_net_pnl_usd >= 0.0,
            };
            self.settlement_history.push(spread_rec);

            // Update remaining position count
            entry.contracts_count -= closed_contracts;
            if entry.contracts_count <= 0 {
                // If the receipt had MORE contracts than open position, flip the position side
                let remaining_receipt_qty = receipt.quantity - closed_contracts;
                if remaining_receipt_qty > 0 {
                    entry.side = receipt.side;
                    entry.contracts_count = remaining_receipt_qty;
                    entry.total_cost_cents = receipt.fill_price_cents * remaining_receipt_qty;
                    entry.avg_price_cents = receipt.fill_price_cents as f64;
                } else {
                    self.positions.remove(&receipt.contract_ticker);
                }
            } else {
                entry.total_cost_cents = (entry.contracts_count as f64 * entry.avg_price_cents).round() as i64;
            }
        }

        self.fill_history.push(receipt);
    }

    /// Settle a contract market position against official Oracle / Kalshi outcome
    pub fn settle_contract(&mut self, ticker: &str, official_outcome_yes: bool) -> Option<SettlementRecord> {
        let pos = self.positions.remove(ticker)?;
        let is_win = match pos.side {
            OrderSide::Yes => official_outcome_yes,
            OrderSide::No => !official_outcome_yes,
        };

        let payout_per_contract_cents = if is_win { 100 } else { 0 };
        let total_payout_cents = payout_per_contract_cents * pos.contracts_count;
        let entry_cost_usd = pos.total_cost_cents as f64 / 100.0;
        let settlement_payout_usd = total_payout_cents as f64 / 100.0;
        let net_pnl_usd = settlement_payout_usd - entry_cost_usd;

        self.cash_usd += settlement_payout_usd;

        let current_cum_pnl = self.settlement_history.iter().map(|s| s.net_pnl_usd).sum::<f64>() + net_pnl_usd;
        self.pnl_history.push(current_cum_pnl);

        let rec = SettlementRecord {
            settlement_id: format!("SHD-SETTLE-{}", rand::random::<u32>()),
            timestamp_utc: chrono::Utc::now().to_rfc3339(),
            strategy_id: self.strategy_id.clone(),
            contract_ticker: ticker.to_string(),
            side: pos.side,
            contracts_count: pos.contracts_count,
            entry_cost_usd,
            settlement_payout_usd,
            net_pnl_usd,
            official_outcome: if official_outcome_yes { "YES".to_string() } else { "NO".to_string() },
            is_win,
        };

        self.settlement_history.push(rec.clone());
        Some(rec)
    }

    /// Mark-to-market unrealized P&L of open positions against the current
    /// books: a YES position is valued at best_yes_bid, a NO position at
    /// best_no_bid (what it could be liquidated for). If the relevant side is
    /// missing, fall back to the last trade price; if there is no trade
    /// either, fall back to cost (0 unrealized).
    ///
    /// A position whose ROUND HAS ENDED must never be marked off resting bids:
    /// the book stopped updating at close, so those bids are frozen fiction
    /// (observed live 2026-08-28: worthless positions marked +$32 for an
    /// hour). Expired rounds mark at the final trade print — the closest
    /// available proxy for the settlement outcome — until settlement lands.
    pub fn unrealized_pnl_usd(&self, books: &HashMap<String, ContractOrderbook>) -> f64 {
        let now_sec = chrono::Utc::now().timestamp();
        let mut unrealized = 0.0;
        for (ticker, pos) in &self.positions {
            if pos.contracts_count <= 0 {
                continue;
            }
            let mark_cents: f64 = books
                .get(ticker)
                .and_then(|b| {
                    let round_over = b.expiration_time_sec > 0 && now_sec > b.expiration_time_sec;
                    let last_side_trade = |side: OrderSide| {
                        b.last_trade_price_cents.map(|p| match side {
                            OrderSide::Yes => p as f64,
                            OrderSide::No => (100 - p) as f64,
                        })
                    };
                    if round_over {
                        return last_side_trade(pos.side);
                    }
                    // A CROSSED book's displayed bids are stale fiction — the
                    // salvage forensics (note-026) found $135 of $146 terminal
                    // "unrealized" resting on bids no print ever touched.
                    // Crossed books mark at the last trade, never the bid.
                    if b.crossed {
                        return last_side_trade(pos.side);
                    }
                    // PRINTABLE mark: walk displayed depth for the position's
                    // full size — the top bid alone overstates what a real
                    // liquidation of `contracts_count` lots could fetch.
                    let levels: Vec<(i64, i64)> = match pos.side {
                        OrderSide::Yes => b.yes_bids.iter().rev().map(|(&p, &q)| (p, q)).collect(),
                        OrderSide::No => b.no_bids.iter().rev().map(|(&p, &q)| (p, q)).collect(),
                    };
                    if levels.is_empty() {
                        return last_side_trade(pos.side);
                    }
                    // Book depth is in centi-lots; walk in that unit.
                    let mut remaining = pos.contracts_count * 100;
                    let mut value_centicents: f64 = 0.0;
                    let mut lowest_walked = levels[0].0;
                    for (p, q) in levels {
                        if remaining <= 0 {
                            break;
                        }
                        let take = remaining.min(q);
                        value_centicents += (take * p) as f64;
                        remaining -= take;
                        lowest_walked = p;
                    }
                    if remaining > 0 {
                        // Shortfall beyond displayed depth: value it at the
                        // lowest level walked (optimistic-but-bounded), never
                        // above it.
                        value_centicents += (remaining * lowest_walked) as f64;
                    }
                    Some(value_centicents / (pos.contracts_count * 100) as f64)
                })
                .unwrap_or(pos.avg_price_cents);
            unrealized +=
                (mark_cents * pos.contracts_count as f64 - pos.total_cost_cents as f64) / 100.0;
        }
        unrealized
    }

    /// Compute summary metrics for the strategy controller.
    /// Legacy entry point without book access: unrealized P&L falls back to 0
    /// (cost basis). Prefer `get_metrics_marked` when books are available.
    pub fn get_metrics(&self) -> StrategyShadowMetrics {
        self.get_metrics_marked(&HashMap::new())
    }

    /// Compute summary metrics with open positions marked against live books.
    pub fn get_metrics_marked(&self, books: &HashMap<String, ContractOrderbook>) -> StrategyShadowMetrics {
        let realized_pnl: f64 = self.settlement_history.iter().map(|s| s.net_pnl_usd).sum();
        let total_trades = self.settlement_history.len() as u32;
        let wins_count = self.settlement_history.iter().filter(|s| s.is_win).count() as u32;
        let losses_count = total_trades - wins_count;
        // NOTE: despite the `_pct` name, this wire value is a FRACTION in
        // [0, 1] (e.g. 0.75, not 75.0). Downstream consumers already expect
        // fractions, so the semantics are intentionally kept.
        let win_rate_pct = if total_trades > 0 { wins_count as f64 / total_trades as f64 } else { 0.0 };

        let total_gross_profit: f64 = self.settlement_history.iter().filter(|s| s.net_pnl_usd > 0.0).map(|s| s.net_pnl_usd).sum();
        let total_gross_loss: f64 = self.settlement_history.iter().filter(|s| s.net_pnl_usd < 0.0).map(|s| s.net_pnl_usd.abs()).sum();
        // Loss-free strategies report the documented finite cap instead of the
        // undefined division (see PROFIT_FACTOR_LOSS_FREE_CAP).
        let profit_factor = if total_gross_loss > 0.0 {
            total_gross_profit / total_gross_loss
        } else if total_gross_profit > 0.0 && wins_count > 0 {
            PROFIT_FACTOR_LOSS_FREE_CAP
        } else {
            0.0
        };
        let ev_per_trade = if total_trades > 0 { realized_pnl / total_trades as f64 } else { 0.0 };

        // Max drawdown calculation
        let mut peak = 0.0;
        let mut max_dd = 0.0;
        let mut cum = 0.0;
        for s in &self.settlement_history {
            cum += s.net_pnl_usd;
            if cum > peak { peak = cum; }
            let dd = peak - cum;
            if dd > max_dd { max_dd = dd; }
        }

        // Rolling 10-candle regime fitness.
        // NOTE: like win_rate_pct, this `_pct` field is a FRACTION in [0, 1]
        // on the wire — kept intentionally for downstream consumers.
        let last_10: Vec<&SettlementRecord> = self.settlement_history.iter().rev().take(10).collect();
        let rolling_win_rate = if !last_10.is_empty() {
            let w = last_10.iter().filter(|s| s.is_win).count();
            w as f64 / last_10.len() as f64
        } else {
            0.0
        };

        StrategyShadowMetrics {
            strategy_id: self.strategy_id.clone(),
            virtual_cash_usd: self.cash_usd,
            allocated_capital_usd: self.initial_capital_usd,
            realized_pnl_usd: realized_pnl,
            unrealized_pnl_usd: self.unrealized_pnl_usd(books),
            total_trades,
            wins_count,
            losses_count,
            win_rate_pct,
            profit_factor,
            ev_per_trade,
            max_drawdown_usd: max_dd,
            rolling_regime_win_rate_pct: rolling_win_rate,
            is_regime_favorable: rolling_win_rate >= 0.75,
            pnl_history: self.pnl_history.clone(),
        }
    }
}

/// Disk persistence can be disabled (e.g. in tests) by setting
/// SHADOW_EXCHANGE_NO_PERSIST=1 in the environment.
fn persistence_disabled() -> bool {
    std::env::var("SHADOW_EXCHANGE_NO_PERSIST").map(|v| !v.is_empty()).unwrap_or(false)
}

pub fn save_portfolios_to_disk(portfolios: &HashMap<String, StrategyPortfolio>) {
    if persistence_disabled() {
        return;
    }
    let _ = std::fs::create_dir_all("data");
    let _ = std::fs::create_dir_all("./data");
    let json = serde_json::to_string_pretty(portfolios).unwrap_or_default();
    let _ = std::fs::write("data/shadow_portfolios.json", &json);
    let _ = std::fs::write("./data/shadow_portfolios.json", &json);
}

pub fn load_portfolios_from_disk() -> HashMap<String, StrategyPortfolio> {
    if persistence_disabled() {
        return HashMap::new();
    }
    for path in &["data/shadow_portfolios.json", "./data/shadow_portfolios.json"] {
        if let Ok(content) = std::fs::read_to_string(path) {
            if let Ok(ports) = serde_json::from_str::<HashMap<String, StrategyPortfolio>>(&content) {
                if !ports.is_empty() {
                    tracing::info!("💾 [SHADOW EXCHANGE] Restored {} portfolios from {}", ports.len(), path);
                    return ports;
                }
            }
        }
    }
    HashMap::new()
}

