// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
//! Shadow Exchange REST & WebSocket Server

use crate::matching::{ShadowMatchingEngine, ShadowOrderRequest, ShadowOrderResponse};
use crate::orderbook::ContractOrderbook;
use crate::portfolio::StrategyShadowMetrics;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tower_http::cors::CorsLayer;

#[derive(Clone)]
pub struct AppState {
    pub engine: ShadowMatchingEngine,
}

#[derive(Debug, Deserialize)]
pub struct SettleRequest {
    pub ticker: String,
    pub outcome_is_yes: bool,
}

#[derive(Debug, Serialize)]
pub struct ShadowStateResponse {
    pub active_books: HashMap<String, ContractOrderbook>,
    pub enrolled_strategies: Vec<String>,
    pub total_settled_trades: u32,
}

#[derive(Debug, Deserialize)]
pub struct CancelOrdersRequest {
    pub strategy_id: String,
    pub market_ticker: Option<String>,
    /// Optional filters (note-009): per-side gate pulls pass `side` +
    /// `max_price_cents`; exit re-anchoring pins a single level with
    /// `side` + `min_price_cents` == `max_price_cents`. Omitted filters
    /// match everything (legacy cancel-all behavior).
    #[serde(default)]
    pub side: Option<crate::orderbook::OrderSide>,
    #[serde(default)]
    pub min_price_cents: Option<i64>,
    #[serde(default)]
    pub max_price_cents: Option<i64>,
}

/// Flat per-series projection of the freshest synced Kalshi book, consumed by
/// StrategyRunner in place of 21 sequential external Kalshi REST calls.
#[derive(Debug, Serialize)]
pub struct MarketSummary {
    pub series_ticker: String,
    pub ticker: String,
    pub floor_strike: f64,
    pub yes_bid: Option<i64>,
    pub yes_ask: Option<i64>,
    pub expiration_time_sec: i64,
    pub last_update_ms: i64,
}

/// note-007 falsified the documented "T-30s orderbook freeze": the real tape
/// prints to 0.1s before close, so the exchange mirror must accept late flow.
/// A minimal 2s guard remains only to refuse orders that could never reach
/// the real matching engine before settlement. Strategy-level window floors
/// (runner T<=32s, the example ladder manager, LWS-06 entry window) carry the actual
/// trading discipline.
const KALSHI_FREEZE_WINDOW_SEC: i64 = 2;

/// Seconds remaining in the current 15-minute round for a UTC epoch second.
/// Rounds align to :00/:15/:30/:45; at an exact boundary a NEW round has just
/// begun, so this returns 900 (never 0). Orders are frozen when the result is
/// <= KALSHI_FREEZE_WINDOW_SEC.
fn seconds_remaining_in_round(epoch_sec: i64) -> i64 {
    900 - (epoch_sec % 900)
}

pub fn create_router(engine: ShadowMatchingEngine) -> Router {
    let state = AppState { engine };

    Router::new()
        .route("/api/shadow/order", post(submit_order))
        .route("/api/shadow/cancel", post(cancel_orders))
        .route("/api/shadow/orderbook/:ticker", get(get_orderbook))
        .route("/api/shadow/portfolio/:strategy_id", get(get_portfolio))
        .route(
            "/api/shadow/portfolio/reset/:strategy_id",
            post(reset_portfolio),
        )
        .route("/api/shadow/metrics/:strategy_id", get(get_metrics))
        .route("/api/shadow/settle", post(settle_market))
        .route("/api/shadow/state", get(get_state))
        .route("/api/shadow/markets", get(get_markets))
        .route("/api/shadow/fills", get(get_recent_fills))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn cancel_orders(
    State(state): State<AppState>,
    Json(req): Json<CancelOrdersRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let cancelled = state.engine.cancel_strategy_orders_filtered(
        &req.strategy_id,
        req.market_ticker.as_deref(),
        req.side,
        req.min_price_cents,
        req.max_price_cents,
    );
    Ok(Json(serde_json::json!({
        "success": true,
        "cancelled_count": cancelled,
        "strategy_id": req.strategy_id,
        "market_ticker": req.market_ticker
    })))
}

async fn get_recent_fills(
    State(state): State<AppState>,
) -> Json<Vec<crate::portfolio::FillReceipt>> {
    let ports = state.engine.portfolios.read();
    let mut all_fills: Vec<crate::portfolio::FillReceipt> = ports
        .values()
        .flat_map(|p| p.fill_history.clone())
        .collect();
    all_fills.sort_by(|a, b| b.timestamp_utc.cmp(&a.timestamp_utc));
    all_fills.truncate(50);
    Json(all_fills)
}

async fn reset_portfolio(
    State(state): State<AppState>,
    Path(strategy_id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    state.engine.reset_strategy(&strategy_id, 1000.00);
    Ok(Json(serde_json::json!({
        "success": true,
        "strategy_id": strategy_id,
        "message": "Strategy shadow portfolio reset to $1,000.00 baseline"
    })))
}

async fn submit_order(
    State(state): State<AppState>,
    Json(req): Json<ShadowOrderRequest>,
) -> Result<Json<ShadowOrderResponse>, (StatusCode, String)> {
    // Mirror Kalshi's terminal freeze: rounds are aligned to :00/:15/:30/:45 UTC,
    // and the real exchange rejects all order flow in the final 30 seconds.
    let rem_in_round = seconds_remaining_in_round(chrono::Utc::now().timestamp());
    if rem_in_round <= KALSHI_FREEZE_WINDOW_SEC {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "orderbook_frozen: T-{}s is inside the Kalshi 14m30s halt window",
                rem_in_round
            ),
        ));
    }
    let strat = req.strategy_id.clone();
    let ticker = req.contract_ticker.clone();
    match state.engine.execute_order(req) {
        Ok(resp) => {
            if !resp.success {
                tracing::warn!(
                    "🚫 [ORDER REFUSED] {} on {}: {} ({})",
                    strat,
                    ticker,
                    resp.status,
                    resp.rejection_reason.as_deref().unwrap_or("no reason")
                );
            }
            Ok(Json(resp))
        }
        Err(e) => {
            tracing::warn!("🚫 [ORDER INVALID] {} on {}: {}", strat, ticker, e);
            Err((StatusCode::BAD_REQUEST, e.to_string()))
        }
    }
}

/// One entry per series: the freshest actively-synced Kalshi book, projected to
/// the scalar fields StrategyRunner needs (ticker, strike, best yes bid/ask).
async fn get_markets(State(state): State<AppState>) -> Json<Vec<MarketSummary>> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    // Openness comes from the discovery loop, not delta recency: under the WS
    // feed a quiet-but-open book receives no messages for long stretches.
    let open = {
        let o = state.engine.open_markets.read();
        if now_ms - o.refreshed_ms <= 90_000 {
            Some(o.tickers.clone())
        } else {
            None // discovery stale/never ran — fall back to update recency
        }
    };
    let books = state.engine.orderbooks.read();
    let mut best: HashMap<String, MarketSummary> = HashMap::new();

    for (ticker, book) in books.iter() {
        let open_meta = match &open {
            Some(set) => match set.get(ticker) {
                Some(meta) => Some(*meta),
                None => continue, // discovery says this market is not open
            },
            None => {
                if now_ms - book.last_update_ms > 10_000 {
                    continue;
                }
                None
            }
        };
        let series = ticker.split('-').next().unwrap_or(ticker).to_string();
        let summary = MarketSummary {
            series_ticker: series.clone(),
            ticker: ticker.clone(),
            floor_strike: open_meta.map(|(s, _)| s).unwrap_or(book.floor_strike),
            yes_bid: book.best_yes_bid().map(|(p, _)| p),
            yes_ask: book.best_yes_ask().map(|(p, _)| p),
            expiration_time_sec: open_meta
                .map(|(_, e)| e)
                .unwrap_or(book.expiration_time_sec),
            last_update_ms: book.last_update_ms,
        };
        let replace = match best.get(&series) {
            None => true,
            // Around a round boundary both the expiring and the new book can be
            // fresh; prefer the newer round (later fabricated expiration).
            Some(cur) if (summary.last_update_ms - cur.last_update_ms).abs() <= 2_000 => {
                summary.expiration_time_sec > cur.expiration_time_sec
            }
            Some(cur) => summary.last_update_ms > cur.last_update_ms,
        };
        if replace {
            best.insert(series, summary);
        }
    }

    let mut out: Vec<MarketSummary> = best.into_values().collect();
    out.sort_by(|a, b| a.series_ticker.cmp(&b.series_ticker));
    Json(out)
}

async fn get_orderbook(
    State(state): State<AppState>,
    Path(ticker): Path<String>,
) -> Result<Json<ContractOrderbook>, (StatusCode, String)> {
    let books = state.engine.orderbooks.read();
    if let Some(book) = books.get(&ticker) {
        Ok(Json(book.clone()))
    } else {
        Err((
            StatusCode::NOT_FOUND,
            format!("Ticker {} not found", ticker),
        ))
    }
}

async fn get_portfolio(
    State(state): State<AppState>,
    Path(strategy_id): Path<String>,
) -> Result<Json<crate::portfolio::StrategyPortfolio>, (StatusCode, String)> {
    let ports = state.engine.portfolios.read();
    if let Some(port) = ports.get(&strategy_id) {
        Ok(Json(port.clone()))
    } else {
        Err((
            StatusCode::NOT_FOUND,
            format!("Strategy {} not found", strategy_id),
        ))
    }
}

async fn get_metrics(
    State(state): State<AppState>,
    Path(strategy_id): Path<String>,
) -> Result<Json<StrategyShadowMetrics>, (StatusCode, String)> {
    // Lock order: orderbooks before portfolios (engine-wide invariant).
    let books = state.engine.orderbooks.read();
    let ports = state.engine.portfolios.read();
    if let Some(port) = ports.get(&strategy_id) {
        Ok(Json(port.get_metrics_marked(&books)))
    } else {
        // Return default clean baseline if not yet executed
        Ok(Json(StrategyShadowMetrics {
            strategy_id: strategy_id.clone(),
            virtual_cash_usd: 1000.0,
            allocated_capital_usd: 1000.0,
            realized_pnl_usd: 0.0,
            unrealized_pnl_usd: 0.0,
            total_trades: 0,
            wins_count: 0,
            losses_count: 0,
            win_rate_pct: 0.0,
            profit_factor: 0.0,
            ev_per_trade: 0.0,
            max_drawdown_usd: 0.0,
            rolling_regime_win_rate_pct: 0.0,
            is_regime_favorable: false,
            pnl_history: vec![],
        }))
    }
}

async fn settle_market(
    State(state): State<AppState>,
    Json(req): Json<SettleRequest>,
) -> impl IntoResponse {
    state.engine.settle_market(&req.ticker, req.outcome_is_yes);
    Json(serde_json::json!({
        "success": true,
        "ticker": req.ticker,
        "outcome": if req.outcome_is_yes { "YES" } else { "NO" }
    }))
}

async fn get_state(State(state): State<AppState>) -> Json<ShadowStateResponse> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    {
        let mut books = state.engine.orderbooks.write();
        books.retain(|_, b| (now_ms - b.last_update_ms) < 300_000 || !b.resting_orders.is_empty());
    }

    let books = state.engine.orderbooks.read().clone();
    let ports = state.engine.portfolios.read();
    let strategies: Vec<String> = ports.keys().cloned().collect();
    let total_trades: u32 = ports
        .values()
        .map(|p| p.settlement_history.len() as u32)
        .sum();

    Json(ShadowStateResponse {
        active_books: books,
        enrolled_strategies: strategies,
        total_settled_trades: total_trades,
    })
}

#[cfg(test)]
mod freeze_window_tests {
    use super::{seconds_remaining_in_round, KALSHI_FREEZE_WINDOW_SEC};

    /// Mirrors the submit_order rejection predicate exactly.
    fn frozen(epoch_sec: i64) -> bool {
        seconds_remaining_in_round(epoch_sec) <= KALSHI_FREEZE_WINDOW_SEC
    }

    // A round boundary aligned to :00/:15/:30/:45 UTC (2026-01-01 00:00:00).
    const ROUND_END: i64 = 1_767_225_600;

    #[test]
    fn late_window_is_tradeable_per_sdr007() {
        // note-007: prints run to the wire — T-30..T-3 must accept orders
        // (the LWS-06 lane enters at T-30..T-10).
        for t in [30, 15, 10, 3] {
            assert!(!frozen(ROUND_END - t), "T-{}s must be tradeable", t);
        }
    }

    #[test]
    fn terminal_2s_guard_holds() {
        assert!(frozen(ROUND_END - 2));
        assert!(frozen(ROUND_END - 1));
        assert!(!frozen(ROUND_END - 3));
    }

    #[test]
    fn round_boundary_starts_a_fresh_round() {
        // epoch % 900 == 0 -> a NEW round has 900s remaining; orders flow again.
        assert_eq!(seconds_remaining_in_round(ROUND_END), 900);
        assert!(!frozen(ROUND_END));
        assert!(!frozen(ROUND_END + 1));
    }

    #[test]
    fn guard_recurs_every_quarter_hour() {
        for k in 0..4i64 {
            let end = ROUND_END + k * 900;
            assert!(frozen(end - 2), "round +{}m missed terminal guard", k * 15);
            assert!(!frozen(end - 3), "round +{}m froze too early", k * 15);
        }
    }
}
