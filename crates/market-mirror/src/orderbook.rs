// free signals: https://194-242-56-10.sslip.io/m/gh
//! 1:1 Tick-Level and Depth-Level Orderbook Tracking
//! Maintains full L2 ladder depth ($1¢ -> 99¢) per contract market.
//!
//! Fill realism model (P0 overhaul):
//! - Resting maker orders carry a `queue_ahead` counter (displayed depth at their
//!   price level at placement time). They only fill when NEW, deduplicated trade
//!   prints trade at-or-through their level, and only after the print volume has
//!   depleted the queue ahead of them. Print volume is spent at most once across
//!   all virtual orders (standard L2 queue-position approximation).
//! - Crossed snapshots (best_yes_bid + best_no_bid >= 100) mark the book
//!   untradeable for taker sweeps until the next consistent snapshot.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// Bounded memory for the per-book seen-trade-id dedup set.
const MAX_SEEN_TRADE_IDS: usize = 4096;

/// Strategies that rest a multi-level price LADDER per side (one order per
/// price level, all live at once). For these, `add_resting_order` only
/// replaces a stale duplicate at the same price level; single-quote maker
/// strategies (e.g. strategy-a) keep the historical replace-per-side behavior
/// they rely on when re-quoting without an explicit cancel.
pub fn strategy_places_ladders(strategy_id: &str) -> bool {
    matches!(strategy_id, "EXAMPLE-LADDER")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderSide {
    Yes,
    No,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderbookLevel {
    pub price_cents: i64,
    pub quantity: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestingMakerOrder {
    pub order_id: String,
    pub strategy_id: String,
    pub contract_ticker: String,
    pub side: OrderSide,
    pub price_cents: i64,
    pub original_qty: i64,
    pub remaining_qty: i64,
    pub placed_at_utc: String,
    pub placed_at_ms: i64,
    /// Displayed depth at this price level (same side) when the order was placed.
    /// Trade prints at-or-through the level must deplete this before the virtual
    /// order fills. `serde(default)` keeps legacy persisted state loadable.
    #[serde(default)]
    pub queue_ahead: i64,
}

/// A deduplicated Kalshi trade print awaiting maker-fill processing.
/// Each print's volume is spendable at most once across all virtual orders.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradePrint {
    pub trade_id: String,
    /// Print price expressed on the YES side (Kalshi convention).
    pub yes_price_cents: i64,
    /// Remaining unspent volume from this print, in CENTI-LOTS (contracts × 100
    /// — Kalshi counts are fractional post-fp-migration).
    pub count: i64,
    pub time_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContractOrderbook {
    pub ticker: String,
    pub floor_strike: f64,
    pub expiration_time_sec: i64,
    /// Price cents -> quantity in CENTI-LOTS (contracts × 100). Kalshi's fp
    /// migration made contract counts FRACTIONAL ("150.50"); integer-lot
    /// storage stranded 1-lot phantom levels when real depth emptied to a
    /// fraction (confirmed live 2026-08-30: every stale drift top carried
    /// exactly q1). Centi-lots keep delta arithmetic EXACT; conversions to
    /// whole lots happen only at the fill/API boundaries.
    pub yes_bids: BTreeMap<i64, i64>,
    pub no_bids: BTreeMap<i64, i64>,
    pub resting_orders: Vec<RestingMakerOrder>,
    pub last_trade_price_cents: Option<i64>,
    pub last_trade_qty: Option<i64>,
    pub last_trade_time_ms: Option<i64>,
    pub last_update_ms: i64,
    /// True while the latest snapshot is internally inconsistent
    /// (best_yes_bid + best_no_bid >= 100). Taker sweeps are refused in this state.
    #[serde(default)]
    pub crossed: bool,
    /// Kalshi trade ids already processed (dedup for maker fills).
    #[serde(default)]
    pub seen_trade_ids: HashSet<String>,
    /// FIFO ordering of `seen_trade_ids` for bounded-memory pruning.
    #[serde(default)]
    pub seen_trade_id_order: VecDeque<String>,
    /// NEW prints not yet consumed by the maker-fill matcher.
    #[serde(default)]
    pub pending_prints: Vec<TradePrint>,
}

impl ContractOrderbook {
    pub fn new(ticker: String, floor_strike: f64, expiration_time_sec: i64) -> Self {
        Self {
            ticker,
            floor_strike,
            expiration_time_sec,
            yes_bids: BTreeMap::new(),
            no_bids: BTreeMap::new(),
            resting_orders: Vec::new(),
            last_trade_price_cents: None,
            last_trade_qty: None,
            last_trade_time_ms: None,
            last_update_ms: chrono::Utc::now().timestamp_millis(),
            crossed: false,
            seen_trade_ids: HashSet::new(),
            seen_trade_id_order: VecDeque::new(),
            pending_prints: Vec::new(),
        }
    }

    fn displayed_depth(&self, side: OrderSide, price_cents: i64) -> i64 {
        match side {
            OrderSide::Yes => self.yes_bids.get(&price_cents).copied().unwrap_or(0),
            OrderSide::No => self.no_bids.get(&price_cents).copied().unwrap_or(0),
        }
    }

    fn refresh_crossed_flag(&mut self) {
        self.crossed = match (self.best_yes_bid(), self.best_no_bid()) {
            (Some((yb, _)), Some((nb, _))) => yb + nb >= 100,
            _ => false,
        };
    }

    /// Update orderbook snapshot from Kalshi REST/WS.
    /// When displayed depth at a resting order's level drops between snapshots
    /// (cancellations), its `queue_ahead` is reduced proportionally — the
    /// standard L2 approximation that cancellations are uniformly distributed
    /// through the queue.
    pub fn set_snapshot(&mut self, yes_levels: Vec<(i64, i64)>, no_levels: Vec<(i64, i64)>) {
        // Capture pre-snapshot depth at each resting order's level.
        let old_depths: Vec<i64> = self
            .resting_orders
            .iter()
            .map(|o| self.displayed_depth(o.side, o.price_cents))
            .collect();

        self.yes_bids.clear();
        self.no_bids.clear();
        // SUM colliding levels: 15m markets use a tapered_deci_cent grid
        // (0.1c ticks below 10c / above 90c), so several protocol levels can
        // map onto one integer-cent key — overwriting silently dropped their
        // depth (kalshi_ws_audit D5; full deci-cent keys are the phase-2 fix).
        for (p, q) in yes_levels {
            if q > 0 && p > 0 && p < 100 {
                *self.yes_bids.entry(p).or_insert(0) += q;
            }
        }
        for (p, q) in no_levels {
            if q > 0 && p > 0 && p < 100 {
                *self.no_bids.entry(p).or_insert(0) += q;
            }
        }

        // Proportional queue-ahead adjustment on displayed-depth decreases.
        let new_depths: Vec<i64> = self
            .resting_orders
            .iter()
            .map(|o| self.displayed_depth(o.side, o.price_cents))
            .collect();
        for (order, (&old_d, &new_d)) in self
            .resting_orders
            .iter_mut()
            .zip(old_depths.iter().zip(new_depths.iter()))
        {
            if old_d > 0 && new_d < old_d && order.queue_ahead > 0 {
                let scaled =
                    (order.queue_ahead as f64 * new_d as f64 / old_d as f64).floor() as i64;
                order.queue_ahead = scaled.max(0);
            }
            // Never more queue ahead than the level currently displays.
            order.queue_ahead = order.queue_ahead.min(new_d.max(0));
        }

        self.refresh_crossed_flag();
        self.last_update_ms = chrono::Utc::now().timestamp_millis();
    }

    /// Apply incremental delta (Kalshi WS v2 `orderbook_delta`).
    /// Negative deltas proportionally reduce `queue_ahead` of resting orders at
    /// that level (same approximation as `set_snapshot`).
    pub fn apply_delta(&mut self, side: OrderSide, price_cents: i64, delta_qty: i64) {
        if price_cents <= 0 || price_cents >= 100 {
            return;
        }
        let book = match side {
            OrderSide::Yes => &mut self.yes_bids,
            OrderSide::No => &mut self.no_bids,
        };
        let current = book.get(&price_cents).copied().unwrap_or(0);
        let updated = current + delta_qty;
        if updated > 0 {
            book.insert(price_cents, updated);
        } else {
            book.remove(&price_cents);
        }

        if delta_qty < 0 && current > 0 {
            let new_depth = updated.max(0);
            for order in self
                .resting_orders
                .iter_mut()
                .filter(|o| o.side == side && o.price_cents == price_cents)
            {
                if order.queue_ahead > 0 {
                    let scaled =
                        (order.queue_ahead as f64 * new_depth as f64 / current as f64).floor()
                            as i64;
                    order.queue_ahead = scaled.clamp(0, new_depth);
                }
            }
        }

        self.refresh_crossed_flag();
        self.last_update_ms = chrono::Utc::now().timestamp_millis();
    }

    /// Best YES bid (highest price anyone is offering to buy YES)
    pub fn best_yes_bid(&self) -> Option<(i64, i64)> {
        self.yes_bids.iter().next_back().map(|(&p, &q)| (p, q))
    }

    /// Best YES ask (derived: 100 - highest NO bid)
    pub fn best_yes_ask(&self) -> Option<(i64, i64)> {
        self.no_bids.iter().next_back().map(|(&p, &q)| (100 - p, q))
    }

    /// Best NO bid (highest price anyone is offering to buy NO)
    pub fn best_no_bid(&self) -> Option<(i64, i64)> {
        self.no_bids.iter().next_back().map(|(&p, &q)| (p, q))
    }

    /// Best NO ask (derived: 100 - highest YES bid)
    pub fn best_no_ask(&self) -> Option<(i64, i64)> {
        self.yes_bids.iter().next_back().map(|(&p, &q)| (100 - p, q))
    }

    /// Get sorted depth of available asks when placing a BUY TAKER order.
    /// Quantities are returned in WHOLE LOTS (centi-lots floored /100 — a
    /// fractional remainder is not takeable by our integer-lot orders).
    /// If buying YES: matches against NO bids (ask price = 100 - no_bid_price, lowest ask first)
    /// If buying NO: matches against YES bids (ask price = 100 - yes_bid_price, lowest ask first)
    pub fn available_taker_asks(&self, side: OrderSide, max_price_cents: i64) -> Vec<(i64, i64)> {
        let mut levels = Vec::new();
        match side {
            OrderSide::Yes => {
                // Buying YES takes from NO bids.
                // For NO bid p, YES ask = 100 - p.
                // Higher NO bid -> Lower YES ask (better price).
                for (&no_bid_p, &qty) in self.no_bids.iter().rev() {
                    let yes_ask_p = 100 - no_bid_p;
                    if yes_ask_p <= max_price_cents && qty >= 100 {
                        levels.push((yes_ask_p, qty / 100));
                    }
                }
            }
            OrderSide::No => {
                // Buying NO takes from YES bids.
                // For YES bid p, NO ask = 100 - p.
                for (&yes_bid_p, &qty) in self.yes_bids.iter().rev() {
                    let no_ask_p = 100 - yes_bid_p;
                    if no_ask_p <= max_price_cents && qty >= 100 {
                        levels.push((no_ask_p, qty / 100));
                    }
                }
            }
        }
        levels
    }

    /// Deduct filled liquidity from the book. `qty_consumed` is WHOLE LOTS.
    pub fn consume_liquidity(&mut self, side: OrderSide, fill_price_cents: i64, qty_consumed: i64) {
        let qty_centi = qty_consumed * 100;
        match side {
            OrderSide::Yes => {
                // Consumed YES ask -> deduct from NO bid @ 100 - fill_price_cents
                let no_bid_p = 100 - fill_price_cents;
                if let Some(current) = self.no_bids.get_mut(&no_bid_p) {
                    *current = (*current - qty_centi).max(0);
                    if *current == 0 {
                        self.no_bids.remove(&no_bid_p);
                    }
                }
            }
            OrderSide::No => {
                // Consumed NO ask -> deduct from YES bid @ 100 - fill_price_cents
                let yes_bid_p = 100 - fill_price_cents;
                if let Some(current) = self.yes_bids.get_mut(&yes_bid_p) {
                    *current = (*current - qty_centi).max(0);
                    if *current == 0 {
                        self.yes_bids.remove(&yes_bid_p);
                    }
                }
            }
        }
        self.last_update_ms = chrono::Utc::now().timestamp_millis();
    }

    /// Record a live Kalshi trade print, deduplicated by Kalshi trade id.
    /// `count` is in CENTI-LOTS (contracts × 100). Returns true only for
    /// prints never seen before; only those can trigger maker fills, and each
    /// print's volume is spent at most once.
    pub fn record_trade_print(
        &mut self,
        trade_id: &str,
        yes_price_cents: i64,
        count: i64,
        time_ms: i64,
    ) -> bool {
        if trade_id.is_empty() || count <= 0 || !(1..=99).contains(&yes_price_cents) {
            return false;
        }
        if self.seen_trade_ids.contains(trade_id) {
            return false;
        }
        self.seen_trade_ids.insert(trade_id.to_string());
        self.seen_trade_id_order.push_back(trade_id.to_string());
        while self.seen_trade_id_order.len() > MAX_SEEN_TRADE_IDS {
            if let Some(evicted) = self.seen_trade_id_order.pop_front() {
                self.seen_trade_ids.remove(&evicted);
            }
        }
        self.last_trade_price_cents = Some(yes_price_cents);
        self.last_trade_qty = Some(count);
        self.last_trade_time_ms = Some(time_ms);
        self.pending_prints.push(TradePrint {
            trade_id: trade_id.to_string(),
            yes_price_cents,
            count,
            time_ms,
        });
        true
    }

    /// Add a resting maker order to the queue. `queue_ahead` is initialized to
    /// the currently displayed depth at the order's level (other participants
    /// standing ahead in the real queue).
    pub fn add_resting_order(&mut self, mut order: RestingMakerOrder) {
        // Remove older orders from the same strategy for the same ticker & side
        // to avoid stale duplicates. Ladder strategies deliberately rest at
        // MANY price levels per side concurrently, so for them only an order
        // at the SAME price level is a stale duplicate — other levels are
        // legitimate concurrent ladder rungs and must coexist.
        let is_ladder = strategy_places_ladders(&order.strategy_id);
        self.resting_orders.retain(|o| {
            !(o.strategy_id == order.strategy_id
                && o.side == order.side
                && (!is_ladder || o.price_cents == order.price_cents))
        });
        order.queue_ahead = self.displayed_depth(order.side, order.price_cents);
        self.resting_orders.push(order);
    }

    /// Cancel all resting maker orders for a specific strategy
    pub fn cancel_resting_orders(&mut self, strategy_id: &str) -> usize {
        self.cancel_resting_orders_filtered(strategy_id, None, None, None)
    }

    /// Cancel a strategy's resting maker orders matching optional side and
    /// price-range filters; `None` matches everything. Ladder strategies use
    /// this for per-side gate pulls (side + max_price) and single-level exit
    /// re-anchoring (side + min_price == max_price) without disturbing their
    /// other concurrent rungs.
    pub fn cancel_resting_orders_filtered(
        &mut self,
        strategy_id: &str,
        side: Option<OrderSide>,
        min_price_cents: Option<i64>,
        max_price_cents: Option<i64>,
    ) -> usize {
        let initial_len = self.resting_orders.len();
        self.resting_orders.retain(|o| {
            !(o.strategy_id == strategy_id
                && side.map_or(true, |s| o.side == s)
                && min_price_cents.map_or(true, |p| o.price_cents >= p)
                && max_price_cents.map_or(true, |p| o.price_cents <= p))
        });
        initial_len - self.resting_orders.len()
    }

    /// Match resting maker orders against NEW deduplicated trade prints only.
    ///
    /// Queue-position model:
    /// - A resting YES bid at p is eligible when a print trades at yes price <= p.
    /// - A resting NO bid at p is eligible when a print trades at no price
    ///   (100 - yes_price) <= p.
    /// - Print volume first depletes `queue_ahead`; only the excess fills the
    ///   virtual order. Volume already charged at a level by this print counts
    ///   against every later-placed order at the same level (it stood ahead of
    ///   them too) without being charged to the pool twice.
    /// - Orders are allocated in placement-time order; a print's volume is
    ///   spent at most once across all portfolios' orders.
    ///
    /// `caps` maps strategy_id -> additional contracts that strategy may still
    /// take on this market; fills are clamped against it BEFORE consuming
    /// volume, so consumed quantity always equals booked quantity. Missing
    /// entries are treated as unconstrained.
    pub fn match_resting_orders(
        &mut self,
        caps: &mut HashMap<String, i64>,
    ) -> Vec<(RestingMakerOrder, i64, i64)> {
        if self.pending_prints.is_empty() {
            return Vec::new();
        }
        let prints: Vec<TradePrint> = std::mem::take(&mut self.pending_prints);

        // Placement-time processing order (stable for equal timestamps).
        let mut order_indices: Vec<usize> = (0..self.resting_orders.len()).collect();
        order_indices.sort_by_key(|&i| self.resting_orders[i].placed_at_ms);

        let mut executed_fills: Vec<(RestingMakerOrder, i64, i64)> = Vec::new();

        for print in prints {
            let mut pool = print.count;
            // Volume this print has consumed per (side, level) — shared queue
            // depletion across all virtual orders at the same level.
            let mut level_consumed: HashMap<(OrderSide, i64), i64> = HashMap::new();

            for &idx in &order_indices {
                if pool <= 0 {
                    break;
                }
                let order = &mut self.resting_orders[idx];
                if order.remaining_qty <= 0 {
                    continue;
                }
                let eligible = match order.side {
                    OrderSide::Yes => print.yes_price_cents <= order.price_cents,
                    OrderSide::No => (100 - print.yes_price_cents) <= order.price_cents,
                };
                if !eligible {
                    continue;
                }

                // Queue arithmetic runs in CENTI-LOTS (pool = print volume in
                // centi-lots; queue_ahead initialized from centi-lot displayed
                // depth); our fills convert to WHOLE LOTS at the boundary.
                let level_key = (order.side, order.price_cents);
                let consumed_here = level_consumed.entry(level_key).or_insert(0);
                let effective_queue = (order.queue_ahead - *consumed_here).max(0);
                let depleted = effective_queue.min(pool);
                pool -= depleted;
                *consumed_here += depleted;
                order.queue_ahead = (order.queue_ahead - *consumed_here).max(0);

                if order.queue_ahead > 0 || pool <= 0 {
                    continue; // Still behind others in queue, or print exhausted.
                }

                let cap = caps
                    .get(order.strategy_id.as_str())
                    .copied()
                    .unwrap_or(i64::MAX);
                let fill_qty = order.remaining_qty.min(pool / 100).min(cap.max(0));
                if fill_qty <= 0 {
                    continue;
                }
                pool -= fill_qty * 100;
                if let Some(c) = caps.get_mut(order.strategy_id.as_str()) {
                    *c -= fill_qty;
                }
                order.remaining_qty -= fill_qty;
                executed_fills.push((order.clone(), order.price_cents, fill_qty));
            }
            // Any leftover print volume was absorbed by the rest of the real
            // book; it is never carried over (spent at most once).
        }

        self.resting_orders.retain(|o| o.remaining_qty > 0);
        executed_fills
    }
}
