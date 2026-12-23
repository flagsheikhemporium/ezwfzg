// free signals: https://194-242-56-10.sslip.io/m/gh
//! Kalshi market-data feed for the Shadow Exchange.
//!
//! Primary feed: Kalshi WebSocket v2 (`wss://.../trade-api/ws/v2`), subscribing
//! to the `orderbook_delta` channel (orderbook_snapshot + orderbook_delta with
//! seq numbers) and the `trade` channel for all active 15m market tickers.
//! The upgrade request carries the same RSA-PSS-SHA256 auth headers as REST
//! (KALSHI-ACCESS-KEY / -SIGNATURE / -TIMESTAMP over timestamp+"GET"+path),
//! mirroring crates/executor/src/execution/live_kalshi_rest.rs. Credentials
//! come from env (KALSHI_KEY_ID / KALSHI_KEY_PATH) or config/kalshi_accounts.json;
//! there are NO compiled-in credentials — without keys the WS stays down and
//! the REST fallback carries the feed.
//!
//! Fallback feed: the original 500ms full-snapshot REST poller, automatically
//! active whenever the WS has been disconnected/unauthenticated for >5s
//! (transitions are logged), and automatically paused when the WS recovers.
//!
//! Market discovery: REST /markets?series_ticker=...&status=open, refreshed
//! every 30s for round rollover; both feeds consume the discovered set.

use crate::matching::ShadowMatchingEngine;
use crate::orderbook::{ContractOrderbook, OrderSide};
use anyhow::{anyhow, bail, Result};
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use reqwest::Client;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use rsa::signature::{RandomizedSigner, SignatureEncoding};
use rsa::RsaPrivateKey;
use serde::Deserialize;
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

const KALSHI_REST_URL: &str = "https://api.elections.kalshi.com/trade-api/v2";
const KALSHI_WS_URL: &str = "wss://api.elections.kalshi.com/trade-api/ws/v2";
/// Path signed into the WS upgrade auth headers (query-free, per Kalshi spec).
const KALSHI_WS_SIGN_PATH: &str = "/trade-api/ws/v2";
/// Per-session WS subscription state (kalshi_ws_audit.md fix design item 1).
#[derive(Default)]
struct WsSession {
    ob_sid: Option<i64>,
    /// Next expected seq on the orderbook sid; 0 = adopt from first message.
    ob_next_seq: i64,
    trade_sid: Option<i64>,
    /// Server-acknowledged market list on the orderbook subscription.
    ob_markets: std::collections::HashSet<String>,
    /// Tickers whose snapshot base has arrived this session — deltas for
    /// anything else are dropped-and-counted, never applied baseless.
    snapshotted: std::collections::HashSet<String>,
    pending: HashMap<i64, PendingCmd>,
    next_cmd_id: i64,
    gap_escalation_until_ms: i64,
    counters: WsCounters,
    last_counter_log_ms: i64,
}

enum PendingCmd {
    SubscribeOb(std::collections::HashSet<String>),
    SubscribeTrade,
    AddMarkets(Vec<String>),
    DeleteMarkets(Vec<String>),
    GetSnapshot,
}

#[derive(Default)]
struct WsCounters {
    snapshots_applied: u64,
    snapshots_unrecognized: u64,
    deltas_applied: u64,
    deltas_dropped_no_snapshot: u64,
    parse_failures: u64,
    unknown_msg_types: u64,
    unknown_frames: u64,
    seq_dups: u64,
    seq_gaps: u64,
    ok_acks: u64,
    errors: u64,
    foreign_trades: u64,
    firehose_drops: u64,
}

impl WsSession {
    fn next_id(&mut self) -> i64 {
        self.next_cmd_id += 1;
        self.next_cmd_id
    }
    fn maybe_log_counters(&mut self) {
        let now = chrono::Utc::now().timestamp_millis();
        if now - self.last_counter_log_ms < 60_000 {
            return;
        }
        self.last_counter_log_ms = now;
        let c = &self.counters;
        info!(
            "📊 [SHADOW WS] 60s health: snaps {} (unrecognized {}), deltas {} (baseless-dropped {}), seq dups {} gaps {}, parse-fails {}, unknown types {}, oks {}, errors {}, foreign trades {}, firehose-drops {} | markets {} snapshotted {}",
            c.snapshots_applied, c.snapshots_unrecognized, c.deltas_applied,
            c.deltas_dropped_no_snapshot, c.seq_dups, c.seq_gaps, c.parse_failures,
            c.unknown_msg_types, c.ok_acks, c.errors, c.foreign_trades, c.firehose_drops,
            self.ob_markets.len(), self.snapshotted.len()
        );
    }
}

/// REST fallback engages when the WS has been silent for longer than this.
const WS_STALE_AFTER_MS: i64 = 5_000;

// ---------------------------------------------------------------------------
// Trade firehose recorder: every trade on the exchange (we already subscribe
// to the unfiltered `trade` channel) appended as compact CSV on the DROPLET —
// `data/firehose/firehose_YYYYMMDD.csv`, lines
// `ts_ms,ticker,yes_price_decicents,count_fp,taker_side` (~55 B). Sized for
// ~2 GB/day average, ~6 GB/day peak raw; a companion timer gzips prior days
// (~10:1) and retains 10. A disk guard pauses writing below 5 GB free.
// Opportunity-discovery dataset : ground truth
// for all 14 series and everything else Kalshi trades — no mirror involved.
// ---------------------------------------------------------------------------

const FIREHOSE_MIN_FREE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

fn spawn_firehose_writer() -> tokio::sync::mpsc::Sender<String> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(65_536);
    tokio::spawn(async move {
        use std::io::Write;
        let _ = std::fs::create_dir_all("data/firehose");
        let mut day = String::new();
        let mut writer: Option<std::io::BufWriter<std::fs::File>> = None;
        let mut last_flush = std::time::Instant::now();
        let mut last_disk_check = std::time::Instant::now();
        let mut disk_ok = true;
        loop {
            let line = match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(l)) => Some(l),
                Ok(None) => break,
                Err(_) => None, // timeout: flush pass
            };
            if last_disk_check.elapsed().as_secs() >= 60 {
                last_disk_check = std::time::Instant::now();
                let free = fs2::available_space("data").unwrap_or(u64::MAX);
                let was_ok = disk_ok;
                disk_ok = free >= FIREHOSE_MIN_FREE_BYTES;
                if was_ok && !disk_ok {
                    warn!("⛔ [FIREHOSE] disk below 5 GB free — recorder paused");
                } else if !was_ok && disk_ok {
                    info!("✅ [FIREHOSE] disk recovered — recorder resumed");
                }
            }
            if let Some(line) = line {
                if !disk_ok {
                    continue;
                }
                let today = chrono::Utc::now().format("%Y%m%d").to_string();
                if today != day || writer.is_none() {
                    if let Some(mut w) = writer.take() {
                        let _ = w.flush();
                    }
                    day = today;
                    writer = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(format!("data/firehose/firehose_{}.csv", day))
                        .ok()
                        .map(std::io::BufWriter::new);
                }
                if let Some(w) = writer.as_mut() {
                    let _ = writeln!(w, "{}", line);
                }
            }
            if last_flush.elapsed().as_secs() >= 5 {
                last_flush = std::time::Instant::now();
                if let Some(w) = writer.as_mut() {
                    let _ = w.flush();
                }
            }
        }
    });
    tx
}
/// Ignore REST trade prints older than this at first sight (protects against
/// re-ingesting history after a restart; ids dedup everything after that).
const MAX_REST_PRINT_AGE_MS: i64 = 60_000;

/// All Kalshi-registered 15m series. NOTE (verified 2026-08-27): 7 of these
/// are registered but DORMANT — they have never listed a single market (open
/// or settled): ADA, BCH, TON, PLATINUM, PALLADIUM, INX, NDQ. The live
/// universe is the other 14. Kept subscribed so a Kalshi launch is picked up
/// automatically; discovery polls are concurrent and cheap. (Kalshi also
/// registers KXCRYPTOLEAD15M and KXCRYPTOCOMP15M, which we do not track.)
const ACTIVE_SERIES: &[&str] = &[
    // Crypto Mega & Layer-1s
    "KXBTC15M",
    "KXETH15M",
    "KXSOL15M",
    "KXBNB15M",
    "KXXRP15M",
    "KXDOGE15M",
    "KXADA15M",
    "KXNEAR15M",
    "KXBCH15M",
    "KXZEC15M",
    "KXTON15M",
    "KXHYPE15M",
    // Equity Indices
    "KXINX15M",
    "KXNDQ15M",
    // Metals & Commodities
    "KXGOLD15M",
    "KXSILVER15M",
    "KXCOPPER15M",
    "KXPLATINUM15M",
    "KXPALLADIUM15M",
    "KXWTI15M",
    "KXNATGAS15M",
];

// ---------------------------------------------------------------------------
// Credential resolution + RSA-PSS signing (mirrors live_kalshi_rest.rs; env >
// config file, and deliberately NO compiled-in fallback credentials).
// ---------------------------------------------------------------------------

fn read_config_account(field: &str) -> Option<String> {
    let candidate_paths = [
        "config/kalshi_accounts.json",
        "../config/kalshi_accounts.json",
        "../../config/kalshi_accounts.json",
    ];
    for path in candidate_paths {
        if let Ok(txt) = std::fs::read_to_string(path) {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                if let Some(arr) = v.as_array() {
                    if let Some(active) = arr.iter().find(|a| {
                        a.get("is_active").and_then(|b| b.as_bool()).unwrap_or(false)
                    }) {
                        if let Some(s) = active.get(field).and_then(|v| v.as_str()) {
                            return Some(s.to_string());
                        }
                    }
                    if let Some(first) = arr.first() {
                        if let Some(s) = first.get(field).and_then(|v| v.as_str()) {
                            return Some(s.to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

fn resolve_ws_credentials() -> Option<(String, String)> {
    let key_id = std::env::var("KALSHI_KEY_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| read_config_account("key_id"))?;
    let key_path = std::env::var("KALSHI_KEY_PATH")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| read_config_account("private_key_pem_or_path"))?;
    Some((key_id, key_path))
}

fn load_signing_key(key_path: &str) -> Result<SigningKey<Sha256>> {
    let pem_str = std::fs::read_to_string(key_path)
        .or_else(|_| std::fs::read_to_string(format!("../{}", key_path)))
        .or_else(|_| std::fs::read_to_string(format!("../../{}", key_path)))?;
    let private_key = RsaPrivateKey::from_pkcs8_pem(&pem_str)
        .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&pem_str))?;
    Ok(SigningKey::<Sha256>::new(private_key))
}

fn build_ws_request(
    key_id: &str,
    signing_key: &SigningKey<Sha256>,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    let now_ms = chrono::Utc::now().timestamp_millis().to_string();
    let msg = format!("{}GET{}", now_ms, KALSHI_WS_SIGN_PATH);
    let mut rng = rand::thread_rng();
    let sig = signing_key.sign_with_rng(&mut rng, msg.as_bytes());
    let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig.to_bytes());

    let mut request = KALSHI_WS_URL.into_client_request()?;
    let headers = request.headers_mut();
    headers.insert("KALSHI-ACCESS-KEY", key_id.parse()?);
    headers.insert("KALSHI-ACCESS-SIGNATURE", sig_b64.parse()?);
    headers.insert("KALSHI-ACCESS-TIMESTAMP", now_ms.parse()?);
    Ok(request)
}

// ---------------------------------------------------------------------------
// REST JSON shapes
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct MarketsResponse {
    markets: Vec<KalshiMarketJson>,
}

#[derive(Debug, Deserialize)]
struct KalshiMarketJson {
    ticker: String,
    floor_strike: Option<f64>,
    expiration_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OrderbookResponse {
    orderbook: Option<OrderbookData>,
    orderbook_fp: Option<OrderbookFpData>,
}

#[derive(Debug, Deserialize)]
struct OrderbookData {
    yes: Option<Vec<Vec<i64>>>, // [[price, qty], ...]
    no: Option<Vec<Vec<i64>>>,  // [[price, qty], ...]
}

#[derive(Debug, Deserialize)]
struct OrderbookFpData {
    yes_dollars: Option<Vec<Vec<String>>>, // [["0.6500", "5000.00"], ...]
    no_dollars: Option<Vec<Vec<String>>>,
}

#[derive(Debug, Deserialize)]
struct TradesResp {
    trades: Option<Vec<TradeJson>>,
}

#[derive(Debug, Deserialize)]
struct TradeJson {
    trade_id: Option<String>,
    yes_price: Option<i64>,
    yes_price_dollars: Option<String>,
    count: Option<i64>,
    count_fp: Option<String>,
    created_time: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct MarketMeta {
    floor_strike: f64,
    expiration_time_sec: i64,
}

// ---------------------------------------------------------------------------
// ShadowBookSync
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct ShadowBookSync {
    engine: ShadowMatchingEngine,
    client: Client,
    /// Millis timestamp of the last healthy WS activity (0 = never connected).
    last_ws_ok_ms: Arc<AtomicI64>,
    /// Whether the REST fallback is currently carrying the feed (log edges only).
    rest_active: Arc<AtomicBool>,
    /// Discovered open 15m markets: ticker -> meta. Refreshed every 30s.
    active_markets: Arc<RwLock<HashMap<String, MarketMeta>>>,
    /// Firehose recorder channel (all-trades → droplet CSV; see recorder above).
    firehose_tx: tokio::sync::mpsc::Sender<String>,
    /// Tickers the drift tripwire has flagged for an in-band WS re-snapshot
    /// (persistent divergence from official REST, or a stuck crossed book —
    /// e.g. a stale level whose removal delta was lost). Drained on the WS
    /// tick into `update_subscription get_snapshot`: the protocol-sanctioned,
    /// seq-stamped, race-free self-heal.
    resnapshot_queue: Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
}

impl ShadowBookSync {
    pub fn new(engine: ShadowMatchingEngine) -> Self {
        Self {
            engine,
            client: Client::builder().timeout(Duration::from_secs(5)).build().unwrap_or_default(),
            last_ws_ok_ms: Arc::new(AtomicI64::new(0)),
            rest_active: Arc::new(AtomicBool::new(false)),
            active_markets: Arc::new(RwLock::new(HashMap::new())),
            firehose_tx: spawn_firehose_writer(),
            resnapshot_queue: Arc::new(parking_lot::Mutex::new(std::collections::HashSet::new())),
        }
    }

    /// Run the full feed: market discovery (30s), Kalshi WS v2 (primary), and
    /// the 500ms REST poller as automatic fallback while the WS is down.
    pub async fn run_sync_loop(&self) {
        info!("⚡ [SHADOW BOOK SYNC] Starting Kalshi feed: WS v2 primary + 500ms REST fallback...");

        let discovery = self.clone();
        tokio::spawn(async move { discovery.run_discovery_loop().await });

        let ws = self.clone();
        tokio::spawn(async move { ws.run_ws_loop().await });

        // REST fallback cadence loop (runs in this task).
        // DRIFT COMPARATOR (2026-08-30): with the protocol-correct WS
        // session (kalshi_ws_audit.md fixes: fp snapshot keys, single
        // subscription + update_subscription, full-stream seq discipline,
        // in-band get_snapshot recovery), the REST write-path re-anchor is
        // retired — the operator correctly rejected it as a production crutch,
        // and it raced in-flight deltas. The periodic REST fetch survives as
        // a READ-ONLY comparator: top-of-book divergence beyond tolerance is
        // logged and counted, never written. This is the alarm that would
        // have caught the fp-migration drift in minutes.
        const DRIFT_CHECK_EVERY_MS: i64 = 20_000;
        let mut last_drift_check_ms: i64 = 0;
        loop {
            // Resting-order expiry: a 15m round is over 930s after placement;
            // stale resting orders can never fill and previously kept their
            // books retained forever (get_state retention leak).
            self.engine
                .expire_stale_resting_orders(crate::matching::RESTING_ORDER_MAX_AGE_MS);

            let now_ms = chrono::Utc::now().timestamp_millis();
            let ws_fresh = now_ms - self.last_ws_ok_ms.load(Ordering::Relaxed) < WS_STALE_AFTER_MS;
            if ws_fresh {
                if self.rest_active.swap(false, Ordering::Relaxed) {
                    info!("✅ [SHADOW BOOK SYNC] WS feed recovered — pausing REST fallback poller");
                }
                if now_ms - last_drift_check_ms >= DRIFT_CHECK_EVERY_MS {
                    last_drift_check_ms = now_ms;
                    self.compare_books_vs_rest().await;
                }
            } else {
                if !self.rest_active.swap(true, Ordering::Relaxed) {
                    warn!("⚠️ [SHADOW BOOK SYNC] WS feed down/unauthenticated >5s — resuming 500ms REST fallback poller");
                }
                if let Err(e) = self.sync_active_markets().await {
                    warn!("⚠️ [SHADOW BOOK SYNC] Error syncing markets over REST: {}", e);
                }
                last_drift_check_ms = now_ms;
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    // -----------------------------------------------------------------------
    // Market discovery (shared by WS subscriptions and REST fallback)
    // -----------------------------------------------------------------------

    async fn run_discovery_loop(&self) {
        loop {
            if let Err(e) = self.refresh_active_markets().await {
                warn!("⚠️ [SHADOW BOOK SYNC] Market discovery error: {}", e);
            }
            sleep(Duration::from_secs(30)).await;
        }
    }

    async fn refresh_active_markets(&self) -> Result<()> {
        let now_sec = chrono::Utc::now().timestamp();
        let mut futures = Vec::new();
        for &series in ACTIVE_SERIES {
            let client = self.client.clone();
            futures.push(async move {
                let url = format!("{}/markets?series_ticker={}&status=open", KALSHI_REST_URL, series);
                match client.get(&url).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        resp.json::<MarketsResponse>().await.ok().map(|d| d.markets)
                    }
                    _ => None,
                }
            });
        }

        let results = futures_util::future::join_all(futures).await;

        // Merge per series: a failed fetch (timeout, HTTP 429) keeps that
        // series' previous markets rather than dropping it from the open set
        // for 30s. Wholesale replacement made the set — and every route that
        // consults it — flap under Kalshi rate limiting.
        let mut merged: HashMap<String, MarketMeta> = self.active_markets.read().clone();
        let mut any_success = false;
        for (&series, markets_opt) in ACTIVE_SERIES.iter().zip(results.into_iter()) {
            let Some(markets) = markets_opt else { continue };
            any_success = true;
            let prefix = format!("{}-", series);
            merged.retain(|t, _| !t.starts_with(&prefix));
            for m in markets {
                let exp_sec = m
                    .expiration_time
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.timestamp())
                    .unwrap_or(now_sec + 900);
                merged.insert(
                    m.ticker,
                    MarketMeta {
                        floor_strike: m.floor_strike.unwrap_or(0.0),
                        expiration_time_sec: exp_sec,
                    },
                );
            }
        }
        // Retained entries from failed fetches still age out once expired.
        merged.retain(|_, m| m.expiration_time_sec + 60 > now_sec);

        if any_success {
            // Share the authoritative open set with the engine so API routes
            // can distinguish "open but quiet" from "closed" under the WS feed.
            {
                let mut open = self.engine.open_markets.write();
                open.refreshed_ms = chrono::Utc::now().timestamp_millis();
                open.tickers = merged
                    .iter()
                    .map(|(t, m)| (t.clone(), (m.floor_strike, m.expiration_time_sec)))
                    .collect();
            }
            *self.active_markets.write() = merged;
        }
        Ok(())
    }

    fn market_meta(&self, ticker: &str) -> MarketMeta {
        self.active_markets.read().get(ticker).copied().unwrap_or(MarketMeta {
            floor_strike: 0.0,
            expiration_time_sec: chrono::Utc::now().timestamp() + 900,
        })
    }

    // -----------------------------------------------------------------------
    // Trade-print ingestion (shared by WS `trade` channel and REST fallback)
    // -----------------------------------------------------------------------

    /// Feed a (deduplicated) trade print into the maker-fill path. Returns
    /// true if the print was new and maker matching ran.
    fn ingest_trade_print(
        &self,
        ticker: &str,
        trade_id: &str,
        yes_price_cents: i64,
        count: i64,
        time_ms: i64,
    ) -> bool {
        let is_new = {
            let mut books = self.engine.orderbooks.write();
            match books.get_mut(ticker) {
                Some(book) => book.record_trade_print(trade_id, yes_price_cents, count, time_ms),
                None => false,
            }
        };
        if is_new {
            self.engine.process_market_updates(ticker);
        }
        is_new
    }

    // -----------------------------------------------------------------------
    // Kalshi WebSocket v2 primary feed
    // -----------------------------------------------------------------------

    async fn run_ws_loop(&self) {
        let mut warned_no_creds = false;
        loop {
            let Some((key_id, key_path)) = resolve_ws_credentials() else {
                if !warned_no_creds {
                    warn!("⚠️ [SHADOW WS] No Kalshi credentials (KALSHI_KEY_ID/KALSHI_KEY_PATH or config/kalshi_accounts.json) — WS disabled, REST fallback carries the feed");
                    warned_no_creds = true;
                }
                sleep(Duration::from_secs(60)).await;
                continue;
            };
            let signing_key = match load_signing_key(&key_path) {
                Ok(k) => k,
                Err(e) => {
                    if !warned_no_creds {
                        warn!("⚠️ [SHADOW WS] Failed to load Kalshi signing key from {}: {} — WS disabled, REST fallback carries the feed", key_path, e);
                        warned_no_creds = true;
                    }
                    sleep(Duration::from_secs(60)).await;
                    continue;
                }
            };
            warned_no_creds = false;

            match self.run_ws_session(&key_id, &signing_key).await {
                Ok(()) => info!("ℹ️ [SHADOW WS] Session closed cleanly, reconnecting..."),
                Err(e) => warn!("⚠️ [SHADOW WS] Session error: {} — reconnecting in 3s", e),
            }
            sleep(Duration::from_secs(3)).await;
        }
    }

    async fn run_ws_session(&self, key_id: &str, signing_key: &SigningKey<Sha256>) -> Result<()> {
        let request = build_ws_request(key_id, signing_key)?;
        // connect_async has no built-in timeout; a hung TLS/upgrade handshake
        // would otherwise stall this loop forever with no log line.
        let (ws_stream, _resp) =
            tokio::time::timeout(Duration::from_secs(10), tokio_tungstenite::connect_async(request))
                .await
                .map_err(|_| anyhow::anyhow!("ws connect timeout (10s)"))??;
        info!("🔌 [SHADOW WS] Connected to Kalshi WS v2 ({})", KALSHI_WS_URL);
        self.last_ws_ok_ms
            .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);

        let (mut sink, mut stream) = ws_stream.split();
        // Protocol-correct session state (kalshi_ws_audit.md, 2026-08-29):
        // ONE subscription per channel per session; markets ride the orderbook
        // sid via update_subscription; seq is per-sid and covers snapshots,
        // deltas, AND ok responses; get_snapshot is the sanctioned re-anchor.
        let mut sess = WsSession::default();

        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                msg = stream.next() => {
                    let msg = match msg {
                        Some(Ok(m)) => m,
                        Some(Err(e)) => bail!("ws read error: {}", e),
                        None => bail!("ws stream ended"),
                    };
                    self.last_ws_ok_ms
                        .store(chrono::Utc::now().timestamp_millis(), Ordering::Relaxed);
                    match msg {
                        Message::Text(txt) => {
                            let v: serde_json::Value = match serde_json::from_str(&txt) {
                                Ok(v) => v,
                                Err(_) => { sess.counters.parse_failures += 1; continue; }
                            };
                            // Returns Err only for session-fatal states (double
                            // gap, terminal channel error) — reconnect handles it.
                            if let Err(e) = self.handle_ws_message(&v, &mut sess, &mut sink).await {
                                self.drop_all_book_levels();
                                return Err(e);
                            }
                        }
                        Message::Ping(p) => { let _ = sink.send(Message::Pong(p)).await; }
                        Message::Close(frame) => bail!("ws closed by server: {:?}", frame),
                        _ => { sess.counters.unknown_frames += 1; }
                    }
                }
                _ = tick.tick() => {
                    self.ws_reconcile_subscriptions(&mut sink, &mut sess).await?;
                    // Drain tripwire-flagged books into an in-band re-snapshot
                    // (drift or stuck-crossed): the WS-native self-heal.
                    let flagged: Vec<String> = {
                        let mut q = self.resnapshot_queue.lock();
                        let subscribed_only: Vec<String> = q
                            .iter()
                            .filter(|t| sess.ob_markets.contains(*t))
                            .cloned()
                            .collect();
                        q.clear();
                        subscribed_only
                    };
                    if !flagged.is_empty() {
                        info!("🧭 [SHADOW WS] re-snapshotting {} tripwire-flagged book(s) in-band", flagged.len());
                        self.ws_get_snapshot(&mut sink, &mut sess, flagged).await?;
                    }
                    sink.send(Message::Ping(Vec::new())).await?;
                    sess.maybe_log_counters();
                }
            }
        }
    }

    /// Per-tick subscription reconciliation: establish the two per-channel
    /// subscriptions once, then grow/shrink the orderbook subscription's
    /// market list via update_subscription (the ONLY protocol-legal way —
    /// a second `subscribe` on the same channel is rejected with error 6,
    /// which is exactly how every post-connect 15m round used to end up
    /// with a dead, empty book).
    async fn ws_reconcile_subscriptions<S>(&self, sink: &mut S, sess: &mut WsSession) -> Result<()>
    where
        S: SinkExt<Message> + Unpin,
        S::Error: std::error::Error + Send + Sync + 'static,
    {
        let active: HashSet<String> = self.active_markets.read().keys().cloned().collect();

        // Trade channel: subscribe ONCE, no market filter (all trades; we
        // filter locally) — removes the add/remove problem entirely.
        if sess.trade_sid.is_none() && !sess.pending.values().any(|p| matches!(p, PendingCmd::SubscribeTrade)) {
            let id = sess.next_id();
            let cmd = serde_json::json!({
                "id": id, "cmd": "subscribe",
                "params": { "channels": ["trade"] }
            });
            sink.send(Message::Text(cmd.to_string()))
                .await
                .map_err(|e| anyhow!("ws trade subscribe send failed: {}", e))?;
            sess.pending.insert(id, PendingCmd::SubscribeTrade);
        }

        // Orderbook channel: first non-empty discovery set triggers the one
        // and only `subscribe`; afterwards it's update_subscription.
        match sess.ob_sid {
            None => {
                if !active.is_empty()
                    && !sess.pending.values().any(|p| matches!(p, PendingCmd::SubscribeOb(_)))
                {
                    let list: Vec<String> = active.iter().cloned().collect();
                    let id = sess.next_id();
                    let cmd = serde_json::json!({
                        "id": id, "cmd": "subscribe",
                        "params": { "channels": ["orderbook_delta"], "market_tickers": list }
                    });
                    sink.send(Message::Text(cmd.to_string()))
                        .await
                        .map_err(|e| anyhow!("ws ob subscribe send failed: {}", e))?;
                    sess.pending.insert(id, PendingCmd::SubscribeOb(active.iter().cloned().collect()));
                }
            }
            Some(sid) => {
                let pending_adds: HashSet<String> = sess
                    .pending
                    .values()
                    .filter_map(|p| match p {
                        PendingCmd::AddMarkets(v) => Some(v.iter().cloned()),
                        _ => None,
                    })
                    .flatten()
                    .collect();
                let adds: Vec<String> = active
                    .iter()
                    .filter(|t| !sess.ob_markets.contains(*t) && !pending_adds.contains(*t))
                    .cloned()
                    .collect();
                if !adds.is_empty() {
                    let id = sess.next_id();
                    let cmd = serde_json::json!({
                        "id": id, "cmd": "update_subscription",
                        "params": { "sids": [sid], "market_tickers": adds, "action": "add_markets" }
                    });
                    sink.send(Message::Text(cmd.to_string()))
                        .await
                        .map_err(|e| anyhow!("ws add_markets send failed: {}", e))?;
                    sess.pending.insert(id, PendingCmd::AddMarkets(adds));
                }
                // Prune expired rounds to stay under the per-subscription
                // market limit (error 26).
                let removes: Vec<String> = sess
                    .ob_markets
                    .iter()
                    .filter(|t| !active.contains(*t))
                    .cloned()
                    .collect();
                if !removes.is_empty() {
                    let id = sess.next_id();
                    let cmd = serde_json::json!({
                        "id": id, "cmd": "update_subscription",
                        "params": { "sids": [sid], "market_tickers": removes, "action": "delete_markets" }
                    });
                    sink.send(Message::Text(cmd.to_string()))
                        .await
                        .map_err(|e| anyhow!("ws delete_markets send failed: {}", e))?;
                    sess.pending.insert(id, PendingCmd::DeleteMarkets(removes));
                }
            }
        }
        Ok(())
    }

    /// Request in-band snapshots for `tickers` on the live orderbook sid —
    /// the doc-sanctioned per-market re-anchor (no resubscribe, seq-stamped).
    async fn ws_get_snapshot<S>(&self, sink: &mut S, sess: &mut WsSession, tickers: Vec<String>) -> Result<()>
    where
        S: SinkExt<Message> + Unpin,
        S::Error: std::error::Error + Send + Sync + 'static,
    {
        let Some(sid) = sess.ob_sid else { return Ok(()) };
        if tickers.is_empty() {
            return Ok(());
        }
        let id = sess.next_id();
        let cmd = serde_json::json!({
            "id": id, "cmd": "update_subscription",
            "params": { "sids": [sid], "market_tickers": tickers, "action": "get_snapshot" }
        });
        sink.send(Message::Text(cmd.to_string()))
            .await
            .map_err(|e| anyhow!("ws get_snapshot send failed: {}", e))?;
        sess.pending.insert(id, PendingCmd::GetSnapshot);
        Ok(())
    }

    /// Handle one parsed WS message against the session state. Returns Err
    /// ONLY for session-fatal conditions (double seq gap inside the
    /// escalation window, terminal channel errors) — the caller reconnects.
    async fn handle_ws_message<S>(
        &self,
        v: &serde_json::Value,
        sess: &mut WsSession,
        sink: &mut S,
    ) -> Result<()>
    where
        S: SinkExt<Message> + Unpin,
        S::Error: std::error::Error + Send + Sync + 'static,
    {
        let msg_type = v.get("type").and_then(|t| t.as_str()).unwrap_or("");
        let sid = v.get("sid").and_then(|s| s.as_i64());
        let seq = v.get("seq").and_then(|s| s.as_i64());

        // seq discipline (audit D3): every seq-bearing message on the
        // orderbook sid — snapshot, delta, ok, unsubscribed — consumes one
        // slot in ONE monotonic per-sid stream. Duplicates are dropped;
        // a gap triggers surgical in-band recovery (get_snapshot), and a
        // second gap inside 30s escalates to reconnect.
        let mut on_ob_stream = false;
        if let (Some(sid), Some(seq)) = (sid, seq) {
            if Some(sid) == sess.ob_sid {
                on_ob_stream = true;
                if sess.ob_next_seq == 0 {
                    sess.ob_next_seq = seq + 1;
                } else if seq < sess.ob_next_seq {
                    sess.counters.seq_dups += 1;
                    return Ok(());
                } else if seq > sess.ob_next_seq {
                    sess.counters.seq_gaps += 1;
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    if now_ms < sess.gap_escalation_until_ms {
                        bail!("second ws seq gap within escalation window (sid {}, {} -> {})", sid, sess.ob_next_seq, seq);
                    }
                    warn!("⚠️ [SHADOW WS] seq gap on sid {} ({} expected, {} received) — quarantining books, requesting in-band snapshots", sid, sess.ob_next_seq, seq);
                    sess.gap_escalation_until_ms = now_ms + 30_000;
                    sess.ob_next_seq = seq + 1;
                    // Quarantine: this sid's books are suspect until their
                    // snapshot returns; deltas gated by `snapshotted`.
                    let tickers: Vec<String> = sess.ob_markets.iter().cloned().collect();
                    {
                        let mut books = self.engine.orderbooks.write();
                        for t in &tickers {
                            if let Some(b) = books.get_mut(t) {
                                b.yes_bids.clear();
                                b.no_bids.clear();
                                b.crossed = false;
                            }
                        }
                    }
                    sess.snapshotted.clear();
                    self.ws_get_snapshot(sink, sess, tickers).await?;
                    // The gap message itself is still valid content — fall
                    // through and process it.
                } else {
                    sess.ob_next_seq = seq + 1;
                }
            }
        }
        let _ = on_ob_stream;

        match msg_type {
            "subscribed" => {
                let ch = v
                    .get("msg")
                    .and_then(|m| m.get("channel"))
                    .and_then(|c| c.as_str())
                    .unwrap_or("");
                let new_sid = v.get("msg").and_then(|m| m.get("sid")).and_then(|s| s.as_i64()).or(sid);
                let cmd_id = v.get("id").and_then(|i| i.as_i64());
                let pend = cmd_id.and_then(|i| sess.pending.remove(&i));
                match ch {
                    "orderbook_delta" => {
                        sess.ob_sid = new_sid;
                        sess.ob_next_seq = 0;
                        if let Some(PendingCmd::SubscribeOb(markets)) = pend {
                            sess.ob_markets = markets;
                        }
                        info!(
                            "📡 [SHADOW WS] orderbook_delta subscribed (sid {:?}, {} markets)",
                            sess.ob_sid,
                            sess.ob_markets.len()
                        );
                    }
                    "trade" => {
                        sess.trade_sid = new_sid;
                        info!("📡 [SHADOW WS] trade channel subscribed (sid {:?}, all markets)", sess.trade_sid);
                    }
                    other => {
                        sess.counters.unknown_msg_types += 1;
                        warn!("⚠️ [SHADOW WS] subscribed for unexpected channel {:?}", other);
                    }
                }
            }
            "ok" => {
                sess.counters.ok_acks += 1;
                let cmd_id = v.get("id").and_then(|i| i.as_i64());
                let pend = cmd_id.and_then(|i| sess.pending.remove(&i));
                // Reconcile the authoritative market list the server returns.
                if let Some(list) = v
                    .get("msg")
                    .and_then(|m| m.get("market_tickers"))
                    .and_then(|l| l.as_array())
                {
                    sess.ob_markets = list
                        .iter()
                        .filter_map(|t| t.as_str().map(String::from))
                        .collect();
                }
                if let Some(PendingCmd::AddMarkets(added)) = pend {
                    // Guarantee a base for the new markets regardless of
                    // whether add_markets auto-snapshots (idempotent).
                    self.ws_get_snapshot(sink, sess, added).await?;
                }
            }
            "unsubscribed" => { /* seq consumed above; nothing else */ }
            "orderbook_snapshot" => {
                let Some(msg) = v.get("msg") else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                let Some(ticker) = msg.get("market_ticker").and_then(|t| t.as_str()) else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                // AUDIT D1 (primary root cause of the 2026-08-29 mirror
                // drift): the CURRENT contract is `yes_dollars_fp` /
                // `no_dollars_fp` — dollar-string [price, count_fp] pairs.
                // Detection is by key PRESENCE: an absent side key means a
                // legitimately empty side, never "try another generation".
                let num = |v: &serde_json::Value, scale: f64| -> Option<i64> {
                    v.as_i64().or_else(|| {
                        v.as_str()
                            .and_then(|s| s.parse::<f64>().ok())
                            .map(|f| (f * scale).round() as i64)
                    })
                };
                // Quantities parse to CENTI-LOTS (x100) so fractional fp
                // counts stay EXACT — integer rounding stranded q1 phantom
                // levels (confirmed 2026-08-30).
                let parse_key = |key: &str, dollars: bool| -> Option<Vec<(i64, i64)>> {
                    msg.get(key).and_then(|a| a.as_array()).map(|arr| {
                        arr.iter()
                            .filter_map(|lvl| {
                                let l = lvl.as_array()?;
                                let p = num(l.first()?, if dollars { 100.0 } else { 1.0 })?;
                                let q = num(l.get(1)?, 100.0)?;
                                Some((p, q))
                            })
                            .collect()
                    })
                };
                let fp_yes = parse_key("yes_dollars_fp", true);
                let fp_no = parse_key("no_dollars_fp", true);
                let (yes_levels, no_levels) = if fp_yes.is_some() || fp_no.is_some() {
                    (fp_yes.unwrap_or_default(), fp_no.unwrap_or_default())
                } else if msg.get("yes").is_some() || msg.get("no").is_some() {
                    (
                        parse_key("yes", false).unwrap_or_default(),
                        parse_key("no", false).unwrap_or_default(),
                    )
                } else if msg.get("yes_dollars").is_some() || msg.get("no_dollars").is_some() {
                    (
                        parse_key("yes_dollars", true).unwrap_or_default(),
                        parse_key("no_dollars", true).unwrap_or_default(),
                    )
                } else {
                    // Side keys are "Optional — will not exist if there are
                    // no Yes/No offers": a msg holding ONLY the required
                    // market_ticker/market_id is a legitimate EMPTY snapshot
                    // (brand-new round, zero orders) — apply the empty base
                    // so deltas may follow. Anything with additional unknown
                    // keys is a genuinely unrecognized generation: refuse
                    // loudly, never wipe.
                    let only_required = msg
                        .as_object()
                        .map(|o| o.keys().all(|k| k == "market_ticker" || k == "market_id"))
                        .unwrap_or(false);
                    if only_required {
                        (Vec::new(), Vec::new())
                    } else {
                        sess.counters.snapshots_unrecognized += 1;
                        if sess.counters.snapshots_unrecognized <= 3 {
                            warn!("⚠️ [SHADOW WS] snapshot for {} had no recognized side keys: {}", ticker, msg);
                        }
                        return Ok(());
                    }
                };
                sess.counters.snapshots_applied += 1;
                sess.snapshotted.insert(ticker.to_string());
                let meta = self.market_meta(ticker);
                {
                    let mut books = self.engine.orderbooks.write();
                    let entry = books.entry(ticker.to_string()).or_insert_with(|| {
                        ContractOrderbook::new(ticker.to_string(), meta.floor_strike, meta.expiration_time_sec)
                    });
                    entry.floor_strike = meta.floor_strike;
                    entry.expiration_time_sec = meta.expiration_time_sec;
                    entry.set_snapshot(yes_levels, no_levels);
                }
            }
            "orderbook_delta" => {
                let Some(msg) = v.get("msg") else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                // Both generations: integer `price`/`delta`, or fp
                // `price_dollars`/`delta_fp` strings.
                let price = msg.get("price").and_then(|p| p.as_i64()).or_else(|| {
                    msg.get("price_dollars")
                        .and_then(|p| p.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .map(|d| (d * 100.0).round() as i64)
                });
                // Delta in CENTI-LOTS: fp strings parse exactly (x100);
                // legacy integer deltas scale up.
                let delta = msg
                    .get("delta")
                    .and_then(|d| d.as_i64())
                    .map(|n| n * 100)
                    .or_else(|| {
                        msg.get("delta_fp")
                            .and_then(|d| d.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .map(|f| (f * 100.0).round() as i64)
                    });
                let (Some(ticker), Some(price), Some(delta)) = (
                    msg.get("market_ticker").and_then(|t| t.as_str()),
                    price,
                    delta,
                ) else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                let side = match msg.get("side").and_then(|s| s.as_str()) {
                    Some("yes") => OrderSide::Yes,
                    Some("no") => OrderSide::No,
                    _ => {
                        sess.counters.parse_failures += 1;
                        return Ok(());
                    }
                };
                // Snapshot-gate (audit item 6): a delta may NEVER be applied
                // to a baseless book — that is exactly how empty-base drift
                // compounds. Dropped-and-counted until the base arrives.
                if !sess.snapshotted.contains(ticker) {
                    sess.counters.deltas_dropped_no_snapshot += 1;
                    return Ok(());
                }
                sess.counters.deltas_applied += 1;
                let mut books = self.engine.orderbooks.write();
                if let Some(book) = books.get_mut(ticker) {
                    book.apply_delta(side, price, delta);
                }
            }
            "trade" => {
                let Some(msg) = v.get("msg") else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                let Some(ticker) = msg.get("market_ticker").and_then(|t| t.as_str()) else {
                    sess.counters.parse_failures += 1;
                    return Ok(());
                };
                // FIREHOSE: record EVERY trade (ours and foreign) before any
                // filtering — compact CSV, deci-cent price, raw fp count.
                {
                    let ts_ms_raw = msg
                        .get("ts_ms")
                        .and_then(|t| t.as_i64())
                        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
                    let price_deci = msg
                        .get("yes_price_dollars")
                        .and_then(|p| p.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .map(|d| (d * 1000.0).round() as i64)
                        .or_else(|| msg.get("yes_price").and_then(|p| p.as_i64()).map(|c| c * 10));
                    if let Some(pd) = price_deci {
                        let count_fp = msg
                            .get("count_fp")
                            .and_then(|c| c.as_str())
                            .map(String::from)
                            .or_else(|| msg.get("count").and_then(|c| c.as_i64()).map(|n| n.to_string()))
                            .unwrap_or_default();
                        let taker = msg
                            .get("taker_outcome_side")
                            .or_else(|| msg.get("taker_side"))
                            .and_then(|t| t.as_str())
                            .unwrap_or("");
                        let line = format!("{},{},{},{},{}", ts_ms_raw, ticker, pd, count_fp, taker);
                        if self.firehose_tx.try_send(line).is_err() {
                            sess.counters.firehose_drops += 1;
                        }
                    }
                }
                // The trade channel is now subscribed WITHOUT a market filter
                // (all Kalshi trades) — filter locally to our universe: any
                // discovered market, or any ticker we already hold a book/
                // orders for (at-open rounds can precede discovery).
                let ours = self.active_markets.read().contains_key(ticker)
                    || self.engine.orderbooks.read().contains_key(ticker);
                if !ours {
                    sess.counters.foreign_trades += 1;
                    return Ok(());
                }
                // Kalshi's fp migration replaced integer `yes_price` with
                // `yes_price_dollars` strings ("0.0300", sub-cent grid) and
                // `count` with `count_fp` — parse both generations. This gap
                // left the trade channel silently DEAF (no maker fill could
                // ever trigger) while the WS was healthy.
                let yes_price = msg
                    .get("yes_price")
                    .and_then(|p| p.as_i64())
                    .or_else(|| {
                        msg.get("yes_price_dollars")
                            .and_then(|p| p.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .map(|d| (d * 100.0).round() as i64)
                    });
                // Print volume in CENTI-LOTS (fractional counts exact).
                let count = msg
                    .get("count")
                    .and_then(|c| c.as_i64())
                    .map(|n| n * 100)
                    .or_else(|| {
                        msg.get("count_fp")
                            .and_then(|c| c.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .map(|f| (f * 100.0).round() as i64)
                    })
                    .unwrap_or(100);
                // `ts_ms` (int64) is the current contract; `ts` is now a
                // deprecated RFC3339 STRING (audit D8) — the old integer read
                // always failed and silently stamped local time.
                let ts_ms = msg
                    .get("ts_ms")
                    .and_then(|t| t.as_i64())
                    .or_else(|| msg.get("ts").and_then(|t| t.as_i64()).map(|s| s * 1000))
                    .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
                if let Some(yp) = yes_price {
                    // WS trade messages carry trade_id; synthesize a stable id
                    // if the field is ever absent so dedup still holds.
                    let trade_id = msg
                        .get("trade_id")
                        .and_then(|t| t.as_str())
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| format!("ws-{}-{}-{}-{}", ticker, ts_ms, yp, count));
                    self.ingest_trade_print(ticker, &trade_id, yp, count, ts_ms);
                }
            }
            "error" => {
                let code = v
                    .get("msg")
                    .and_then(|m| m.get("code"))
                    .and_then(|c| c.as_i64())
                    .unwrap_or(-1);
                sess.counters.errors += 1;
                warn!("⚠️ [SHADOW WS] Server error (code {}): {}", code, v);
                // Un-mark whatever command this error answers so the next
                // tick retries instead of believing a phantom success.
                if let Some(id) = v.get("id").and_then(|i| i.as_i64()) {
                    sess.pending.remove(&id);
                }
                match code {
                    // Terminal channel errors: the subscription is dead
                    // server-side; a clean reconnect resubscribes everything
                    // with fresh snapshots. 6 = duplicate-subscribe means our
                    // session state has desynced from the server's — same cure.
                    6 | 7 | 10 | 17 | 25 => {
                        bail!("terminal ws error code {} — reconnecting for fresh subscriptions", code);
                    }
                    _ => {}
                }
            }
            other => {
                sess.counters.unknown_msg_types += 1;
                if sess.counters.unknown_msg_types <= 5 {
                    info!("ℹ️ [SHADOW WS] unhandled message type {:?}", other);
                }
            }
        }
        Ok(())
    }

    /// READ-ONLY drift comparator: fetch official REST books for open markets
    /// and log any top-of-book divergence beyond 1c. Never writes — the WS
    /// session owns the book; this is the alarm bell (kalshi_ws_audit item 10).
    async fn compare_books_vs_rest(&self) {
        let tickers: Vec<String> = {
            self.active_markets.read().keys().cloned().collect()
        };
        let mut checked = 0usize;
        let mut drifted = 0usize;
        let now_sec = chrono::Utc::now().timestamp();
        for ticker in tickers.iter().take(20) {
            // Skip round edges: a settling market (official 0/100 degenerate
            // book) vs our purged mirror, or a brand-new round pre-snapshot,
            // produces sentinel 100c "drift" that is pure comparison artifact
            // (84 of 86 warnings in the audit hour). Compare mid-round only.
            {
                let books = self.engine.orderbooks.read();
                if let Some(b) = books.get(ticker) {
                    if b.expiration_time_sec > 0
                        && (b.expiration_time_sec - now_sec < 45 || now_sec - b.expiration_time_sec > 0)
                    {
                        continue;
                    }
                }
            }
            let ob_url = format!("{}/markets/{}/orderbook", KALSHI_REST_URL, ticker);
            let resp = match self.client.get(&ob_url).send().await {
                Ok(r) if r.status().is_success() => r,
                _ => continue,
            };
            let Ok(data) = resp.json::<OrderbookResponse>().await else { continue };
            let (mut r_yes_top, mut r_no_top) = (None, None);
            if let Some(fp) = data.orderbook_fp {
                let top = |arr: Option<Vec<Vec<String>>>| -> Option<i64> {
                    arr?.iter()
                        .filter_map(|l| l.first()?.parse::<f64>().ok().map(|p| (p * 100.0).round() as i64))
                        .max()
                };
                r_yes_top = top(fp.yes_dollars);
                r_no_top = top(fp.no_dollars);
            } else if let Some(ob) = data.orderbook {
                r_yes_top = ob.yes.and_then(|a| a.iter().filter_map(|l| l.first().copied()).max());
                r_no_top = ob.no.and_then(|a| a.iter().filter_map(|l| l.first().copied()).max());
            }
            let (m_yes_top, m_no_top, m_yes_top_qty, m_no_top_qty) = {
                let books = self.engine.orderbooks.read();
                match books.get(ticker) {
                    Some(b) => (
                        b.yes_bids.keys().next_back().copied(),
                        b.no_bids.keys().next_back().copied(),
                        b.yes_bids.values().next_back().copied().unwrap_or(0),
                        b.no_bids.values().next_back().copied().unwrap_or(0),
                    ),
                    None => (None, None, 0, 0),
                }
            };
            checked += 1;
            let diff = |a: Option<i64>, b: Option<i64>| match (a, b) {
                (Some(x), Some(y)) => (x - y).abs(),
                (None, None) => 0,
                _ => 100,
            };
            if r_yes_top.is_none() || r_no_top.is_none() {
                continue; // one-sided/settled official book — not comparable
            }
            let mut d = diff(r_yes_top, m_yes_top).max(diff(r_no_top, m_no_top));
            // Fast books (hundreds of deltas/sec) legitimately move between
            // the REST fetch and the mirror read; re-read once after a beat
            // and score the SMALLER divergence — persistent drift survives,
            // timing skew doesn't.
            if d > 2 {
                tokio::time::sleep(Duration::from_millis(750)).await;
                let (m2_yes, m2_no) = {
                    let books = self.engine.orderbooks.read();
                    match books.get(ticker) {
                        Some(b) => (
                            b.yes_bids.keys().next_back().copied(),
                            b.no_bids.keys().next_back().copied(),
                        ),
                        None => (None, None),
                    }
                };
                d = d.min(diff(r_yes_top, m2_yes).max(diff(r_no_top, m2_no)));
            }
            if d > 2 {
                drifted += 1;
                // Stale-top QUANTITY is the fractional-residue fingerprint
                // (audit D5): a phantom top stranded by count_fp rounding
                // shows 1-2 residual lots here.
                warn!(
                    "🧭 [BOOK DRIFT] {}: REST top {:?}/{:?} vs mirror {:?}(q{:.2})/{:?}(q{:.2}) (diff {}c) — queueing in-band re-snapshot",
                    ticker, r_yes_top, r_no_top, m_yes_top, m_yes_top_qty as f64 / 100.0, m_no_top, m_no_top_qty as f64 / 100.0, d
                );
                self.resnapshot_queue.lock().insert(ticker.clone());
            }
        }
        // Stuck-crossed books (a stale level whose removal delta was lost
        // keeps the crossed flag latched and blocks takers forever) also get
        // queued for an in-band re-snapshot.
        {
            let books = self.engine.orderbooks.read();
            for (t, b) in books.iter() {
                if b.crossed && tickers.contains(t) {
                    self.resnapshot_queue.lock().insert(t.clone());
                }
            }
        }
        if drifted > 0 {
            warn!("🧭 [BOOK DRIFT] {}/{} open books diverged >2c from official REST", drifted, checked);
        }
    }

    /// Drop all book price levels (used on WS sequence gaps: books are stale
    /// until the post-reconnect snapshots arrive; empty books refuse fills).
    fn drop_all_book_levels(&self) {
        let mut books = self.engine.orderbooks.write();
        for book in books.values_mut() {
            book.yes_bids.clear();
            book.no_bids.clear();
            book.crossed = false;
        }
    }

    // -----------------------------------------------------------------------
    // REST fallback poller (original 500ms full-snapshot sync)
    // -----------------------------------------------------------------------

    async fn sync_active_markets(&self) -> Result<()> {
        let open_markets: Vec<(String, MarketMeta)> = {
            self.active_markets
                .read()
                .iter()
                .map(|(t, m)| (t.clone(), *m))
                .collect()
        };
        if open_markets.is_empty() {
            return Ok(());
        }

        // Fetch L2 orderbooks and recent trade prints concurrently for all open markets
        let mut ob_fetch_futures = Vec::new();
        for (ticker, meta) in open_markets {
            let client = self.client.clone();
            ob_fetch_futures.push(async move {
                let ob_url = format!("{}/markets/{}/orderbook", KALSHI_REST_URL, ticker);
                let trades_url = format!("{}/markets/{}/trades?limit=10", KALSHI_REST_URL, ticker);

                let (ob_resp, trades_resp) = tokio::join!(
                    client.get(&ob_url).send(),
                    client.get(&trades_url).send(),
                );

                let ob_data = match ob_resp {
                    Ok(r) if r.status().is_success() => r.json::<OrderbookResponse>().await.ok(),
                    _ => None,
                };

                let trades: Vec<TradeJson> = match trades_resp {
                    Ok(r) if r.status().is_success() => r
                        .json::<TradesResp>()
                        .await
                        .ok()
                        .and_then(|t| t.trades)
                        .unwrap_or_default(),
                    _ => Vec::new(),
                };

                (ticker, meta, ob_data, trades)
            });
        }

        let ob_results = futures_util::future::join_all(ob_fetch_futures).await;
        let now_ms = chrono::Utc::now().timestamp_millis();

        for (ticker, meta, ob_opt, trades) in ob_results {
            if let Some(ob_data) = ob_opt {
                let mut yes_levels = Vec::new();
                let mut no_levels = Vec::new();

                if let Some(ob_fp) = ob_data.orderbook_fp {
                    if let Some(yes_arr) = ob_fp.yes_dollars {
                        for level in yes_arr {
                            if level.len() >= 2 {
                                if let (Ok(p_f), Ok(q_f)) = (level[0].parse::<f64>(), level[1].parse::<f64>()) {
                                    let price_cents = (p_f * 100.0).round() as i64;
                                    let qty = (q_f * 100.0).round() as i64; // centi-lots
                                    if (1..=99).contains(&price_cents) && qty > 0 {
                                        yes_levels.push((price_cents, qty));
                                    }
                                }
                            }
                        }
                    }
                    if let Some(no_arr) = ob_fp.no_dollars {
                        for level in no_arr {
                            if level.len() >= 2 {
                                if let (Ok(p_f), Ok(q_f)) = (level[0].parse::<f64>(), level[1].parse::<f64>()) {
                                    let price_cents = (p_f * 100.0).round() as i64;
                                    let qty = (q_f * 100.0).round() as i64; // centi-lots
                                    if (1..=99).contains(&price_cents) && qty > 0 {
                                        no_levels.push((price_cents, qty));
                                    }
                                }
                            }
                        }
                    }
                } else if let Some(ob) = ob_data.orderbook {
                    if let Some(yes_arr) = ob.yes {
                        for level in yes_arr {
                            if level.len() >= 2 {
                                yes_levels.push((level[0], level[1] * 100)); // centi-lots
                            }
                        }
                    }
                    if let Some(no_arr) = ob.no {
                        for level in no_arr {
                            if level.len() >= 2 {
                                no_levels.push((level[0], level[1] * 100)); // centi-lots
                            }
                        }
                    }
                }

                {
                    let mut books = self.engine.orderbooks.write();
                    let entry = books.entry(ticker.clone()).or_insert_with(|| {
                        ContractOrderbook::new(ticker.clone(), meta.floor_strike, meta.expiration_time_sec)
                    });

                    entry.floor_strike = meta.floor_strike;
                    entry.expiration_time_sec = meta.expiration_time_sec;
                    entry.set_snapshot(yes_levels, no_levels);
                }

                // Feed deduplicated trade prints (with Kalshi trade_id) into
                // the queue-position maker-fill path. Stale history is skipped
                // by age; everything else is deduped by trade id.
                for t in trades {
                    let Some(trade_id) = t.trade_id.as_deref() else { continue };
                    let price = t.yes_price.or_else(|| {
                        t.yes_price_dollars
                            .as_deref()
                            .and_then(|s| s.parse::<f64>().ok().map(|f| (f * 100.0).round() as i64))
                    });
                    let Some(price) = price else { continue };
                    let created_ms = t
                        .created_time
                        .as_deref()
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.timestamp_millis())
                        .unwrap_or(now_ms);
                    if now_ms - created_ms > MAX_REST_PRINT_AGE_MS {
                        continue;
                    }
                    // Volume in centi-lots (fractional counts exact).
                    let count_centi = t
                        .count
                        .map(|n| n * 100)
                        .or_else(|| {
                            t.count_fp
                                .as_deref()
                                .and_then(|s| s.parse::<f64>().ok())
                                .map(|f| (f * 100.0).round() as i64)
                        })
                        .unwrap_or(100);
                    self.ingest_trade_print(&ticker, trade_id, price, count_centi, created_ms);
                }
            }
        }

        Ok(())
    }
}
