// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
use anyhow::Result;
use base64::Engine;
use chrono::Utc;
use reqwest::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use reqwest::Client;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use rsa::signature::{RandomizedSigner, SignatureEncoding};
use rsa::RsaPrivateKey;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

pub const DEFAULT_KALSHI_API_URL: &str = "https://api.elections.kalshi.com";
pub const DEFAULT_KALSHI_KEY_ID: &str = "YOUR-KALSHI-KEY-ID";
pub const DEFAULT_KALSHI_KEY_PATH: &str = "config/keys/kalshi_key.pem";

#[derive(Clone)]
pub struct LiveKalshiRestClient {
    client: Client,
    base_url: String,
    key_id: String,
    key_path: String,
    /// Cached parsed signing key keyed by path to avoid per-request disk reads and Montgomery reconstruction.
    pub key_cache: std::sync::Arc<std::sync::Mutex<Option<(String, SigningKey<Sha256>)>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeBalance {
    pub cash_dollars: f64,
    pub portfolio_value_dollars: f64,
    pub total_equity_dollars: f64,
    pub shard_0_dollars: f64,
    pub shard_2_dollars: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangePosition {
    pub ticker: String,
    pub count: i64,
    pub side: String,
    pub market_exposure_dollars: f64,
    pub realized_pnl_dollars: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSettlement {
    pub ticker: String,
    pub market_result: String,
    pub revenue_cents: i64,
    pub settled_time: String,
    pub settled_ts_ms: i64,
    pub contracts: u32,
    pub total_cost_dollars: f64,
    pub net_pnl_dollars: f64,
}


/// PHASE-2 credential resolution: explicit arg > env var > config file (active account) > compiled fallback.
fn read_config_account(field: &str) -> Option<String> {
    let candidate_paths = [
        "config/kalshi_accounts.json",
        "../config/kalshi_accounts.json",
        "../../config/kalshi_accounts.json",
    ];

    for path in candidate_paths {
        if let Ok(txt) = fs::read_to_string(path) {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                if let Some(arr) = v.as_array() {
                    // 1. Prioritize explicitly active account
                    if let Some(active) = arr.iter().find(|a| a.get("is_active").and_then(|b| b.as_bool()).unwrap_or(false)) {
                        if let Some(s) = active.get(field).and_then(|v| v.as_str()) {
                            return Some(s.to_string());
                        }
                    }
                    // 2. Fallback to first element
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

pub fn resolve_key_id_from_config() -> String {
    std::env::var("KALSHI_KEY_ID").ok().filter(|s| !s.is_empty())
        .or_else(|| read_config_account("key_id"))
        .unwrap_or_else(|| {
            tracing::error!("[SECRETS ⚠] No KALSHI_KEY_ID env/config found — falling back to COMPILED-IN default.");
            DEFAULT_KALSHI_KEY_ID.to_string()
        })
}

pub fn resolve_key_path_from_config() -> String {
    std::env::var("KALSHI_KEY_PATH").ok().filter(|s| !s.is_empty())
        .or_else(|| read_config_account("private_key_pem_or_path"))
        .unwrap_or_else(|| {
            tracing::error!("[SECRETS ⚠] No KALSHI_KEY_PATH env/config found — falling back to COMPILED-IN default.");
            DEFAULT_KALSHI_KEY_PATH.to_string()
        })
}

impl LiveKalshiRestClient {
    pub fn new(base_url: Option<String>, key_id: Option<String>, key_path: Option<String>) -> Self {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(4))
            .tcp_nodelay(true)
            .tcp_keepalive(Some(std::time::Duration::from_secs(10)))
            .pool_idle_timeout(Some(std::time::Duration::from_secs(90)))
            .pool_max_idle_per_host(32)
            .build()
            .unwrap_or_default();

        Self {
            client,
            base_url: base_url.unwrap_or_else(|| DEFAULT_KALSHI_API_URL.to_string()),
            key_id: key_id.unwrap_or_default(),
            key_path: key_path.unwrap_or_default(),
            key_cache: std::sync::Arc::new(std::sync::Mutex::new(None)),
        }
    }

    fn get_credentials(&self) -> (String, String) {
        let key_id = if !self.key_id.is_empty() {
            self.key_id.clone()
        } else {
            resolve_key_id_from_config()
        };

        let key_path = if !self.key_path.is_empty() {
            self.key_path.clone()
        } else {
            resolve_key_path_from_config()
        };

        (key_id, key_path)
    }

    fn load_signing_key(&self, key_path: &str) -> Result<SigningKey<Sha256>> {
        let mut guard = self.key_cache.lock().unwrap();
        if let Some((cached_path, key)) = guard.as_ref() {
            if cached_path == key_path {
                return Ok(key.clone());
            }
        }
        let pem_str = fs::read_to_string(key_path)
            .or_else(|_| fs::read_to_string(format!("../{}", key_path)))
            .or_else(|_| fs::read_to_string(format!("../../{}", key_path)))?;
        let private_key = RsaPrivateKey::from_pkcs8_pem(&pem_str)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&pem_str))?;
        let signing_key = SigningKey::<Sha256>::new(private_key);
        *guard = Some((key_path.to_string(), signing_key.clone()));
        Ok(signing_key)
    }

    pub fn generate_auth_headers(&self, method: &str, path: &str) -> Result<HeaderMap> {
        let (key_id, key_path) = self.get_credentials();
        let signing_key = self.load_signing_key(&key_path)?;

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .to_string();

        // Kalshi V2 Auth Signature Specification: Strip query parameters from path for signature
        let sig_path = path.split('?').next().unwrap_or(path);
        let msg = format!("{}{}{}", now_ms, method, sig_path);
        let mut rng = rand::thread_rng();
        let sig = signing_key.sign_with_rng(&mut rng, msg.as_bytes());
        let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig.to_bytes());

        let mut headers = HeaderMap::new();
        headers.insert("KALSHI-ACCESS-KEY", HeaderValue::from_str(&key_id)?);
        headers.insert("KALSHI-ACCESS-SIGNATURE", HeaderValue::from_str(&sig_b64)?);
        headers.insert("KALSHI-ACCESS-TIMESTAMP", HeaderValue::from_str(&now_ms)?);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        Ok(headers)
    }

    pub async fn get_balance(&self) -> Result<ExchangeBalance> {
        let path = "/trade-api/v2/portfolio/balance";
        let headers = self.generate_auth_headers("GET", path)?;
        let url = format!("{}{}", self.base_url, path);

        let resp = self.client.get(&url).headers(headers).send().await?;
        let status = resp.status();
        if status.is_success() {
            let json: serde_json::Value = resp.json().await?;
            let cash_cents = json.get("balance").and_then(|v| v.as_i64()).unwrap_or(0);
            let port_cents = json.get("portfolio_value").and_then(|v| v.as_i64()).unwrap_or(0);

            let cash = (cash_cents as f64) / 100.0;
            let port = (port_cents as f64) / 100.0;
            let total = cash + port;

            let mut shard_0 = cash;
            let mut shard_2 = 0.0;
            if let Some(breakdown) = json.get("balance_breakdown").and_then(|v| v.as_array()) {
                for item in breakdown {
                    let idx = item.get("exchange_index").and_then(|v| v.as_i64()).unwrap_or(0);
                    let b = item.get("balance").and_then(|v| if let Some(s) = v.as_str() { s.parse::<f64>().ok() } else { v.as_f64() }).unwrap_or(0.0);
                    if idx == 0 {
                        shard_0 = b;
                    } else if idx == 2 {
                        shard_2 = b;
                    }
                }
            }

            return Ok(ExchangeBalance {
                cash_dollars: cash,
                portfolio_value_dollars: port,
                total_equity_dollars: total,
                shard_0_dollars: shard_0,
                shard_2_dollars: shard_2,
            });
        }
        anyhow::bail!("Failed to get balance: status {}", status)
    }

    /// C9 FIX: official Kalshi market resolution truth. Fetches the exchange's own
    /// `result` field ("yes"/"no") for a batch of tickers so settlement never has to
    /// rely solely on local spot-vs-strike inference.
    pub async fn get_markets_official(
        &self,
        tickers: &[String],
    ) -> Result<std::collections::HashMap<String, String>> {
        let mut out = std::collections::HashMap::new();
        for chunk in tickers.chunks(100) {
            let path = format!(
                "/trade-api/v2/markets?tickers={}&limit=200",
                chunk.join(",")
            );
            let headers = self.generate_auth_headers("GET", &path)?;
            let url = format!("{}{}", self.base_url, path);
            let resp = self.client.get(&url).headers(headers).send().await?;
            let status = resp.status();
            if !status.is_success() {
                anyhow::bail!("get_markets_official: {}", status);
            }
            let json: serde_json::Value = resp.json().await?;
            if let Some(arr) = json.get("markets").and_then(|v| v.as_array()) {
                for m in arr {
                    if let (Some(t), Some(r)) = (
                        m.get("ticker").and_then(|v| v.as_str()),
                        m.get("result").and_then(|v| v.as_str()),
                    ) {
                        if !r.is_empty() {
                            out.insert(t.to_string(), r.to_string());
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    pub async fn get_positions(&self) -> Result<Vec<ExchangePosition>> {
        let path = "/trade-api/v2/portfolio/positions";
        let headers = self.generate_auth_headers("GET", path)?;
        let url = format!("{}{}", self.base_url, path);

        let resp = self.client.get(&url).headers(headers).send().await?;
        let status = resp.status();
        if status.is_success() {
            let json: serde_json::Value = resp.json().await?;
            let mut positions = Vec::new();

            if let Some(arr) = json.get("market_positions").and_then(|v| v.as_array()) {
                for p in arr {
                    let ticker = p.get("ticker").and_then(|v| v.as_str()).unwrap_or_default().to_string();
                    let contracts = p.get("position_fp").and_then(|v| v.as_str()).unwrap_or("0").parse::<f64>().unwrap_or(0.0) as i64;
                    let exposure = p.get("market_exposure_dollars").and_then(|v| v.as_str()).unwrap_or("0").parse::<f64>().unwrap_or(0.0);
                    let pnl = p.get("realized_pnl_dollars").and_then(|v| v.as_str()).unwrap_or("0").parse::<f64>().unwrap_or(0.0);

                    if contracts.abs() > 0 {
                        positions.push(ExchangePosition {
                            ticker,
                            count: contracts.abs(),
                            side: if contracts > 0 { "yes".to_string() } else { "no".to_string() },
                            market_exposure_dollars: exposure,
                            realized_pnl_dollars: pnl,
                        });
                    }
                }
            }
            return Ok(positions);
        }
        anyhow::bail!("Failed to get positions: status {}", status)
    }

    pub async fn get_settlements(&self, limit: usize) -> Result<Vec<ExchangeSettlement>> {
        let path = format!("/trade-api/v2/portfolio/settlements?limit={}", limit);
        let headers = self.generate_auth_headers("GET", &path)?;
        let url = format!("{}{}", self.base_url, path);

        let resp = self.client.get(&url).headers(headers).send().await?;
        let status = resp.status();
        if status.is_success() {
            let json: serde_json::Value = resp.json().await?;
            let mut settlements = Vec::new();

            if let Some(arr) = json.get("settlements").and_then(|v| v.as_array()) {
                for s in arr {
                    let ticker = s.get("ticker").and_then(|v| v.as_str()).unwrap_or_default().to_string();
                    let market_result = s.get("market_result").and_then(|v| v.as_str()).unwrap_or_default().to_string();
                    let revenue_cents = s.get("revenue").and_then(|v| v.as_i64()).unwrap_or(0);
                    let settled_time = s.get("settled_time").and_then(|v| v.as_str()).unwrap_or_default().to_string();

                    let yes_cnt = s.get("yes_count").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                    let no_cnt = s.get("no_count").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                    let total_cnt = (yes_cnt + no_cnt).max(1);
                    let settled_ts_ms = chrono::DateTime::parse_from_rfc3339(&settled_time)
                        .map(|dt| dt.timestamp_millis())
                        .unwrap_or_else(|_| chrono::Utc::now().timestamp_millis());

                    let yes_cost = s.get("yes_total_cost_dollars").and_then(|v| v.as_str()).unwrap_or("0").parse::<f64>().unwrap_or(0.0);
                    let no_cost = s.get("no_total_cost_dollars").and_then(|v| v.as_str()).unwrap_or("0").parse::<f64>().unwrap_or(0.0);
                    let total_cost = yes_cost + no_cost;
                    let revenue_dollars = (revenue_cents as f64) / 100.0;
                    let net_pnl = revenue_dollars - total_cost;

                    settlements.push(ExchangeSettlement {
                        ticker,
                        market_result,
                        revenue_cents,
                        settled_time,
                        settled_ts_ms,
                        contracts: total_cnt,
                        total_cost_dollars: total_cost,
                        net_pnl_dollars: net_pnl,
                    });
                }
            }
            return Ok(settlements);
        }
        anyhow::bail!("Failed to get settlements: status {}", status)
    }

    /// AUDIT V2-MIGRATION: map engine order semantics onto the Kalshi event-order
    /// YES book. The V2 endpoint has no no-side and no action field; direction is
    /// carried entirely by (book_side, price):
    ///   BUY  YES @ p -> bid  @ p      |  SELL YES @ p -> ask @ p
    ///   BUY  NO  @ q -> ask  @ 100-q  |  SELL NO  @ q -> bid @ 100-q
    /// Returns (book_side, yes_leg_price_cents).
    pub fn map_to_yes_book(side: &str, price_cents: u32, buying: bool) -> Result<(&'static str, u32)> {
        let p = price_cents.clamp(1, 99);
        match side.to_lowercase().as_str() {
            s if s.starts_with("no") => {
                if buying { Ok(("ask", 100 - p)) } else { Ok(("bid", 100 - p)) }
            }
            s if s.starts_with("ye") || s.is_empty() => {
                if buying { Ok(("bid", p)) } else { Ok(("ask", p)) }
            }
            other => anyhow::bail!("unknown order side: {}", other),
        }
    }

    /// Balance-routing index from env (0 = main, 2 = crypto legacy default).
    /// WARNING (hard-won):
    /// commodity leg placed on index 0 — every cancel 404'd on the wrong index
    /// and was swallowed as success, leaking resting orders (−$84 exit walls).
    /// Every read/cancel MUST route through this, same as order placement.
    pub fn env_exchange_index() -> i64 {
        std::env::var("KALSHI_EXCHANGE_INDEX")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(2)
    }

    fn next_idem_suffix() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let now_ts = Utc::now().timestamp_millis();
        format!("{}_{}", now_ts, n)
    }

    /// AUDIT V2-MIGRATION: build a CreateOrderV2Request payload for
    /// POST /portfolio/events/orders. Required fields per Kalshi OpenAPI:
    /// ticker, side(bid|ask), count(fp), price(fp dollars), time_in_force,
    /// self_trade_prevention_type, client_order_id. No "action"/"type" fields exist.
    pub fn build_event_order_payload(
        ticker: &str,
        side: &str, // "yes" or "no" — engine semantics
        price_cents: u32,
        count: u32,
        idempotency_tag: &str,
        buying: bool, // true = entry (acquire), false = exit (dispose of held position)
    ) -> Result<serde_json::Value> {
        let (book_side, yes_leg_cents) = Self::map_to_yes_book(side, price_cents, buying)?;
        let price_fp = format!("{}.{:02}00", yes_leg_cents / 100, yes_leg_cents % 100);
        Ok(serde_json::json!({
            "ticker": ticker,
            "side": book_side,
            "count": format!("{}", count),
            "price": price_fp,
            "client_order_id": format!("live15m_{}_{}", idempotency_tag, Self::next_idem_suffix()),
            "time_in_force": "good_till_canceled",
            "self_trade_prevention_type": "taker_at_cross",
            "post_only": false,
            "cancel_order_on_pause": false,
            "subaccount": 0,
            // Balance routing: 2 = crypto index (historical default for the MM
            // engine); commodities settle from the MAIN balance — daemons set
            // KALSHI_EXCHANGE_INDEX in their unit env to route correctly.
            "exchange_index": Self::env_exchange_index()
        }))
    }

    pub async fn place_order(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no"
        price_cents: u32,
        count: u32,
    ) -> Result<serde_json::Value> {
        self.place_order_programmed(ticker, side, price_cents, count, "entry").await
    }

    /// Program-attributed dispatch: the program tag lands in client_order_id so
    /// resting orders / fills can be grouped by Program on the dashboard.
    pub async fn place_order_programmed(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no"
        price_cents: u32,
        count: u32,
        program_tag: &str,
    ) -> Result<serde_json::Value> {
        let path = "/trade-api/v2/portfolio/events/orders";
        let headers = self.generate_auth_headers("POST", path)?;
        let url = format!("{}{}", self.base_url, path);

        let is_no = side.to_lowercase().contains("no");
        let effective_price_cents = price_cents.clamp(1, 99);
        let payload = Self::build_event_order_payload(ticker, side, effective_price_cents, count, program_tag, true)?;
        let book_side = payload.get("side").and_then(|s| s.as_str()).unwrap_or("?").to_string();
        let price_dollars_str = payload.get("price").and_then(|p| p.as_str()).unwrap_or("?").to_string();
        let count_str = format!("{}", count);

        let resp = self.client.post(&url).headers(headers).json(&payload).send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;

        if status.is_success() {
            info!("[LIVE KALSHI EVENT ORDER PLACED 🎯] {} {} {}x @ ${} (engine side: {}) | Order: {:?}", ticker, book_side, count_str, price_dollars_str, side, body.get("order_id"));
            Ok(body)
        } else {
            warn!("[LIVE KALSHI REST V2 REJECTED] {} status: {} | response: {}", ticker, status, body);
            anyhow::bail!("Kalshi V2 API order rejection: {}", body)
        }
    }

    /// Exit / Take-Profit order dispatch: closes a held position (sells held YES as ask, sells held NO as bid)
    pub async fn place_exit_order_programmed(
        &self,
        ticker: &str,
        side: &str, // "yes" or "no" — the held position
        price_cents: u32,
        count: u32,
        program_tag: &str,
    ) -> Result<serde_json::Value> {
        let path = "/trade-api/v2/portfolio/events/orders";
        let headers = self.generate_auth_headers("POST", path)?;
        let url = format!("{}{}", self.base_url, path);

        let effective_price_cents = price_cents.clamp(1, 99);
        let payload = Self::build_event_order_payload(ticker, side, effective_price_cents, count, program_tag, false)?;
        let book_side = payload.get("side").and_then(|s| s.as_str()).unwrap_or("?").to_string();
        let price_dollars_str = payload.get("price").and_then(|p| p.as_str()).unwrap_or("?").to_string();
        let count_str = format!("{}", count);

        let resp = self.client.post(&url).headers(headers).json(&payload).send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;

        if status.is_success() {
            info!("[LIVE KALSHI EVENT TAKE-PROFIT EXIT 🏆] {} {} {}x @ ${} (engine side: {}) | Order: {:?}", ticker, book_side, count_str, price_dollars_str, side, body.get("order_id"));
            Ok(body)
        } else {
            warn!("[LIVE KALSHI EXIT REJECTED] {} status: {} | response: {}", ticker, status, body);
            anyhow::bail!("Kalshi V2 API exit order rejection: {}", body)
        }
    }

    /// AUDIT C2 FIX: fetch current status of a single order. Returns raw JSON so the
    /// tracker owns interpretation. NOTE: order READS stay on the legacy
    /// /portfolio/orders/{id} endpoint (only WRITES moved to /portfolio/events/orders).
    pub async fn get_order_status(&self, order_id: &str) -> Result<serde_json::Value> {
        let path = format!("/trade-api/v2/portfolio/orders/{}", order_id);
        let headers = self.generate_auth_headers("GET", &path)?;
        let url = format!("{}{}?exchange_index={}", self.base_url, path, Self::env_exchange_index());
        let resp = self.client.get(&url).headers(headers).send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;
        if status.is_success() { Ok(body) } else { anyhow::bail!("get_order_status {}: {}", order_id, status) }
    }

    /// AUDIT C2 FIX + V2-MIGRATION: best-effort cancel of a resting (unfilled/partially-filled)
    /// order. Writes moved to /portfolio/events/orders/{id}; reads stay legacy. A 404 here
    /// means the order is already terminal (filled/canceled/expired) — treated as success.
    pub async fn cancel_order(&self, order_id: &str) -> Result<()> {
        self.cancel_order_checked(order_id).await.map(|_| ())
    }

    /// Cancel with a truthful outcome: Ok(true) = the exchange cancelled a
    /// resting order; Ok(false) = 404, the order no longer exists (it FILLED
    /// or expired — callers replacing orders must treat this as a fill-race,
    /// NOT as a clean cancel); Err = the cancel did not happen (retry/stand
    /// down — the order may still be live).
    pub async fn cancel_order_checked(&self, order_id: &str) -> Result<bool> {
        let path = format!("/trade-api/v2/portfolio/events/orders/{}", order_id);
        let headers = self.generate_auth_headers("DELETE", &path)?;
        let url = format!("{}{}?exchange_index={}", self.base_url, path, Self::env_exchange_index());
        let resp = self.client.delete(&url).headers(headers).send().await?;
        let status = resp.status();
        if status.is_success() {
            Ok(true)
        } else if status.as_u16() == 404 {
            Ok(false)
        } else {
            anyhow::bail!("cancel_order {}: {} ", order_id, status)
        }
    }

    /// AUDIT C2 FIX: boot-time adoption of orders resting on the exchange from a
    /// previous crash so nothing trades untracked.
    pub async fn get_open_orders(&self) -> Result<Vec<serde_json::Value>> {
        self.get_orders_by_status("resting").await
    }

    /// Orders filtered by Kalshi status: resting | executed | canceled | all (with full cursor pagination)
    pub async fn get_orders_by_status(&self, status: &str) -> Result<Vec<serde_json::Value>> {
        let mut all_orders = Vec::new();
        let mut cursor: Option<String> = None;

        loop {
            let path = match &cursor {
                Some(c) if !c.is_empty() => format!("/trade-api/v2/portfolio/orders?status={}&limit=200&cursor={}&exchange_index={}", status, c, Self::env_exchange_index()),
                _ => format!("/trade-api/v2/portfolio/orders?status={}&limit=200&exchange_index={}", status, Self::env_exchange_index()),
            };
            let headers = self.generate_auth_headers("GET", &path)?;
            let url = format!("{}{}", self.base_url, path);
            let resp = self.client.get(&url).headers(headers).send().await?;
            let status_code = resp.status();
            let body: serde_json::Value = resp.json().await?;
            if !status_code.is_success() { anyhow::bail!("get_orders_by_status({}): {}", status, status_code); }
            
            if let Some(orders) = body.get("orders").and_then(|o| o.as_array()) {
                if orders.is_empty() {
                    break;
                }
                all_orders.extend(orders.iter().cloned());
            } else {
                break;
            }

            cursor = body.get("cursor").and_then(|c| c.as_str()).map(|s| s.to_string());
            if cursor.as_ref().map(|c| c.is_empty()).unwrap_or(true) {
                break;
            }
        }

        Ok(all_orders)
    }

    /// Rate-limit tier discovery (Kalshi 2026 token-bucket system).
    /// Returns raw JSON: usage_tier, write.refill_rate, write.bucket_capacity.
    pub async fn get_account_limits(&self) -> Result<serde_json::Value> {
        let path = "/trade-api/v2/account/limits";
        let headers = self.generate_auth_headers("GET", path)?;
        let url = format!("{}{}", self.base_url, path);
        let resp = self.client.get(&url).headers(headers).send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;
        if !status.is_success() { anyhow::bail!("get_account_limits: {}", status); }
        Ok(body)
    }

    pub async fn cancel_all_open_orders(&self) -> Result<usize> {
        let open_orders = self.get_open_orders().await?;
        let mut count = 0;
        for o in open_orders {
            if let Some(id) = o.get("order_id").and_then(|v| v.as_str()) {
                let _ = self.cancel_order(id).await;
                count += 1;
            }
        }
        Ok(count)
    }

    pub async fn close_position(
        &self,
        ticker: &str,
        held_side: &str, // "yes" or "no"
        exit_price_cents: u32,
        count: u32,
    ) -> Result<serde_json::Value> {
        let path = "/trade-api/v2/portfolio/events/orders";
        let headers = self.generate_auth_headers("POST", path)?;
        let url = format!("{}{}", self.base_url, path);

        let held_is_no = held_side.to_lowercase().contains("no");
        let effective_price_cents = exit_price_cents.clamp(1, 99);
        // Selling held NO at q == bidding YES at 100-q; selling held YES == asking YES.
        let payload = Self::build_event_order_payload(ticker, held_side, effective_price_cents, count, if held_is_no { "exit_no" } else { "exit_yes" }, false)?;
        let book_side = payload.get("side").and_then(|s| s.as_str()).unwrap_or("?").to_string();
        let price_dollars_str = payload.get("price").and_then(|p| p.as_str()).unwrap_or("?").to_string();
        let count_str = format!("{}", count);

        let resp = self.client.post(&url).headers(headers).json(&payload).send().await?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await?;

        if status.is_success() {
            info!("[LIVE KALSHI POSITION CLOSED 🛑] {} {} {}x @ ${} (held: {}) | Order: {:?}", ticker, book_side, count_str, price_dollars_str, held_side, body.get("order_id"));
            Ok(body)
        } else {
            warn!("[LIVE KALSHI CLOSE REJECTED] {} status: {} | response: {}", ticker, status, body);
            anyhow::bail!("Kalshi V2 API close rejection: {}", body)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- map_to_yes_book: engine semantics -> YES-book legs ----

    #[test]
    fn buy_yes_maps_to_bid_at_same_price() {
        let (side, p) = LiveKalshiRestClient::map_to_yes_book("yes", 62, true).unwrap();
        assert_eq!(side, "bid");
        assert_eq!(p, 62);
    }

    #[test]
    fn buy_no_maps_to_ask_at_complement() {
        // Buying NO @ 38c is economically selling YES @ 62c.
        let (side, p) = LiveKalshiRestClient::map_to_yes_book("no", 38, true).unwrap();
        assert_eq!(side, "ask");
        assert_eq!(p, 62);
    }

    #[test]
    fn sell_yes_held_position_maps_to_ask() {
        let (side, p) = LiveKalshiRestClient::map_to_yes_book("yes", 40, false).unwrap();
        assert_eq!(side, "ask");
        assert_eq!(p, 40);
    }

    #[test]
    fn sell_no_held_position_maps_to_bid_at_complement() {
        // Selling held NO @ 55c == buying YES @ 45c.
        let (side, p) = LiveKalshiRestClient::map_to_yes_book("no", 55, false).unwrap();
        assert_eq!(side, "bid");
        assert_eq!(p, 45);
    }

    #[test]
    fn complement_roundtrip_is_identity() {
        for q in 1..=99u32 {
            for buying in [true, false] {
                let (_, yes_leg) = LiveKalshiRestClient::map_to_yes_book("no", q, buying).unwrap();
                assert_eq!(100 - yes_leg, q, "NO roundtrip failed at {} buying={}", q, buying);
            }
        }
    }

    #[test]
    fn prices_clamp_into_valid_book_range() {
        let (_, lo) = LiveKalshiRestClient::map_to_yes_book("yes", 0, true).unwrap();
        let (_, hi) = LiveKalshiRestClient::map_to_yes_book("yes", 100, true).unwrap();
        assert_eq!(lo, 1);
        assert_eq!(hi, 99);
    }

    #[test]
    fn all_four_quadrants_at_boundary_prices() {
        // AGENTS.md invariant, checked at the extreme and midpoint book prices:
        //   BUY YES @ p -> bid@p | BUY NO @ q -> ask@(100-q)
        //   SELL YES @ p -> ask@p | SELL NO @ q -> bid@(100-q)
        for p in [1u32, 50, 99] {
            assert_eq!(LiveKalshiRestClient::map_to_yes_book("yes", p, true).unwrap(), ("bid", p));
            assert_eq!(LiveKalshiRestClient::map_to_yes_book("no", p, true).unwrap(), ("ask", 100 - p));
            assert_eq!(LiveKalshiRestClient::map_to_yes_book("yes", p, false).unwrap(), ("ask", p));
            assert_eq!(LiveKalshiRestClient::map_to_yes_book("no", p, false).unwrap(), ("bid", 100 - p));
        }
    }

    #[test]
    fn buy_no_and_sell_no_share_the_same_yes_leg() {
        // Entering and exiting a NO position must price against the identical
        // YES-book leg (only the book side flips), or exits would cross themselves.
        for q in [1u32, 50, 99] {
            let (buy_side, buy_leg) = LiveKalshiRestClient::map_to_yes_book("no", q, true).unwrap();
            let (sell_side, sell_leg) = LiveKalshiRestClient::map_to_yes_book("no", q, false).unwrap();
            assert_eq!(buy_leg, sell_leg, "NO entry/exit legs diverged at {}c", q);
            assert_eq!((buy_side, sell_side), ("ask", "bid"));
        }
    }

    #[test]
    fn boundary_prices_produce_exact_wire_strings() {
        // 4-decimal fixed-point dollar strings on the wire, per CreateOrderV2Request.
        assert_eq!(payload_for("yes", 1, true)["price"], "0.0100");
        assert_eq!(payload_for("yes", 99, true)["price"], "0.9900");
        assert_eq!(payload_for("no", 1, true)["price"], "0.9900"); // 100-1 YES leg
        assert_eq!(payload_for("no", 99, false)["price"], "0.0100"); // 100-99 YES leg
        assert_eq!(payload_for("yes", 50, true)["price"], "0.5000");
    }

    #[test]
    fn unknown_side_fails_closed() {
        assert!(LiveKalshiRestClient::map_to_yes_book("sideways", 50, true).is_err());
    }

    // ---- build_event_order_payload: CreateOrderV2Request wire contract ----

    fn payload_for(side: &str, price_cents: u32, buying: bool) -> serde_json::Value {
        LiveKalshiRestClient::build_event_order_payload("KXBTC15M-TEST-00", side, price_cents, 7, "t", buying).unwrap()
    }

    #[test]
    fn payload_has_no_legacy_fields() {
        let p = payload_for("yes", 62, true);
        assert!(p.get("action").is_none(), "V2 schema has no action field");
        assert!(p.get("type").is_none(), "V2 schema has no type field");
        assert!(p.get("yes_price").is_none(), "V2 uses single fp price");
        assert!(p.get("no_price").is_none(), "V2 uses single fp price");
    }

    #[test]
    fn payload_carries_required_v2_fields() {
        let p = payload_for("yes", 62, true);
        for key in ["ticker", "side", "count", "price", "client_order_id", "time_in_force", "self_trade_prevention_type"] {
            assert!(p.get(key).is_some_and(|v| !v.to_string().is_empty()), "missing required field {}", key);
        }
        assert_eq!(p["ticker"], "KXBTC15M-TEST-00");
        assert_eq!(p["time_in_force"], "good_till_canceled");
        assert_eq!(p["self_trade_prevention_type"], "taker_at_cross");
    }

    #[test]
    fn price_is_fixed_point_dollars_string() {
        assert_eq!(payload_for("yes", 62, true)["price"], "0.6200");
        assert_eq!(payload_for("no", 38, true)["price"], "0.6200"); // same YES leg
        assert_eq!(payload_for("yes", 5, true)["price"], "0.0500"); // 4-decimal fp
    }

    #[test]
    fn exit_payloads_invert_leg_not_economics() {
        // Selling held NO @ 55c must hit the YES book as a BID at 45c.
        let p = payload_for("no", 55, false);
        assert_eq!(p["side"], "bid");
        assert_eq!(p["price"], "0.4500");
        // Selling held YES @ 40c is a plain ask.
        let q = payload_for("yes", 40, false);
        assert_eq!(q["side"], "ask");
        assert_eq!(q["price"], "0.4000");
    }

    #[test]
    fn count_is_contract_count_string() {
        assert_eq!(payload_for("yes", 62, true)["count"], "7");
    }

    #[test]
    fn client_order_ids_are_unique_across_calls() {
        let a = payload_for("yes", 62, true)["client_order_id"].as_str().unwrap().to_string();
        let b = payload_for("yes", 62, true)["client_order_id"].as_str().unwrap().to_string();
        assert_ne!(a, b, "idempotency keys must never collide");
        assert!(a.starts_with("live15m_t_"));
    }
}
