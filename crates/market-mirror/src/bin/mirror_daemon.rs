//! Standalone Shadow Exchange Microservice Daemon (Port 8087)
//! 1:1 Tick-Level & Depth-Level Virtual Matching Engine

use anyhow::Result;
use market_mirror::{create_router, ShadowBookSync, ShadowMatchingEngine};
use std::time::Duration;
use tokio::time::sleep;
use tracing::info;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new("info"))
        .with(tracing_subscriber::fmt::layer())
        .init();

    // Must run before any TLS handshake: rustls panics at connect time if the
    // process-level CryptoProvider is ambiguous under feature unification.
    if rustls::crypto::ring::default_provider().install_default().is_err() {
        info!("rustls CryptoProvider already installed — continuing");
    }

    info!("⚡ Starting First-Class Shadow Exchange Engine (Port 8087)...");

    let engine = ShadowMatchingEngine::new();

    // Auto-enroll canonical strategies
    engine.enroll_strategy("strategy-a", 1000.00);
    engine.enroll_strategy("strategy-b", 1000.00);
    engine.enroll_strategy("EXAMPLE-LADDER", 1000.00);
    engine.enroll_strategy("strategy-c", 1000.00);

    // Spawn 1:1 Kalshi L2 depth synchronizer
    let syncer = ShadowBookSync::new(engine.clone());
    tokio::spawn(async move {
        syncer.run_sync_loop().await;
    });

    // Spawn automatic settlement auditor
    let engine_settle = engine.clone();
    tokio::spawn(async move {
        spawn_auto_settler(engine_settle).await;
    });

    // Spawn L2 book snapshot recorder: historical depth is unavailable from
    // Kalshi retroactively, so future honest replays need us to record it.
    let engine_rec = engine.clone();
    tokio::spawn(async move {
        spawn_book_recorder(engine_rec).await;
    });

    let app = create_router(engine);
    // Loopback only: the API is unauthenticated (settle/reset endpoints), so it
    // must never be reachable from outside the host.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8087").await?;
    info!("🚀 [SHADOW EXCHANGE] Listening on http://127.0.0.1:8087 (loopback only)");

    axum::serve(listener, app).await?;
    Ok(())
}

/// Every 15s, append a compact top-5-level snapshot of every open book to
/// data/book_snapshots/YYYYMMDD.jsonl (~200MB/day worst case). Feeds future
/// offline replays with the real depth Kalshi never serves retroactively.
async fn spawn_book_recorder(engine: ShadowMatchingEngine) {
    let _ = std::fs::create_dir_all("data/book_snapshots");
    loop {
        sleep(Duration::from_secs(15)).await;

        let now = chrono::Utc::now();
        let now_ms = now.timestamp_millis();
        let open: std::collections::HashSet<String> = {
            let o = engine.open_markets.read();
            if now_ms - o.refreshed_ms > 90_000 {
                continue; // discovery stale — nothing trustworthy to record
            }
            o.tickers.keys().cloned().collect()
        };

        let mut lines = String::new();
        {
            let books = engine.orderbooks.read();
            for (ticker, book) in books.iter() {
                if !open.contains(ticker) {
                    continue;
                }
                // Book quantities are stored in centi-lots; the recorded
                // dataset stays in whole lots for continuity.
                let top = |m: &std::collections::BTreeMap<i64, i64>| -> Vec<(i64, i64)> {
                    m.iter().rev().take(5).map(|(&p, &q)| (p, q / 100)).collect()
                };
                let line = serde_json::json!({
                    "ts": now_ms,
                    "t": ticker,
                    "yb": top(&book.yes_bids),
                    "nb": top(&book.no_bids),
                    "lt": [book.last_trade_price_cents, book.last_trade_qty.map(|q| q / 100), book.last_trade_time_ms],
                });
                lines.push_str(&line.to_string());
                lines.push('\n');
            }
        }
        if lines.is_empty() {
            continue;
        }

        let path = format!("data/book_snapshots/{}.jsonl", now.format("%Y%m%d"));
        let write = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| std::io::Write::write_all(&mut f, lines.as_bytes()));
        if let Err(e) = write {
            tracing::warn!("book recorder write failed ({}): {}", path, e);
        }
    }
}

/// Poll Kalshi for finalized market settlements and settle open shadow positions
async fn spawn_auto_settler(engine: ShadowMatchingEngine) {
    let client = reqwest::Client::new();
    loop {
        sleep(Duration::from_secs(10)).await;

        // Query active positions across portfolios
        let tickers: Vec<String> = {
            let ports = engine.portfolios.read();
            ports.values().flat_map(|p| p.positions.keys().cloned()).collect()
        };

        for ticker in tickers {
            let url = format!("https://api.elections.kalshi.com/trade-api/v2/markets/{}", ticker);
            if let Ok(resp) = client.get(&url).send().await {
                if let Ok(data) = resp.json::<serde_json::Value>().await {
                    if let Some(m) = data.get("market") {
                        let status = m.get("status").and_then(|s| s.as_str()).unwrap_or("");
                        let result_str = m.get("result").and_then(|r| r.as_str()).unwrap_or("").trim();

                        if (status == "finalized" || status == "settled") && !result_str.is_empty() {
                            if result_str.eq_ignore_ascii_case("yes") || result_str.eq_ignore_ascii_case("no") {
                                let outcome_yes = result_str.eq_ignore_ascii_case("yes");
                                info!("🎯 [AUTO SETTLER] Contract {} finalized on Kalshi -> Result: {}", ticker, result_str.to_uppercase());
                                engine.settle_market(&ticker, outcome_yes);
                            }
                        }
                    }
                }
            }
        }
    }
}
