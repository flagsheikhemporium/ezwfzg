// free signals: https://194-242-56-10.sslip.io/m/gh
//! Round-trip smoke test: place one 1-lot resting order at 1c, verify it
//! rests, cancel it, verify it is gone. Total risk: $0.01.
//!
//! Run this against any new live order path BEFORE a strategy trades through
//! it. Paper trading cannot exercise the venue's routing parameters — in
//! particular, cancels silently no-op if `exchange_index` does not match the
//! index the order was placed on (a 404 on the wrong shard is NOT a cancel).
//!
//! Usage:
//!   KALSHI_KEY_ID=... KALSHI_KEY_PATH=key.pem KALSHI_EXCHANGE_INDEX=0 \
//!     cargo run --example place_and_cancel -- <MARKET_TICKER>

use kalshi_client::LiveKalshiRestClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();
    let ticker = std::env::args()
        .nth(1)
        .expect("usage: place_and_cancel <MARKET_TICKER>");
    let client = LiveKalshiRestClient::new(None, None, None);

    let body = client
        .place_order_programmed(&ticker, "yes", 1, 1, "smoketest")
        .await?;
    let oid = body
        .get("order_id")
        .and_then(|v| v.as_str())
        .expect("order_id in response")
        .to_string();
    println!("placed 1-lot yes bid @1c: {oid}");

    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    match client.cancel_order_checked(&oid).await? {
        true => println!("cancelled cleanly — round trip PASSED"),
        false => println!("order already gone (filled or expired) — inspect fills"),
    }
    Ok(())
}
