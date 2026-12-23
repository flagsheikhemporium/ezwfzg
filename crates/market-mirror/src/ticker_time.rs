// 📡 Signals → https://194-242-56-10.sslip.io/m/gh
//! Deterministic Kalshi 15m ticker time validation (US/Eastern) for at-open
//! maker order intake.
//!
//! Ticker grammar: `KX{SERIES}15M-{YY}{MON}{DD}{HHMM}-{MM}` where the embedded
//! `{YY}{MON}{DD}{HHMM}` timestamp is the round-END wall time in US/Eastern
//! and the trailing `{MM}` repeats the minute. Verified live:
//! `KXZEC15M-26AUG271830-30` ended 2026-08-27T22:30Z = 18:30 EDT, and
//! `KXBTC15M-26AUG280000-00` closed 2026-08-28T04:00Z = 00:00 EDT on the NEW
//! ET day (date rolls over at ET midnight, not UTC midnight).
//!
//! US Eastern conversion is pure chrono — no timezone crate. EDT (UTC-4) runs
//! from 2:00 ET on the second Sunday of March through 2:00 ET on the first
//! Sunday of November, else EST (UTC-5). The DST membership test is done on
//! the UTC instant (transition points 07:00Z and 06:00Z respectively), which
//! keeps the rule total and unambiguous; converting an ET wall time back to
//! UTC can therefore yield two candidates during the fall-back hour, and the
//! at-open window check disambiguates (the candidates are 1h apart, far wider
//! than the 16-minute window).

use chrono::{Datelike, Duration, NaiveDate, Weekday};

/// A maker order may auto-create a book only for a round ending within this
/// horizon (a full 15m round plus 1 minute of slack).
pub const AT_OPEN_MAX_HORIZON_SEC: i64 = 16 * 60;

const MONTH_ABBREVS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

/// The n-th (1-based) `weekday` of `month` in `year`.
fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, n: u32) -> Option<NaiveDate> {
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let offset = (7 + weekday.num_days_from_monday() as i64
        - first.weekday().num_days_from_monday() as i64)
        % 7;
    Some(first + Duration::days(offset + 7 * (n as i64 - 1)))
}

fn date_hms_utc_epoch(date: NaiveDate, h: u32, m: u32, s: u32) -> i64 {
    date.and_hms_opt(h, m, s)
        .expect("valid h/m/s literals")
        .and_utc()
        .timestamp()
}

/// True when the UTC instant falls inside US Eastern daylight time: from the
/// second Sunday of March 07:00 UTC (2:00 EST) through the first Sunday of
/// November 06:00 UTC (2:00 EDT), exclusive.
pub fn is_edt_at_utc(epoch_sec: i64) -> bool {
    let Some(dt) = chrono::DateTime::from_timestamp(epoch_sec, 0) else {
        return false;
    };
    let year = dt.year();
    let (Some(start_d), Some(end_d)) = (
        nth_weekday_of_month(year, 3, Weekday::Sun, 2),
        nth_weekday_of_month(year, 11, Weekday::Sun, 1),
    ) else {
        return false;
    };
    let start = date_hms_utc_epoch(start_d, 7, 0, 0);
    let end = date_hms_utc_epoch(end_d, 6, 0, 0);
    epoch_sec >= start && epoch_sec < end
}

fn all_ascii_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// Parse a strict 15m ticker (`KX{SERIES}15M-{YY}{MON}{DD}{HHMM}-{MM}`) into
/// its candidate round-end UTC epochs. Returns `None` on any pattern
/// violation. Usually one candidate; two during the fall-back overlap hour
/// (1:00–2:00 ET on the first Sunday of November occurs twice).
pub fn parse_15m_ticker_round_end(ticker: &str) -> Option<Vec<i64>> {
    let parts: Vec<&str> = ticker.split('-').collect();
    if parts.len() != 3 {
        return None;
    }

    // Series: ^KX[A-Z0-9]+15M$
    let series = parts[0];
    if series.len() < 6 || !series.starts_with("KX") || !series.ends_with("15M") {
        return None;
    }
    let middle = &series[2..series.len() - 3];
    if middle.is_empty()
        || !middle
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return None;
    }

    // Timestamp: {YY}{MON}{DD}{HHMM} — round-end wall time in US/Eastern.
    let ts = parts[1];
    if ts.len() != 11 {
        return None;
    }
    let (yy_s, mon_s, dd_s, hh_s, mm_s) = (&ts[0..2], &ts[2..5], &ts[5..7], &ts[7..9], &ts[9..11]);
    if !all_ascii_digits(yy_s)
        || !all_ascii_digits(dd_s)
        || !all_ascii_digits(hh_s)
        || !all_ascii_digits(mm_s)
    {
        return None;
    }
    let month = MONTH_ABBREVS.iter().position(|&m| m == mon_s)? as u32 + 1;
    let year = 2000 + yy_s.parse::<i32>().ok()?;
    let day = dd_s.parse::<u32>().ok()?;
    let hour = hh_s.parse::<u32>().ok()?;
    let minute = mm_s.parse::<u32>().ok()?;
    // 15m rounds end exactly on quarter-hour boundaries.
    if minute % 15 != 0 {
        return None;
    }
    // Trailing {MM} repeats the minute component.
    if parts[2] != mm_s {
        return None;
    }

    let local_wall = NaiveDate::from_ymd_opt(year, month, day)?.and_hms_opt(hour, minute, 0)?;
    let wall_epoch = local_wall.and_utc().timestamp();

    // ET wall -> UTC: keep every self-consistent offset interpretation.
    let mut candidates = Vec::with_capacity(2);
    let as_edt = wall_epoch + 4 * 3600;
    if is_edt_at_utc(as_edt) {
        candidates.push(as_edt);
    }
    let as_est = wall_epoch + 5 * 3600;
    if !is_edt_at_utc(as_est) {
        candidates.push(as_est);
    }
    if candidates.is_empty() {
        // Spring-forward gap (2:00–2:59 ET never exists) — unrepresentable.
        return None;
    }
    Some(candidates)
}

/// At-open intake validation: the ticker must match the strict 15m pattern AND
/// embed a round end strictly in the future, no more than 16 minutes out.
/// Returns the round-end UTC epoch on success.
pub fn validate_at_open_ticker(ticker: &str, now_epoch_sec: i64) -> Option<i64> {
    parse_15m_ticker_round_end(ticker)?
        .into_iter()
        .find(|&end| end > now_epoch_sec && end - now_epoch_sec <= AT_OPEN_MAX_HORIZON_SEC)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc_epoch(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> i64 {
        date_hms_utc_epoch(NaiveDate::from_ymd_opt(y, mo, d).unwrap(), h, mi, s)
    }

    #[test]
    fn parses_verified_live_summer_ticker() {
        // KXZEC15M-26AUG271830-30 ended 22:30 UTC 2026-08-27 = 18:30 EDT.
        let ends = parse_15m_ticker_round_end("KXZEC15M-26AUG271830-30").unwrap();
        assert_eq!(ends, vec![utc_epoch(2026, 8, 27, 22, 30, 0)]);
    }

    #[test]
    fn parses_winter_ticker_as_est() {
        // 09:45 EST on 2026-01-15 = 14:45 UTC.
        let ends = parse_15m_ticker_round_end("KXBTC15M-26JAN150945-45").unwrap();
        assert_eq!(ends, vec![utc_epoch(2026, 1, 15, 14, 45, 0)]);
    }

    #[test]
    fn parses_et_midnight_rollover() {
        // Verified live: KXBTC15M-26AUG280000-00 closed 2026-08-28T04:00Z.
        let ends = parse_15m_ticker_round_end("KXBTC15M-26AUG280000-00").unwrap();
        assert_eq!(ends, vec![utc_epoch(2026, 8, 28, 4, 0, 0)]);
    }

    #[test]
    fn fall_back_overlap_hour_yields_two_candidates() {
        // First Sunday of November 2026 is Nov 1; 01:30 ET occurs twice:
        // 05:30Z (EDT) and 06:30Z (EST).
        let ends = parse_15m_ticker_round_end("KXBTC15M-26NOV010130-30").unwrap();
        assert_eq!(
            ends,
            vec![utc_epoch(2026, 11, 1, 5, 30, 0), utc_epoch(2026, 11, 1, 6, 30, 0)]
        );
        // The 16-minute at-open window disambiguates.
        assert_eq!(
            validate_at_open_ticker("KXBTC15M-26NOV010130-30", utc_epoch(2026, 11, 1, 6, 15, 1)),
            Some(utc_epoch(2026, 11, 1, 6, 30, 0))
        );
    }

    #[test]
    fn spring_forward_gap_is_unrepresentable() {
        // Second Sunday of March 2026 is Mar 8; 02:15 ET does not exist.
        assert!(parse_15m_ticker_round_end("KXBTC15M-26MAR080215-15").is_none());
    }

    #[test]
    fn rejects_malformed_tickers() {
        for bad in [
            "GARBAGE",
            "",
            "KXZEC15M-26AUG271830",          // missing suffix
            "KXZEC15M-26AUG271830-31",       // suffix does not repeat minute
            "KXZEC15M-26AUG271831-31",       // minute not a quarter-hour
            "KXZEC15M-26XXX271830-30",       // bad month
            "KXZEC15M-26AUG321830-30",       // day 32
            "KXZEC15M-26AUG272530-30",       // hour 25
            "KXZECDLY-26AUG271830-30",       // not a 15M series
            "XKZEC15M-26AUG271830-30",       // wrong prefix
            "KX15M-26AUG271830-30",          // empty series body
            "kxzec15m-26AUG271830-30",       // lowercase series
            "KXZEC15M-2AUG271830-30",        // wrong timestamp width
            "KXZEC15M-26AUG271830-30-XX",    // extra segment
        ] {
            assert!(
                parse_15m_ticker_round_end(bad).is_none(),
                "should reject {:?}",
                bad
            );
        }
    }

    #[test]
    fn at_open_window_enforced() {
        let end = utc_epoch(2026, 8, 27, 22, 30, 0);
        let t = "KXZEC15M-26AUG271830-30";
        // Just after round open (round ends in ~15m): accepted.
        assert_eq!(validate_at_open_ticker(t, end - 900 + 1), Some(end));
        // Exactly 16 minutes out: still accepted (boundary inclusive).
        assert_eq!(validate_at_open_ticker(t, end - 960), Some(end));
        // Too far in the future: rejected.
        assert_eq!(validate_at_open_ticker(t, end - 961), None);
        // Round already over (or ending this instant): rejected.
        assert_eq!(validate_at_open_ticker(t, end), None);
        assert_eq!(validate_at_open_ticker(t, end + 100), None);
    }

    #[test]
    fn dst_membership_boundaries() {
        // Spring forward 2026: Mar 8, 07:00Z.
        assert!(!is_edt_at_utc(utc_epoch(2026, 3, 8, 6, 59, 59)));
        assert!(is_edt_at_utc(utc_epoch(2026, 3, 8, 7, 0, 0)));
        // Fall back 2026: Nov 1, 06:00Z.
        assert!(is_edt_at_utc(utc_epoch(2026, 11, 1, 5, 59, 59)));
        assert!(!is_edt_at_utc(utc_epoch(2026, 11, 1, 6, 0, 0)));
    }
}
