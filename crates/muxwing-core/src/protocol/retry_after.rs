//! RFC 9110 Retry-After: delay seconds or an HTTP date, independent of provider.
use std::time::{Duration, SystemTime};

/// Interpret a rejection's cooldown without moving any request deadline.
/// The caller owns the maximum cooldown and the scope to which it applies.
pub fn parse(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim_matches([' ', '\t']);
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return value.parse::<u64>().ok().map(Duration::from_secs);
    }
    httpdate::parse_http_date(value)
        .ok()
        .map(|date| date.duration_since(now).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seconds_dates_and_expired_dates_have_one_meaning() {
        let date = httpdate::parse_http_date("Wed, 21 Oct 2015 07:28:00 GMT").unwrap();
        assert_eq!(parse("60", date), Some(Duration::from_secs(60)));
        assert_eq!(parse(" \t0\t ", date), Some(Duration::ZERO));
        assert_eq!(
            parse(
                "Wed, 21 Oct 2015 07:28:00 GMT",
                date - Duration::from_secs(60)
            ),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            parse(
                "Wed, 21 Oct 2015 07:28:00 GMT",
                date + Duration::from_secs(60)
            ),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn malformed_and_overflowing_delays_do_not_create_cooldowns() {
        for value in [
            "",
            "-1",
            "+1",
            "0.5",
            "1e3",
            "NaN",
            "1,2",
            "18446744073709551616",
        ] {
            assert_eq!(parse(value, SystemTime::UNIX_EPOCH), None, "{value}");
        }
        assert_eq!(
            parse("18446744073709551615", SystemTime::UNIX_EPOCH),
            Some(Duration::from_secs(u64::MAX))
        );
    }
}
