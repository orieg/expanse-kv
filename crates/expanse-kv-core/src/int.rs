//! Canonical decimal integer parsing for command arguments and stored values.
//!
//! Redis-compatible servers accept an integer only in its canonical decimal
//! spelling: an optional `-`, then either `0` alone or a digit `1`-`9` followed
//! by digits. A leading `+`, leading zeros, `-0`, whitespace and an empty
//! string are rejected. This rule was pinned by differential testing against
//! Valkey 8.1 (`INCR` on `+5` and `-0` replies `ERR value is not an integer or
//! out of range`).

/// Parses `bytes` as a canonical decimal `i64`.
///
/// Returns `None` for any non-canonical spelling (`+5`, `05`, `-0`, ` 1`, an
/// empty slice) and for values outside the `i64` range.
#[must_use]
pub fn parse_canonical_i64(bytes: &[u8]) -> Option<i64> {
    let (neg, digits) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some(_) => (false, bytes),
        None => return None,
    };
    match digits {
        [] => return None,
        [b'0'] => return if neg { None } else { Some(0) },
        [first, ..] if !(b'1'..=b'9').contains(first) => return None,
        _ => {}
    }
    let mut acc: i64 = 0;
    for &b in digits {
        if !b.is_ascii_digit() {
            return None;
        }
        let d = i64::from(b - b'0');
        acc = acc.checked_mul(10)?;
        acc = if neg {
            acc.checked_sub(d)?
        } else {
            acc.checked_add(d)?
        };
    }
    Some(acc)
}

#[cfg(test)]
mod tests {
    use super::parse_canonical_i64 as p;

    #[test]
    fn accepts_canonical_spellings() {
        assert_eq!(p(b"0"), Some(0));
        assert_eq!(p(b"5"), Some(5));
        assert_eq!(p(b"-5"), Some(-5));
        assert_eq!(p(b"1234567890"), Some(1_234_567_890));
        assert_eq!(p(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(p(b"-9223372036854775808"), Some(i64::MIN));
    }

    #[test]
    fn rejects_non_canonical_spellings() {
        for bad in [
            &b""[..],
            b"-",
            b"+5",
            b"+0",
            b"-0",
            b"05",
            b"-05",
            b"00",
            b" 1",
            b"1 ",
            b"1a",
            b"1.0",
            b"\xff",
        ] {
            assert_eq!(p(bad), None, "{bad:?} must be rejected");
        }
    }

    #[test]
    fn rejects_out_of_range_values() {
        assert_eq!(p(b"9223372036854775808"), None);
        assert_eq!(p(b"-9223372036854775809"), None);
        assert_eq!(p(b"99999999999999999999"), None);
    }

    #[test]
    fn round_trips_every_formatted_value() {
        for v in [
            0i64,
            1,
            -1,
            7,
            -42,
            1_000_000,
            i64::MAX,
            i64::MIN,
            i64::MAX - 1,
        ] {
            let s = alloc::format!("{v}");
            assert_eq!(p(s.as_bytes()), Some(v));
        }
    }
}
