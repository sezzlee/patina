use chrono::{NaiveDate, NaiveTime, Timelike};
use serde::{Deserialize, Deserializer, de::Error as _};
use uuid::{Uuid, Variant};

pub(crate) fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}
pub(super) fn digest_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        },
        "expected a lowercase SHA-256 digest",
    )
}

pub(super) fn uuid_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(
        d,
        |s| {
            s.len() == 36
                && Uuid::parse_str(s).is_ok_and(|id| {
                    id.is_nil()
                        || s == "ffffffff-ffff-ffff-ffff-ffffffffffff"
                        || (id.get_variant() == Variant::RFC4122
                            && (1..=8).contains(&id.get_version_num()))
                })
        },
        "invalid UUID",
    )
}

pub(crate) fn timestamp<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    checked_string(d, valid_timestamp, "expected an ISO UTC timestamp")
}

pub(crate) fn nullable_timestamp<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(d)?;
    if value.as_deref().is_none_or(valid_timestamp) {
        Ok(value)
    } else {
        Err(D::Error::custom("expected an ISO UTC timestamp or null"))
    }
}

fn valid_timestamp(s: &str) -> bool {
    let Some((day, time)) = s.strip_suffix('Z').and_then(|s| s.split_once('T')) else {
        return false;
    };
    let (clock, fraction) = time
        .split_once('.')
        .map_or((time, None), |(clock, fraction)| (clock, Some(fraction)));
    valid_date(day)
        && clock.len() == 8
        && clock.bytes().enumerate().all(|(i, b)| {
            if i == 2 || i == 5 {
                b == b':'
            } else {
                b.is_ascii_digit()
            }
        })
        && NaiveTime::parse_from_str(clock, "%H:%M:%S").is_ok_and(|t| t.nanosecond() == 0)
        && fraction.is_none_or(|fraction| {
            !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit())
        })
}

fn valid_date(s: &str) -> bool {
    s.len() == 10
        && s.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
        && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

fn checked_string<'de, D: Deserializer<'de>>(
    d: D,
    valid: impl FnOnce(&str) -> bool,
    error: &'static str,
) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if valid(&value) {
        Ok(value)
    } else {
        Err(D::Error::custom(error))
    }
}
