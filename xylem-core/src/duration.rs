//! Durations as profiles write them: `"30s"`, `"1h 30m"`, `"1.5s"`
//!
//! A duration is a sum of parts, in any order, each a decimal number and the
//! name of a unit. White space may stand anywhere but inside a name. A lone
//! `0` needs no unit. Names are case sensitive: `m` is a minute, `M` a month.
//!
//! A `Duration` field takes this form with
//! `#[serde(with = "xylem_core::duration")]`, an `Option<Duration>` field with
//! `xylem_core::duration::option`.

use anyhow::{anyhow, bail, Context, Result};
use serde::{de, Deserializer, Serializer};
use std::time::Duration;

/// Seconds and nanoseconds, one of them 0
type Length = (u64, u64);

const SECOND_NANOS: u64 = 1_000_000_000;
const MINUTE: u64 = 60;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
/// 30.44 days
const MONTH: u64 = 2_630_016;
/// 365.25 days
const YEAR: u64 = 31_557_600;

fn unit_length(name: &str) -> Option<Length> {
    Some(match name {
        "ns" | "nsec" | "nanos" => (0, 1),
        "us" | "µs" | "usec" => (0, 1_000),
        "ms" | "msec" | "millis" => (0, 1_000_000),
        "s" | "sec" | "secs" | "second" | "seconds" => (1, 0),
        "m" | "min" | "mins" | "minute" | "minutes" => (MINUTE, 0),
        "h" | "hr" | "hrs" | "hour" | "hours" => (HOUR, 0),
        "d" | "day" | "days" => (DAY, 0),
        "w" | "wk" | "wks" | "week" | "weeks" => (7 * DAY, 0),
        "M" | "month" | "months" => (MONTH, 0),
        "y" | "yr" | "yrs" | "year" | "years" => (YEAR, 0),
        _ => return None,
    })
}

/// `length` times `count / divisor`, if that is whole and fits
fn times((secs, nanos): Length, count: u64, divisor: u64) -> Option<Length> {
    let scale = |length: u64| {
        let product = length.checked_mul(count)?;
        (product % divisor == 0).then_some(product / divisor)
    };
    Some((scale(secs)?, scale(nanos)?))
}

/// The part of a `unit` that `value`, the `digits` digits after the point,
/// stands for. It has to come to whole nanoseconds in seconds and minutes, to
/// whole seconds in longer units; a nanosecond has no fraction.
fn fraction(unit: Length, value: u64, digits: u32) -> Option<Length> {
    let unit = match unit {
        (0, 1) => return None,
        (secs @ (1 | MINUTE), _) => (0, secs * SECOND_NANOS),
        unit => unit,
    };
    times(unit, value, 10u64.checked_pow(digits)?)
}

fn add(total: Duration, (secs, nanos): Length) -> Option<Duration> {
    // The nanoseconds of both have to fit a u64 together
    let nanos = nanos.checked_add(total.subsec_nanos().into())?;
    let secs = total.as_secs().checked_add(secs)?;
    Duration::from_secs(secs).checked_add(Duration::from_nanos(nanos))
}

/// The error for a text that goes on with `rest` instead of `what`
fn expected(what: &str, rest: &str) -> anyhow::Error {
    match rest.chars().next() {
        Some(found) => anyhow!("expected {what}, found {found:?}"),
        None => anyhow!("expected {what} at the end"),
    }
}

/// The number `text` starts with, how many digits it has, and the text after it
fn number(text: &str) -> Result<(u64, u32, &str)> {
    let end = text.find(|c: char| !c.is_ascii_digit() && !c.is_whitespace());
    let (number, rest) = text.split_at(end.unwrap_or(text.len()));
    let (mut value, mut digits) = (Some(0u64), 0);
    for digit in number.chars().filter_map(|c| c.to_digit(10)) {
        value = value.and_then(|value| value.checked_mul(10)?.checked_add(digit.into()));
        digits += 1;
    }
    if digits == 0 {
        return Err(expected("a digit", rest));
    }
    Ok((value.context("a number is too large")?, digits, rest))
}

fn sum_of_parts(text: &str) -> Result<Duration> {
    let mut total = Duration::ZERO;
    if text == "0" {
        return Ok(total);
    }
    let mut rest = text.trim_start();
    if rest.is_empty() {
        bail!("it is empty");
    }
    while !rest.is_empty() {
        let (whole, _, mut after) = number(rest)?;
        let mut decimals = None;
        if let Some(tail) = after.strip_prefix('.') {
            let (value, digits, unit) = number(tail)?;
            (decimals, after) = (Some((value, digits)), unit);
        }
        let end = after.find(|c: char| !c.is_ascii_alphabetic() && c != 'µ');
        let (name, next) = after.split_at(end.unwrap_or(after.len()));
        if name.is_empty() {
            return Err(expected("a unit such as s or ms", next));
        }
        let unit = unit_length(name).with_context(|| {
            format!("unknown unit {name:?}; use ns, us, ms, s, m, h, d, w, M (months) or y")
        })?;
        let part = times(unit, whole, 1).context("a number is too large")?;
        total = add(total, part).context("the sum is too large")?;
        if let Some((value, digits)) = decimals {
            let part = fraction(unit, value, digits)
                .with_context(|| format!("the fraction is too fine for {name}"))?;
            total = add(total, part).context("the sum is too large")?;
        }
        rest = next.trim_start();
    }
    Ok(total)
}

/// The duration `text` stands for; the error names the text and the reason
pub fn parse(text: &str) -> Result<Duration> {
    sum_of_parts(text)
        .map_err(|reason| anyhow!("invalid value: string {text:?}, expected a duration ({reason})"))
}

/// `duration` as a text that [`parse`] reads as the same value: `1h 30m`
pub fn format(duration: Duration) -> String {
    const UNITS: [(&str, Duration); 9] = [
        ("year", Duration::from_secs(YEAR)),
        ("month", Duration::from_secs(MONTH)),
        ("day", Duration::from_secs(DAY)),
        ("h", Duration::from_secs(HOUR)),
        ("m", Duration::from_secs(MINUTE)),
        ("s", Duration::from_secs(1)),
        ("ms", Duration::from_millis(1)),
        ("us", Duration::from_micros(1)),
        ("ns", Duration::from_nanos(1)),
    ];
    let mut left = duration.as_nanos();
    let mut parts = Vec::new();
    for (name, length) in UNITS {
        let count = left / length.as_nanos();
        left %= length.as_nanos();
        if count > 0 {
            // Only the names written out have a plural
            let plural = if count > 1 && name.len() > 2 { "s" } else { "" };
            parts.push(format!("{count}{name}{plural}"));
        }
    }
    if parts.is_empty() {
        return "0s".to_string();
    }
    parts.join(" ")
}

pub fn serialize<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format(*duration))
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    struct Text;

    impl de::Visitor<'_> for Text {
        type Value = Duration;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a duration")
        }

        fn visit_str<E: de::Error>(self, text: &str) -> Result<Duration, E> {
            parse(text).map_err(E::custom)
        }
    }

    deserializer.deserialize_str(Text)
}

/// The same for an `Option<Duration>`
pub mod option {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(
        duration: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        duration.map(super::format).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        #[derive(Deserialize)]
        struct Text(#[serde(with = "super")] Duration);

        Ok(Option::<Text>::deserialize(deserializer)?.map(|Text(duration)| duration))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    /// The reason `parse` refuses `text` for, having checked that it names it
    fn refusal(text: &str) -> String {
        let error = parse(text).unwrap_err().to_string();
        let start = format!("invalid value: string {text:?}, expected a duration (");
        let reason = error.strip_prefix(&start).and_then(|rest| rest.strip_suffix(')'));
        reason.unwrap_or_else(|| panic!("{error}")).to_string()
    }

    #[test]
    fn every_unit_name_has_its_length() {
        let nanos = Duration::from_nanos;
        let secs = Duration::from_secs;
        let units: [(&[&str], Duration); 10] = [
            (&["ns", "nsec", "nanos"], nanos(1)),
            (&["us", "µs", "usec"], nanos(1_000)),
            (&["ms", "msec", "millis"], nanos(1_000_000)),
            (&["s", "sec", "secs", "second", "seconds"], secs(1)),
            (&["m", "min", "mins", "minute", "minutes"], secs(60)),
            (&["h", "hr", "hrs", "hour", "hours"], secs(3_600)),
            (&["d", "day", "days"], secs(86_400)),
            (&["w", "wk", "wks", "week", "weeks"], secs(604_800)),
            (&["M", "month", "months"], secs(2_630_016)),
            (&["y", "yr", "yrs", "year", "years"], secs(31_557_600)),
        ];
        for (names, length) in units {
            for name in names {
                assert_eq!(parse(&format!("1{name}")).unwrap(), length, "{name}");
                assert_eq!(parse(&format!("17{name}")).unwrap(), length * 17, "{name}");
            }
        }
    }

    #[test]
    fn unknown_units_are_refused_by_name() {
        for name in ["x", "S", "H", "D", "Ms", "mo", "micros", "nanoseconds", "µ", "sand"] {
            let reason = refusal(&format!("5 {name}"));
            assert!(reason.starts_with(&format!("unknown unit {name:?}; use ns, ")), "{reason}");
        }
        // The Greek letter, not the micro sign
        assert_eq!(refusal("5\u{3bc}s"), "expected a unit such as s or ms, found '\u{3bc}'");
    }

    #[test]
    fn a_missing_number_or_unit_is_named() {
        for (text, reason) in [
            ("s", "expected a digit, found 's'"),
            ("-1s", "expected a digit, found '-'"),
            (".5s", "expected a digit, found '.'"),
            ("1h m", "expected a digit, found 'm'"),
            ("1h, 5m", "expected a digit, found ','"),
            ("1.s", "expected a digit, found 's'"),
            ("1.", "expected a digit at the end"),
            ("30", "expected a unit such as s or ms at the end"),
            ("00", "expected a unit such as s or ms at the end"),
            ("1h 5", "expected a unit such as s or ms at the end"),
            ("1.5", "expected a unit such as s or ms at the end"),
            ("1,5s", "expected a unit such as s or ms, found ','"),
            ("1.5.5s", "expected a unit such as s or ms, found '.'"),
        ] {
            assert_eq!(refusal(text), reason, "{text}");
        }
    }

    #[test]
    fn empty_texts_are_refused_and_zero_needs_no_unit() {
        for text in ["", " ", "\t\n", "\u{a0}"] {
            assert_eq!(refusal(text), "it is empty", "{text:?}");
        }
        for text in ["0", "0s", "0ns", "0.0h", "0y 0ms"] {
            assert_eq!(parse(text).unwrap(), Duration::ZERO, "{text}");
        }
        assert_eq!(format(Duration::ZERO), "0s");
    }

    #[test]
    fn white_space_may_stand_around_and_inside_numbers() {
        let expected = Duration::from_millis(3_610_500);
        for text in ["1h10.5s", " 1h 10.5s ", "1 h\t1 0 . 5\ns", "\u{a0}1h\u{2003}10.5s"] {
            assert_eq!(parse(text).unwrap(), expected, "{text:?}");
        }
        // Not inside a name
        assert!(refusal("1 m s").starts_with("expected a digit, found 's'"));
    }

    #[test]
    fn fractions_come_to_whole_nanoseconds_or_seconds() {
        for (text, value) in [
            ("1.5us", Duration::from_nanos(1_500)),
            ("0.000001ms", Duration::from_nanos(1)),
            ("1.123456789s", Duration::new(1, 123_456_789)),
            ("0.5m", Duration::from_secs(30)),
            ("0.00000000005m", Duration::from_nanos(3)),
            ("0.25h", Duration::from_secs(900)),
            ("1.5w", Duration::from_secs(907_200)),
            ("0.0000000000000000000s", Duration::ZERO),
        ] {
            assert_eq!(parse(text).unwrap(), value, "{text}");
        }
        for (text, unit) in [
            ("1.0ns", "ns"),
            ("0.0001us", "us"),
            ("0.0000000001s", "s"),
            ("0.0001h", "h"),
            ("0.3M", "M"),
            // Whole, but the digits times the unit don't fit
            ("1.50000000000s", "s"),
            ("0.00000000000000000000s", "s"),
        ] {
            assert_eq!(refusal(text), format!("the fraction is too fine for {unit}"), "{text}");
        }
    }

    #[test]
    fn overflow_is_an_error_in_the_number_the_product_and_the_sum() {
        const MAX: u64 = u64::MAX;
        for text in ["18446744073709551616ns", "99999999999999999999s", "0.99999999999999999999s"] {
            assert_eq!(refusal(text), "a number is too large", "{text}");
        }
        for (name, length) in [("us", 1_000), ("ms", 1_000_000), ("m", MINUTE), ("y", YEAR)] {
            parse(&format!("{}{name}", MAX / length)).unwrap();
            let text = format!("{}{name}", MAX / length + 1);
            assert_eq!(refusal(&text), "a number is too large", "{text}");
        }
        assert_eq!(parse(&format!("{MAX}s 999999999ns")).unwrap(), Duration::MAX);
        assert_eq!(parse(&format!("{MAX}ns")).unwrap(), Duration::from_nanos(MAX));
        for text in [
            format!("{MAX}s 1s"),
            format!("{MAX}s 1000000000ns"),
            format!("{MAX}.5s 0.5s"),
            format!("1h {MAX}s"),
            // The nanoseconds alone don't fit a u64
            format!("1ns {MAX}ns"),
        ] {
            assert_eq!(refusal(&text), "the sum is too large", "{text}");
        }
    }

    #[test]
    fn what_is_written_reads_back_as_the_same_value() {
        for (value, text) in [
            (Duration::from_nanos(1), "1ns"),
            (Duration::from_micros(1_002), "1ms 2us"),
            (Duration::from_secs(90), "1m 30s"),
            (Duration::from_secs(DAY + 1), "1day 1s"),
            (Duration::from_secs(14 * DAY), "14days"),
            (Duration::from_secs(MONTH - 1), "30days 10h 33m 35s"),
            (Duration::from_secs(YEAR + MONTH), "1year 1month"),
            (Duration::from_secs(2 * (YEAR + MONTH + DAY)), "2years 2months 2days"),
        ] {
            assert_eq!(format(value), text);
        }
        // Lengths of every size, from 1 ns up to the longest
        let mut nanos = 1u128;
        while nanos <= Duration::MAX.as_nanos() {
            let value =
                Duration::new((nanos / 1_000_000_000) as u64, (nanos % 1_000_000_000) as u32);
            assert_eq!(parse(&format(value)).unwrap(), value, "{}", format(value));
            nanos = nanos * 7 / 5 + 1;
        }
        assert_eq!(parse(&format(Duration::MAX)).unwrap(), Duration::MAX);
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Fields {
        #[serde(with = "super")]
        plain: Duration,
        #[serde(default, with = "super::option")]
        optional: Option<Duration>,
    }

    #[test]
    fn fields_are_text_and_none_is_null() {
        let read = |json: &str| serde_json::from_str::<Fields>(json);
        let secs = Duration::from_secs;
        let fields = read(r#"{"plain":"1 min","optional":"2min"}"#).unwrap();
        assert_eq!(
            fields,
            Fields {
                plain: secs(60),
                optional: Some(secs(120))
            }
        );
        assert_eq!(serde_json::to_string(&fields).unwrap(), r#"{"plain":"1m","optional":"2m"}"#);
        for json in [r#"{"plain":"0s","optional":null}"#, r#"{"plain":"0s"}"#] {
            let fields = read(json).unwrap();
            assert_eq!(fields, Fields { plain: Duration::ZERO, optional: None });
            let written = serde_json::to_string(&fields).unwrap();
            assert_eq!(written, r#"{"plain":"0s","optional":null}"#);
        }
    }

    #[test]
    fn fields_refuse_malformed_text_and_everything_else() {
        for (value, message) in [
            (
                "\"5x\"",
                "invalid value: string \"5x\", expected a duration (unknown unit \"x\";",
            ),
            ("30", "invalid type: integer `30`, expected a duration"),
            ("true", "invalid type: boolean `true`, expected a duration"),
        ] {
            for json in [
                format!(r#"{{"plain":{value}}}"#),
                format!(r#"{{"plain":"1s","optional":{value}}}"#),
            ] {
                let error = serde_json::from_str::<Fields>(&json).unwrap_err().to_string();
                assert!(error.starts_with(message), "{json}: {error}");
            }
        }
        assert!(serde_json::from_str::<Fields>(r#"{"plain":null}"#).is_err());
    }
}
