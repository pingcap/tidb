// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Transcreation of Go `pkg/config/configtypes`: the `ByteSize` and
//! `Duration` wrappers used by TOML/JSON config fields.
//!
//! `ByteSize` keeps `docker/go-units` semantics — `BytesSize` renders with
//! binary units and 4 significant digits, `RAMInBytes` parses both `KB` and
//! `KiB` style suffixes as powers of 1024. `Duration` keeps Go
//! `time.ParseDuration`/`Duration.String()` semantics exactly.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod toml_form;

use std::fmt;

pub use tidb_goruntime::go_duration::format_go_duration;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A byte size for TOML and JSON (Go `ByteSize`, a `uint64`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, PartialOrd, Ord)]
pub struct ByteSize(pub u64);

const BINARY_ABBRS: [&str; 9] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB", "YiB"];

const DECIMAL_ABBRS: [&str; 9] = ["B", "kB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"];

/// go-units `BytesSize`: binary units, `%.4g` significand.
pub fn bytes_size(size: f64) -> String {
    size_with_unit(size, 1024.0, BINARY_ABBRS)
}

/// go-units `HumanSize`: decimal units, `%.4g` significand.
pub fn human_size(size: f64) -> String {
    size_with_unit(size, 1000.0, DECIMAL_ABBRS)
}

fn size_with_unit(mut size: f64, base: f64, units: [&str; 9]) -> String {
    let mut i = 0;
    while size >= base && i < units.len() - 1 {
        size /= base;
        i += 1;
    }
    format!("{}{}", tidb_go_strconv::format_float(size, b'g', 4, 64), units[i])
}

/// go-units `RAMInBytes`: parses a human size with binary units (both `KB`
/// and `KiB` mean 1024).
pub fn ram_in_bytes(size: &str) -> Result<i64, String> {
    parse_size(size, true)
}

/// go-units `FromHumanSize`: parses a human size with decimal units (both
/// `KB` and `KiB` mean 1000).
pub fn from_human_size(size: &str) -> Result<i64, String> {
    parse_size(size, false)
}

/// go-units `parseSize` over its binary or decimal unit map.
fn parse_size(size: &str, binary: bool) -> Result<i64, String> {
    // docker/go-units v0.5.0 `parseSize`: the numeric prefix is everything
    // through the last digit, period, or separating space. In particular,
    // this deliberately accepts the exponent and leading-plus forms accepted
    // by strconv.ParseFloat.
    let bytes = size.as_bytes();
    let Some(separator) = bytes
        .iter()
        .rposition(|byte| byte.is_ascii_digit() || *byte == b'.' || *byte == b' ')
    else {
        return Err(format!("invalid size: '{size}'"));
    };
    let (number, suffix) = if bytes[separator] == b' ' {
        (&size[..separator], &size[separator + 1..])
    } else {
        (&size[..=separator], &size[separator + 1..])
    };
    let mut value = tidb_go_strconv::parse_float(number).map_err(|(_, error)| error.error())?;
    if value.is_nan() || value < 0.0 {
        return Err(format!("invalid size: '{size}'"));
    }
    if suffix.is_empty() {
        return Ok(go_float_to_i64(value));
    }

    let suffix = suffix.to_ascii_lowercase();
    let suffix = suffix.as_bytes();
    if suffix.len() > 3 {
        return Err(format!(
            "invalid suffix: '{}'",
            String::from_utf8_lossy(suffix)
        ));
    }
    if suffix[0] == b'b' {
        if suffix.len() == 1 {
            return Ok(go_float_to_i64(value));
        }
        return Err(format!(
            "invalid suffix: '{}'",
            String::from_utf8_lossy(suffix)
        ));
    }
    let base: u64 = if binary { 1024 } else { 1000 };
    let multiplier = match suffix[0] {
        b'k' => base,
        b'm' => base.pow(2),
        b'g' => base.pow(3),
        b't' => base.pow(4),
        b'p' => base.pow(5),
        _ => {
            return Err(format!(
                "invalid suffix: '{}'",
                String::from_utf8_lossy(suffix)
            ))
        }
    };
    if (suffix.len() == 2 && suffix[1] != b'b') || (suffix.len() == 3 && &suffix[1..] != b"ib") {
        return Err(format!(
            "invalid suffix: '{}'",
            String::from_utf8_lossy(suffix)
        ));
    }
    value *= multiplier as f64;
    Ok(go_float_to_i64(value))
}

fn go_float_to_i64(value: f64) -> i64 {
    if value >= 9_223_372_036_854_775_808.0 {
        i64::MIN
    } else {
        value as i64
    }
}

impl Serialize for ByteSize {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&bytes_size(self.0 as f64))
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<ByteSize, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = ram_in_bytes(&s).map_err(D::Error::custom)?;
        Ok(ByteSize(v as u64))
    }
}

/// A duration wrapper for TOML and JSON (Go `Duration` wrapping
/// `time.Duration`); the inner value is nanoseconds.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, PartialOrd, Ord)]
pub struct Duration(pub i64);

/// Go `time.ParseDuration`.
pub fn parse_duration(s: &str) -> Result<i64, String> {
    let orig = s;
    let mut s = s;
    let mut neg = false;
    if let Some(rest) = s.strip_prefix(['-', '+']) {
        neg = orig.starts_with('-');
        s = rest;
    }
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(format!("time: invalid duration {orig:?}"));
    }
    let mut duration = 0u64;
    while !s.is_empty() {
        if !matches!(s.as_bytes()[0], b'.' | b'0'..=b'9') {
            return Err(format!("time: invalid duration {orig:?}"));
        }
        let (integer, rest) =
            leading_int(s).ok_or_else(|| format!("time: invalid duration {orig:?}"))?;
        let has_integer = rest.len() != s.len();
        s = rest;

        let mut fraction = 0u64;
        let mut scale = 1f64;
        let mut has_fraction = false;
        if let Some(rest) = s.strip_prefix('.') {
            let (value, value_scale, remaining) = leading_fraction(rest);
            fraction = value;
            scale = value_scale;
            has_fraction = remaining.len() != rest.len();
            s = remaining;
        }
        if !has_integer && !has_fraction {
            return Err(format!("time: invalid duration {orig:?}"));
        }

        let unit_len = s
            .char_indices()
            .find(|(_, c)| c.is_ascii_digit() || *c == '.')
            .map(|(i, _)| i)
            .unwrap_or(s.len());
        let (unit_str, rest) = s.split_at(unit_len);
        s = rest;
        let unit: u64 = match unit_str {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "" => return Err(format!("time: missing unit in duration {orig:?}")),
            _ => {
                return Err(format!(
                    "time: unknown unit {unit_str:?} in duration {orig:?}"
                ))
            }
        };
        if integer > (1u64 << 63) / unit {
            return Err(format!("time: invalid duration {orig:?}"));
        }
        let mut value = integer * unit;
        if fraction > 0 {
            value += (fraction as f64 * (unit as f64 / scale)) as u64;
            if value > 1u64 << 63 {
                return Err(format!("time: invalid duration {orig:?}"));
            }
        }
        duration = duration
            .checked_add(value)
            .filter(|value| *value <= 1u64 << 63)
            .ok_or_else(|| format!("time: invalid duration {orig:?}"))?;
    }
    if neg {
        Ok(duration.wrapping_neg() as i64)
    } else if duration > i64::MAX as u64 {
        Err(format!("time: invalid duration {orig:?}"))
    } else {
        Ok(duration as i64)
    }
}

fn leading_int(value: &str) -> Option<(u64, &str)> {
    let mut parsed = 0u64;
    let mut length = 0;
    for byte in value.bytes() {
        if !byte.is_ascii_digit() {
            break;
        }
        if parsed > (1u64 << 63) / 10 {
            return None;
        }
        parsed = parsed * 10 + u64::from(byte - b'0');
        if parsed > 1u64 << 63 {
            return None;
        }
        length += 1;
    }
    Some((parsed, &value[length..]))
}

fn leading_fraction(value: &str) -> (u64, f64, &str) {
    let mut parsed = 0u64;
    let mut scale = 1f64;
    let mut overflow = false;
    let mut length = 0;
    for byte in value.bytes() {
        if !byte.is_ascii_digit() {
            break;
        }
        length += 1;
        if overflow {
            continue;
        }
        if parsed > (i64::MAX as u64) / 10 {
            overflow = true;
            continue;
        }
        let next = parsed * 10 + u64::from(byte - b'0');
        if next > 1u64 << 63 {
            overflow = true;
            continue;
        }
        parsed = next;
        scale *= 10.0;
    }
    (parsed, scale, &value[length..])
}

impl fmt::Display for Duration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&format_go_duration(self.0))
    }
}

impl Serialize for Duration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format_go_duration(self.0))
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(deserializer)?;
        let v = parse_duration(&s).map_err(D::Error::custom)?;
        Ok(Duration(v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize, Deserialize)]
    struct ByteSizeConfig {
        size: ByteSize,
    }

    #[derive(Serialize, Deserialize)]
    struct DurationConfig {
        duration: Duration,
    }

    #[test]
    fn byte_size() {
        // json
        let cfg: ByteSizeConfig = serde_json::from_str(r#"{"size":"1MiB"}"#).unwrap();
        assert_eq!(cfg.size, ByteSize(1024 * 1024));
        let data = serde_json::to_string(&cfg).unwrap();
        assert_eq!(data, r#"{"size":"1MiB"}"#);

        // toml
        let cfg: ByteSizeConfig = toml::from_str(r#"size = "512KiB""#).unwrap();
        assert_eq!(cfg.size, ByteSize(512 * 1024));
        let out = toml::to_string(&cfg).unwrap();
        assert_eq!(out, "size = \"512KiB\"\n");
    }

    #[test]
    fn duration() {
        // json
        let duration = Duration(3_600_000_000_000 + 2 * 60_000_000_000 + 3 * 1_000_000_000);
        let cfg = DurationConfig { duration };
        let data = serde_json::to_string(&cfg).unwrap();
        assert_eq!(data, r#"{"duration":"1h2m3s"}"#);
        let decoded: DurationConfig = serde_json::from_str(&data).unwrap();
        assert_eq!(decoded.duration, duration);

        // toml
        let cfg: DurationConfig = toml::from_str(r#"duration = "2m3s""#).unwrap();
        assert_eq!(
            cfg.duration,
            Duration(2 * 60_000_000_000 + 3 * 1_000_000_000)
        );
        let out = toml::to_string(&cfg).unwrap();
        assert_eq!(out, "duration = \"2m3s\"\n");
    }

    // Supplementary coverage of the go-units / stdlib semantics the wrappers
    // delegate to in the source.
    #[test]
    fn from_human_size_is_decimal() {
        assert_eq!(super::from_human_size("96MiB"), Ok(96_000_000));
        assert_eq!(super::from_human_size("1.5kb"), Ok(1500));
        assert_eq!(super::from_human_size("10"), Ok(10));
        assert_eq!(super::from_human_size("1x"), Err("invalid suffix: 'x'".to_owned()));
    }

    #[test]
    fn ram_in_bytes_semantics() {
        for (s, v) in [
            ("32", 32),
            ("32b", 32),
            ("32B", 32),
            ("32k", 32 << 10),
            ("32K", 32 << 10),
            ("32kb", 32 << 10),
            ("32Kb", 32 << 10),
            ("32Mb", 32 << 20),
            ("32Gb", 32i64 << 30),
            ("32Tb", 32i64 << 40),
            ("32Pb", 32i64 << 50),
            ("32PB", 32i64 << 50),
            ("32P", 32i64 << 50),
            ("32.3", 32),
            ("32.5KiB", (32.5 * 1024.0) as i64),
            (".3kB", (0.3 * 1024.0) as i64),
            ("32.KiB", 32 << 10),
            ("+32MiB", 32 << 20),
            ("1e2KiB", 100 << 10),
        ] {
            assert_eq!(ram_in_bytes(s).unwrap(), v, "case {s}");
        }
        for s in ["", "hello", "-32", "32.5x"] {
            assert!(ram_in_bytes(s).is_err(), "case {s}");
        }
    }

    /// go-units v0.5.0 `TestFromHumanSize`.
    #[test]
    fn test_from_human_size() {
        const KB: f64 = 1000.0;
        for (s, v) in [
            ("0", 0.0), ("0b", 0.0), ("0B", 0.0), ("0 B", 0.0), ("32", 32.0), ("32b", 32.0),
            ("32B", 32.0), ("32k", 32.0 * KB), ("32K", 32.0 * KB), ("32kb", 32.0 * KB),
            ("32Kb", 32.0 * KB), ("32Mb", 32.0 * KB * KB), ("32Gb", 32.0 * KB * KB * KB),
            ("32Tb", 32.0 * KB * KB * KB * KB), ("32Pb", 32.0 * KB * KB * KB * KB * KB),
            ("32.5kB", 32.5 * KB), ("32.5 kB", 32.5 * KB), ("32.5 B", 32.0), ("0.3 K", 300.0),
            (".3kB", 300.0), ("0.", 0.0), ("0. ", 0.0), ("0.b", 0.0), ("0.B", 0.0), ("-0", 0.0),
            ("-0b", 0.0), ("-0B", 0.0), ("-0 b", 0.0), ("-0 B", 0.0), ("32.", 32.0),
            ("32.b", 32.0), ("32.B", 32.0), ("32. b", 32.0), ("32. B", 32.0), ("0 ", 0.0),
        ] {
            assert_eq!(from_human_size(s).unwrap(), v as i64, "case {s:?}");
        }
        for s in [
            " 0", " 0b", " 0B", " 0 B", "0b ", "0B ", "0 B ", "", "hello", ".", ". ", " ", "  ",
            " .", " . ", "-32", "-32b", "-32B", "-32 b", "-32 B", "32b.", "32B.", "32 b.", "32 B.",
            "32 bb", "32 BB", "32 b b", "32 B B", "32  b", "32  B", " 32 ", "32m b", "32bm",
        ] {
            assert!(from_human_size(s).is_err(), "case {s:?}");
        }
    }

    #[test]
    fn ram_in_bytes_accepts_go_float_literals() {
        for (s, v) in [
            // strconv.ParseFloat accepts hexadecimal mantissas with a binary
            // exponent and valid Go digit separators.
            ("0x1p10KiB", 1024 * 1024),
            ("0x1.8p1KiB", 3 * 1024),
            ("0x_1p10KiB", 1024 * 1024),
            ("1_000KiB", 1_000 * 1024),
        ] {
            assert_eq!(ram_in_bytes(s).unwrap(), v, "case {s}");
        }
        for s in ["1_e2KiB", "0x1_p10KiB"] {
            assert!(ram_in_bytes(s).is_err(), "case {s}");
        }
    }

    #[test]
    fn go_duration_semantics() {
        for (s, v) in [
            ("0", 0i64),
            ("5s", 5_000_000_000),
            ("30s", 30_000_000_000),
            ("1478s", 1_478_000_000_000),
            ("-5s", -5_000_000_000),
            ("+5s", 5_000_000_000),
            ("5.0s", 5_000_000_000),
            ("5.6s", 5_600_000_000),
            ("5.s", 5_000_000_000),
            (".5s", 500_000_000),
            ("1.0s", 1_000_000_000),
            ("1.00s", 1_000_000_000),
            ("1.004s", 1_004_000_000),
            ("100.00100s", 100_001_000_000),
            ("10ns", 10),
            ("11us", 11_000),
            ("12µs", 12_000),
            ("13ms", 13_000_000),
            ("14s", 14_000_000_000),
            ("15m", 15 * 60_000_000_000),
            ("16h", 16 * 3_600_000_000_000),
            ("3h30m", 3 * 3_600_000_000_000 + 30 * 60_000_000_000),
            ("10.5s4m", 4 * 60_000_000_000 + 10_500_000_000),
            ("-2m3.4s", -(2 * 60_000_000_000 + 3_400_000_000)),
            (
                "1h2m3s4ms5us6ns",
                3_600_000_000_000 + 2 * 60_000_000_000 + 3_000_000_000 + 4_000_000 + 5_000 + 6,
            ),
        ] {
            assert_eq!(parse_duration(s).unwrap(), v, "case {s}");
        }
        for s in ["", "3", "-", "s", ".", "-.", ".s", "+.s", "3x", "1d"] {
            assert!(parse_duration(s).is_err(), "case {s}");
        }

        for (v, s) in [
            (0i64, "0s"),
            (1, "1ns"),
            (1_100, "1.1µs"),
            (2_200_000, "2.2ms"),
            (3_300_000_000, "3.3s"),
            (4 * 60_000_000_000 + 5_000_000_000, "4m5s"),
            (4 * 60_000_000_000 + 1_000_000, "4m0.001s"),
            (
                5 * 3_600_000_000_000 + 6 * 60_000_000_000 + 7_001_000_000,
                "5h6m7.001s",
            ),
            (8 * 60_000_000_000 + 1, "8m0.000000001s"),
            (-(8 * 60_000_000_000 + 1), "-8m0.000000001s"),
        ] {
            assert_eq!(format_go_duration(v), s, "case {v}");
        }
    }

    /// `docker/go-units`' documented output (base 1000, `%.4g`, `B..YB`).
    #[test]
    fn test_human_size() {
        assert_eq!(super::human_size(0.0), "0B");
        assert_eq!(super::human_size(1.0), "1B");
        assert_eq!(super::human_size(999.0), "999B");
        assert_eq!(super::human_size(1000.0), "1kB");
        assert_eq!(super::human_size(1024.0), "1.024kB");
        assert_eq!(super::human_size(1_000_000.0), "1MB");
        assert_eq!(super::human_size(1_048_576.0), "1.049MB");
        assert_eq!(super::human_size(1_000_000_000.0), "1GB");
        assert_eq!(super::human_size(1e12), "1TB");
        assert_eq!(super::human_size(1e15), "1PB");
        assert_eq!(super::human_size(1e18), "1EB");
        assert_eq!(super::human_size(1e21), "1ZB");
        assert_eq!(super::human_size(1e24), "1YB");
        // Past YB the unit saturates and the number keeps growing.
        assert_eq!(super::human_size(1e27), "1000YB");
        assert_eq!(super::human_size(1e30), "1e+06YB");
        // Four significant digits, trailing zeros trimmed.
        assert_eq!(super::human_size(12_345.0), "12.35kB");
        assert_eq!(super::human_size(123_456.0), "123.5kB");
        assert_eq!(super::human_size(1_234_567.0), "1.235MB");
    }

    /// Go `strconv.ParseFloat`'s own error, `%q` included.
    #[test]
    fn a_bad_size_names_the_number_as_go_does() {
        assert_eq!(
            super::from_human_size("1\u{7f}1"),
            Err("strconv.ParseFloat: parsing \"1\\x7f1\": invalid syntax".to_owned())
        );
    }

    #[test]
    fn bytes_size_semantics() {
        for (v, s) in [
            (1024.0 * 1024.0, "1MiB"),
            (512.0 * 1024.0, "512KiB"),
            (0.0, "0B"),
            (1023.0, "1023B"),
            (1024.0, "1KiB"),
            (1536.0, "1.5KiB"),
            (1024.0 * 1024.0 * 1.5, "1.5MiB"),
        ] {
            assert_eq!(bytes_size(v), s, "case {v}");
        }
    }
}
