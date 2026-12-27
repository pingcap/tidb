// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `util.go`: the TOML/JSON duration wrapper.

use std::fmt;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(crate) use crate::util::duration::{duration_nanos, parse_duration};
pub(crate) use gostd::time::format_go_duration;

/// A wrapper of `time.Duration` for TOML and JSON. The text form is Go's
/// duration syntax, such as `"1h1m1s"`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Duration {
    pub duration: std::time::Duration,
}

/// Go `NewDuration`.
pub fn new_duration(duration: std::time::Duration) -> Duration {
    Duration { duration }
}

impl Duration {
    /// Go `NewDuration`.
    pub fn new(duration: std::time::Duration) -> Self {
        new_duration(duration)
    }

    /// Go's promoted `Duration.Seconds`.
    pub fn seconds(&self) -> f64 {
        self.duration.as_secs_f64()
    }

    /// Go `MarshalJSON`: the duration as a JSON string.
    pub fn marshal_json(&self) -> String {
        format!("\"{self}\"")
    }

    /// Go `UnmarshalJSON`: the input must be one quoted Go duration.
    pub fn unmarshal_json(&mut self, text: &[u8]) -> Result<(), String> {
        let unquoted: String = serde_json::from_slice::<serde_json::Value>(text)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .ok_or_else(|| "invalid syntax".to_owned())?;
        self.duration = parse_duration(&unquoted)?;
        Ok(())
    }

    /// Go `UnmarshalText`: parses a TOML string into the duration.
    pub fn unmarshal_text(&mut self, text: &[u8]) -> Result<(), String> {
        let text = std::str::from_utf8(text).map_err(|error| error.to_string())?;
        self.duration = parse_duration(text)?;
        Ok(())
    }

    /// Go `MarshalText`.
    pub fn marshal_text(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for Duration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&format_go_duration(duration_nanos(self.duration)))
    }
}

impl Serialize for Duration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse_duration(&text)
            .map(new_duration)
            .map_err(D::Error::custom)
    }
}
