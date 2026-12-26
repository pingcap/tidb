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

//! Go tags a configuration field for TOML and JSON apart; serde has one set
//! of attributes. A configuration serializes in its JSON form, and inside
//! [`in_toml_form`] in the form of Go's TOML encoder.

use std::cell::Cell;

thread_local! {
    static TOML_FORM: Cell<bool> = const { Cell::new(false) };
}

/// Runs `encode` with the configuration's fields in their TOML form.
pub fn in_toml_form<R>(encode: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            TOML_FORM.set(self.0);
        }
    }
    let _restore = Restore(TOML_FORM.replace(true));
    encode()
}

/// Whether the TOML form is being written.
pub fn is_toml_form() -> bool {
    TOML_FORM.get()
}

/// Go `time.Duration`, here as nanoseconds: a number in JSON. TOML writes
/// the text of `Duration.String` and reads that or a number.
pub mod duration {
    use std::fmt;

    use serde::{Deserializer, Serializer};

    /// The number, or in the TOML form the text.
    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        if super::is_toml_form() {
            serializer.serialize_str(&crate::format_go_duration(*value))
        } else {
            serializer.serialize_i64(*value)
        }
    }

    /// Reads the text or the number.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = i64;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a duration")
            }
            fn visit_i64<E>(self, v: i64) -> Result<i64, E> {
                Ok(v)
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<i64, E> {
                i64::try_from(v).map_err(E::custom)
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<i64, E> {
                crate::parse_duration(v).map_err(|_| E::custom(format!("invalid duration: {v:?}")))
            }
        }
        deserializer.deserialize_any(V)
    }
}
