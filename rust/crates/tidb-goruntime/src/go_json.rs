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

//! What Go's `encoding/json` does with `null` and with `[]byte`, as serde
//! field attributes. Bytes held as a `Vec` are Go's nil slice when empty.

pub use gostd::json_fields::*;

/// The kind of a JSON value as `encoding/json` names it in
/// `UnmarshalTypeError.Value`.
#[must_use]
pub fn value_kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Row {
        #[serde(deserialize_with = "super::null_as_default")]
        id: i64,
        #[serde(with = "super::bytes")]
        key: Vec<u8>,
        #[serde(with = "super::byte_slices")]
        keys: Vec<Vec<u8>>,
    }

    #[test]
    fn null_and_bytes_as_encoding_json() {
        let empty: Row = serde_json::from_str(r#"{"id":null,"key":null,"keys":null}"#).unwrap();
        assert_eq!(empty, Row::default());
        let row = Row { id: 1, key: b"\x00a".to_vec(), keys: vec![Vec::new(), b"b".to_vec()] };
        let text = r#"{"id":1,"key":"AGE=","keys":[null,"Yg=="]}"#;
        assert_eq!(serde_json::to_string(&row).unwrap(), text);
        assert_eq!(serde_json::from_str::<Row>(text).unwrap(), row);
        // Go's decoder skips line ends and names the byte it refuses.
        assert_eq!(serde_json::from_str::<Row>(r#"{"id":1,"key":"AG\nE=","keys":[]}"#).unwrap().key, row.key);
        let error = serde_json::from_str::<Row>(r#"{"id":1,"key":"A*","keys":[]}"#).unwrap_err().to_string();
        assert!(error.starts_with("illegal base64 data at input byte 1"), "{error}");
    }
}
