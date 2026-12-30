// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! What Go's `encoding/json` does with `null` and with `[]byte`, as serde
//! field attributes. Bytes held as a `Vec` are Go's nil slice when empty.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::base64;

/// `deserialize_with`: `null` leaves a field at its zero value.
///
/// # Errors
/// The value is neither `null` nor a `T`.
pub fn null_as_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(deserializer: D) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// `serialize_with` for a slice whose empty value is Go's nil one: `null`.
///
/// # Errors
/// The serializer's.
pub fn nil_if_empty<S: Serializer, T: Serialize>(slice: &[T], serializer: S) -> Result<S::Ok, S::Error> {
    if slice.is_empty() {
        serializer.serialize_none()
    } else {
        serializer.collect_seq(slice)
    }
}

/// `serialize_with` for a map: its keys are sorted.
///
/// # Errors
/// The serializer's.
#[allow(clippy::implicit_hasher)]
pub fn sorted_map<S: Serializer, K: Serialize + Ord, V: Serialize>(map: &HashMap<K, V>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_map(map.iter().collect::<BTreeMap<_, _>>())
}

/// A `[]byte` as JSON writes it: base64 text, a nil slice `null`.
#[must_use]
pub fn bytes_text(bytes: &[u8]) -> Option<String> {
    (!bytes.is_empty()).then(|| base64::encode_to_string(bytes))
}

/// The elements of a `[][]byte`, each as [`bytes_text`] writes it.
#[must_use]
pub fn byte_slice_texts(slices: &[Vec<u8>]) -> Vec<Option<String>> {
    slices.iter().map(|bytes| bytes_text(bytes)).collect()
}

fn decode<E: serde::de::Error>(text: Option<String>) -> Result<Vec<u8>, E> {
    text.map_or(Ok(Vec::new()), |text| base64::decode_string(text.as_bytes()).map_err(E::custom))
}

/// `deserialize_with` for a `[][]byte` whose nil slice stays apart from an
/// empty one.
///
/// # Errors
/// The value is neither `null` nor a list of base64 text and `null`.
pub fn optional_byte_slices<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<Vec<u8>>>, D::Error> {
    Option::<Vec<Option<String>>>::deserialize(deserializer)?
        .map(|list| list.into_iter().map(decode).collect())
        .transpose()
}

/// `with` for a `[]byte`.
pub mod bytes {
    use super::{bytes_text, decode, Deserialize as _, Deserializer};
    use serde::{Serialize as _, Serializer};

    /// # Errors
    /// The serializer failed.
    pub fn serialize<S: Serializer>(value: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        bytes_text(value).serialize(serializer)
    }

    /// # Errors
    /// The value is neither `null` nor base64 text.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        decode(Option::deserialize(deserializer)?)
    }
}

/// `with` for a `[][]byte`.
pub mod byte_slices {
    use super::{byte_slice_texts, optional_byte_slices, Deserializer};
    use serde::{Serialize as _, Serializer};

    /// # Errors
    /// The serializer failed.
    pub fn serialize<S: Serializer>(value: &[Vec<u8>], serializer: S) -> Result<S::Ok, S::Error> {
        byte_slice_texts(value).serialize(serializer)
    }

    /// # Errors
    /// As [`optional_byte_slices`].
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Vec<u8>>, D::Error> {
        optional_byte_slices(deserializer).map(Option::unwrap_or_default)
    }
}
