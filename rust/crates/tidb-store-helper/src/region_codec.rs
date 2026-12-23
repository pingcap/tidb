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

//! Go `Store.GetCodec()` as the helper uses it: how PD names the store's
//! keys. On a next-generation store PD's region keys carry the keyspace.

use tidb_kv::region_map::RegionStore;
use tikv_client::request::{ApiV1Codec, ApiV2Codec, KeyMode, Keyspace};

/// The codec of a store's region keys; the default is an API-V1 store's.
#[derive(Clone, Debug, Default)]
pub struct RegionCodec(Option<ApiV2Codec>);

impl RegionCodec {
    /// `store`'s codec.
    ///
    /// # Errors
    /// The store's keyspace ID is out of range.
    pub fn of(store: &dyn RegionStore) -> Result<Self, String> {
        match store.keyspace() {
            Keyspace::Enable { keyspace_id } => Self::of_keyspace(keyspace_id),
            _ => Ok(Self(None)),
        }
    }

    /// The codec of the store of keyspace `keyspace_id`.
    ///
    /// # Errors
    /// The ID is out of range.
    pub fn of_keyspace(keyspace_id: u32) -> Result<Self, String> {
        ApiV2Codec::new(KeyMode::Txn, keyspace_id).map(|codec| Self(Some(codec))).map_err(|error| error.to_string())
    }

    /// Whether the store's keys carry a keyspace.
    #[must_use]
    pub fn has_keyspace(&self) -> bool {
        self.0.is_some()
    }

    /// Go `Codec.EncodeRegionRange`.
    #[must_use]
    pub fn encode_region_range(&self, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
        match &self.0 {
            Some(codec) => codec.encode_region_range(start, end),
            None => ApiV1Codec::new(KeyMode::Txn).encode_region_range(start, end),
        }
    }

    /// The range `[start, end)` as PD's region infos print keys.
    #[must_use]
    pub fn printed_region_range(&self, start: &[u8], end: &[u8]) -> (String, String) {
        let (start, end) = self.encode_region_range(start, end);
        (crate::bytes_key_to_hex(&start), crate::bytes_key_to_hex(&end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A keyspace's whole range is its own, not the cluster's, and the same
    /// table has another range in another keyspace.
    #[test]
    fn a_keyspaces_ranges_stay_inside_it() {
        let (a, b) = (RegionCodec::of_keyspace(1).unwrap(), RegionCodec::of_keyspace(2).unwrap());
        let (whole_a, whole_b) = (a.encode_region_range(&[], &[]), b.encode_region_range(&[], &[]));
        let cluster = RegionCodec::default().encode_region_range(&[], &[]);
        assert!(cluster.0 < whole_a.0 && cluster.1.is_empty());
        assert!(whole_a.0 < whole_a.1 && whole_a.1 <= whole_b.0 && whole_b.0 < whole_b.1);
        let table_a = a.encode_region_range(b"t1", b"t2");
        assert!(whole_a.0 < table_a.0 && table_a.1 < whole_a.1);
        assert_ne!(table_a, b.encode_region_range(b"t1", b"t2"));
    }
}
