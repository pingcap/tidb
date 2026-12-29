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

//! Bucket keys between the region cache and a keyspace (multi-keyspace branch).

use tikv_client::PdClient as _;
use tikv_client::proto::keyspacepb;

use super::NativeCopStore as _;

/// A batched task's `BucketVersionNotMatch` carries logical keys. The
/// region cache must hand the same ones back, with or without a keyspace:
/// cached without the keyspace's prefix, they were dropped on the next
/// read, and the region's tasks no longer split at its buckets.
#[test]
fn buckets_of_a_version_mismatch_come_back_from_the_cache() {
    let meta = keyspacepb::KeyspaceMeta {
        name: "tenant".into(),
        keyspace: Some(keyspacepb::keyspace_meta::Keyspace::Id(42)),
        state: keyspacepb::KeyspaceState::Enabled as i32,
        ..Default::default()
    };
    for config in [tikv_client::Config::default(), tikv_client::Config::default().with_keyspace("tenant")] {
        let (rpc, pd, cluster) = tidb_unistore::mock::new(vec![meta.clone()]).unwrap();
        tidb_unistore::cluster::bootstrap_with_single_store(&cluster);
        let store = tidb_unistore::mock::new_test_tikv_store(&rpc, pd, config).unwrap();
        let key = store.store().keyspace().encode_key(b"m").into();
        let client = store.store().pd_client();
        let located = store.block_on_client(async move { client.region_for_key(&key).await }).unwrap();
        let epoch = located.region.region_epoch.clone().unwrap();
        let region = (located.region.id, epoch.conf_ver, epoch.version);

        let keys = vec![Vec::new(), b"g".to_vec(), b"q".to_vec(), Vec::new()];
        store.on_bucket_version_not_match(region, 99, keys.clone());

        let buckets = store.cached_region(region).unwrap().buckets.clone().unwrap();
        assert_eq!((buckets.version, buckets.keys), (99, keys), "keyspace {:?}", store.get_keyspace());
    }
}
