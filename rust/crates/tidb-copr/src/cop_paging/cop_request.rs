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

//! What Go `CopClient.BuildCopIterator` settles about a request around the
//! building of its tasks.

use std::sync::OnceLock;

use tidb_kv::{KvRequestMetadata, RequestType, StoreType};

/// Go `CopClient.BuildCopIterator` before the tasks are built: what the
/// request's store and type leave of its paging and store batching.
pub(super) fn build_cop_iterator_request(metadata: &mut KvRequestMetadata) {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/DisablePaging").is_some() {
        metadata.paging.enabled = false;
        metadata.paging.size_bytes = 0;
    }
    let is_dag = metadata.request_type == RequestType::Dag;
    if metadata.store_type == StoreType::TiDb || !is_dag {
        metadata.paging.enabled = false;
    }
    // Byte-budget paging only applies to TiKV DAG requests.
    if metadata.store_type != StoreType::TiKv || !is_dag {
        metadata.paging.size_bytes = 0;
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/checkKeyRangeSortedForPaging").is_some()
        && (metadata.paging.enabled || metadata.paging.size_bytes > 0)
        && !metadata.key_ranges.as_ref().is_none_or(|ranges| ranges.is_fully_sorted())
    {
        tidb_logutil::bg_logger().fatal("distsql request key range not sorted!", &[]);
    }
    if !check_store_batch_copr(metadata) {
        metadata.store_batch_size = 0;
    }
}

/// Go `checkStoreBatchCopr`: whether a request may batch tasks by store.
fn check_store_batch_copr(metadata: &KvRequestMetadata) -> bool {
    // Non-DAG requests have no row-count hints, so batching them needs the
    // caller's explicit acceptance of merged responses.
    if (metadata.request_type != RequestType::Dag && !metadata.allow_batch_task_data_merge)
        || metadata.store_type != StoreType::TiKv
    {
        return false;
    }
    if metadata.replica_read != tidb_kv::ReplicaReadType::Leader || metadata.keep_order {
        return false;
    }
    if metadata.paging.enabled || metadata.paging.size_bytes > 0 {
        return false;
    }
    !(metadata.request_source.internal && !metadata.allow_batch_task_data_merge)
}

/// Go `BuildCopIterator` once the tasks are built, or failed to be: the
/// closest-replica adjuster sees their number.
pub(super) fn adjust_closest_replica_read(metadata: &mut KvRequestMetadata, tasks: usize) {
    static COUNTERS: OnceLock<[tidb_metrics::Counter; 3]> = OnceLock::new();
    let [hit, miss, null] = COUNTERS.get_or_init(|| {
        ["hit", "miss", "null"].map(|kind| tidb_metrics::distsql::COPR_CLOSEST_READ.with_label_values(&[kind]))
    });
    match metadata.closest_replica_read_adjuster.clone() {
        Some(adjuster) if adjuster.adjust(metadata, tasks) => hit.inc(),
        Some(_) => miss.inc(),
        None => null.inc(),
    }
}

/// Refuses the requests that go to another client: Go `CopClient.Send`'s
/// batch and TiDB coprocessors.
pub(super) fn validate_request(metadata: &KvRequestMetadata) -> Result<(), String> {
    if metadata.batch_cop {
        return Err("a batch coprocessor request has a client of its own".to_owned());
    }
    if !matches!(metadata.store_type, StoreType::TiKv | StoreType::TiFlash) {
        return Err(format!("the coprocessor client does not reach {}", metadata.store_type.name()));
    }
    Ok(())
}
