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

use std::sync::{atomic::AtomicU64, Arc};

use super::*;
use tidb_kv::{KeyRange, PartitionedKeyRanges, GLOBAL_REPLICA_SCOPE};
use tidb_kv::CancelHandle;
use tidb_placement::DC_LABEL_KEY;

/// The request `RequestBuilder` builds from `context` alone.
fn request_from_context(context: &DistSQLContext) -> tidb_kv::KvRequestMetadata {
    RequestBuilder::new().set_from_session_vars(context, None).build().unwrap()
}

#[test]
fn test_query_cop_store_limiter_projects_into_the_request() {
    let limiter = tidb_kv::new_query_cop_store_limiter(3).expect("positive limit");
    let mut context = DistSQLContext::default();
    context.query_cop_store_limiter = Some(Arc::clone(&limiter));

    let request = request_from_context(&context);
    let request_limiter = request
        .query_cop_store_limiter
        .as_ref()
        .expect("KV request carries query limiter");
    assert_eq!(request_limiter.capacity(), 3);
    assert!(Arc::ptr_eq(request_limiter, &limiter));
}

/// The scope's context sees a cancel made before it was taken.
#[test]
fn test_cancel_handle_cancel_before_context_acquisition() {
    let cancel = CancelHandle::default();

    cancel.cancel();
    let first = cancel.context();
    let second = cancel.context();

    assert!(cancel.is_cancelled());
    assert_eq!(first.err(), Some(tidb_gocontext::CtxError::Canceled));
    assert_eq!(second.err(), Some(tidb_gocontext::CtxError::Canceled));
}

/// Contexts taken before the cancel see it too.
#[test]
fn test_cancel_handle_cancel_after_context_acquisition() {
    let cancel = CancelHandle::default();
    let first = cancel.context();
    let second = cancel.context();

    assert!(first.err().is_none());
    cancel.cancel();
    assert!(cancel.is_cancelled());
    assert_eq!(first.err(), Some(tidb_gocontext::CtxError::Canceled));
    assert_eq!(second.err(), Some(tidb_gocontext::CtxError::Canceled));
}

#[test]
fn test_request_builder_maps_session_settings_without_transport() {
    let mut context = DistSQLContext::default();
    context.dist_sql_concurrency = 15;
    context.in_restricted_sql = true;
    context.replica_read = ReplicaReadType::Follower;
    context.task_id = 19;
    context.priority = Priority::Low;
    context.paging = tidb_kv::Paging {
        enabled: false,
        min_size: 128,
        max_size: 50_000,
        size_bytes: 4 * 1024 * 1024,
    };
    context.request_source_type = "internal".into();
    context.explicit_request_source_type = "client".to_owned();
    context.store_batch_size = 32;
    context.resource_group_name = "olap".to_owned();
    context.load_based_replica_read_threshold_ns = 7;
    context.tikv_client_read_timeout_ms = 100;
    context.max_execution_time_ms = 250;
    context.max_keys_read = 1_000;
    let counter = Arc::new(AtomicU64::new(3));

    let metadata = RequestBuilder::new().set_from_session_vars(&context, Some(Arc::clone(&counter))).build().unwrap();
    assert_eq!(metadata.concurrency, 15);
    assert_eq!(metadata.isolation_level, IsolationLevel::Snapshot);
    assert_eq!(metadata.priority, tidb_kv::Priority::Low);
    assert_eq!(metadata.replica_read, ReplicaReadType::Follower);
    assert!(!metadata.paging.enabled);
    assert_eq!(metadata.paging.size_bytes, 4 * 1024 * 1024);
    assert_eq!(metadata.task_id, 19);
    assert!(metadata.request_source.internal);
    assert_eq!(metadata.request_source.source_type, "internal");
    assert_eq!(metadata.request_source.explicit_source_type, "client");
    assert_eq!(metadata.store_batch_size, 32);
    assert_eq!(metadata.resource_group_name, "olap");
    assert_eq!(metadata.store_busy_threshold_ns, 7);
    assert_eq!(metadata.tikv_client_read_timeout_ms, 100);
    assert_eq!(metadata.max_execution_time_ms, 250);
    assert_eq!(metadata.max_keys_read, 1_000);
    assert!(Arc::ptr_eq(metadata.max_keys_read_counter.as_ref().unwrap(), &counter));
}

#[test]
fn test_request_builder_preserves_go_priority_and_isolation_precedence() {
    for (priority, expected) in [
        (Priority::None, tidb_kv::Priority::Normal),
        (Priority::Delayed, tidb_kv::Priority::Normal),
        (Priority::Low, tidb_kv::Priority::Low),
        (Priority::High, tidb_kv::Priority::High),
    ] {
        let mut context = DistSQLContext::default();
        context.priority = priority;
        let metadata = request_from_context(&context);
        assert_eq!(metadata.priority, expected);
    }

    let mut context = DistSQLContext::default();
    context.replica_read = ReplicaReadType::Follower;
    context.rc_check_ts = true;
    let metadata = request_from_context(&context);
    assert_eq!(metadata.isolation_level, IsolationLevel::RcCheckTs);
    assert_eq!(metadata.replica_read, ReplicaReadType::Leader);

    context.weak_consistency = true;
    context.replica_read = ReplicaReadType::Follower;
    let metadata = request_from_context(&context);
    assert_eq!(metadata.isolation_level, IsolationLevel::ReadCommitted);
    assert_eq!(metadata.replica_read, ReplicaReadType::Follower);
}

#[test]
fn test_request_builder_clamps_explicit_concurrency() {
    let mut context = DistSQLContext::default();
    context.dist_sql_concurrency = 15;

    let mut builder = RequestBuilder::new();
    builder.set_concurrency(50).set_from_session_vars(&context, None);
    let metadata = builder.build().unwrap();
    assert_eq!(metadata.concurrency, 15);
}

#[test]
fn test_kv_request_build_initializes_defaults_and_is_one_use() {
    let mut builder = KvRequestBuilder::new();
    let request = builder.build().expect("first build");

    assert_eq!(request.request_type, RequestType::Unknown);
    assert_eq!(request.read_replica_scope, GLOBAL_REPLICA_SCOPE);
    // Go RequestBuilder.Build leaves concurrency unset. Session projection or
    // DAG policy owns any non-zero value; Build must not invent a default.
    assert_eq!(request.concurrency, 0);
    assert_eq!(
        request
            .key_ranges
            .as_ref()
            .map(|ranges| ranges.partition_count()),
        Some(1)
    );
    assert!(request
        .key_ranges
        .as_ref()
        .is_some_and(|ranges| ranges.is_non_partitioned()));
    assert_eq!(request.match_store_labels, Vec::new());
    assert!(matches!(
        builder.build(),
        Err(KvRequestBuildError::AlreadyBuilt)
    ));

    let mut context = DistSQLContext::default();
    context.resource_group_name = "test".to_owned();
    let request = KvRequestBuilder::new().set_from_session_vars(&context, None)
        .build()
        .expect("context build");
    assert_eq!(request.resource_group_name, "test");
}

#[test]
fn test_kv_request_build_closest_scope_and_range_metadata() {
    let mut builder = KvRequestBuilder::new();
    builder
        .set_replica_read(ReplicaReadType::Closest)
        .set_read_replica_scope("az-a")
        .set_key_ranges(PartitionedKeyRanges::new_partitioned(vec![vec![
            KeyRange {
                start_key: vec![1].into(),
                end_key: vec![2].into(),
            },
        ]]));

    let request = builder.build().expect("closest build");
    assert_eq!(request.read_replica_scope, "az-a");
    assert_eq!(
        request.match_store_labels,
        vec![StoreLabel {
            key: DC_LABEL_KEY.to_owned(),
            value: "az-a".to_owned(),
        }]
    );
    assert_eq!(request.key_ranges.as_ref().unwrap().partition_count(), 1);
    assert!(!request.key_ranges.as_ref().unwrap().is_non_partitioned());
}

#[test]
fn test_kv_request_reuses_shared_range_envelope_and_hints() {
    let ranges = Arc::new(PartitionedKeyRanges::new_non_partitioned_with_hints(
        vec![KeyRange::new(vec![1].into(), vec![2].into())],
        vec![3],
    ));
    let mut builder = KvRequestBuilder::new();
    builder.set_key_ranges(Arc::clone(&ranges));

    let request = builder.build().expect("request with shared ranges");
    let request_ranges = request.key_ranges.as_ref().unwrap();
    assert!(Arc::ptr_eq(&ranges, request_ranges));
    assert_eq!(request_ranges.row_count_hints(), &[vec![3]]);
}

