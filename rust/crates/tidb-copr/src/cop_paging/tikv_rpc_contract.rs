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

//! The `kvrpcpb.Context` of a coprocessor task's request.

use tidb_kv::{inject_source_stmt, map_replica_read_type, ClientReplicaReadType, KvRequestMetadata, TraceInfo};
use tidb_proto::{KvrpcContext, KvrpcPeer, KvrpcRegionEpoch, KvrpcRequestOrigin, KvrpcResourceControlContext};

use crate::region_task::RegionTaskEnvelope;

/// Go `handleTaskOnce`'s request context, before the sender picks a replica
/// and fills in what it knows.
pub(super) fn build_tikv_unary_context(
    task: &RegionTaskEnvelope,
    metadata: &KvRequestMetadata,
    trace: Option<&TraceInfo>,
    cluster_id: u64,
) -> KvrpcContext {
    // A task that met a lock reads the leader (`DisableStaleReadMeetLock`).
    let stale_read = metadata.is_staleness && !task.meet_lock_fallback;
    let replica_read = !metadata.is_staleness
        && !task.meet_lock_fallback
        && map_replica_read_type(metadata.replica_read.raw()) != ClientReplicaReadType::Leader;

    let resource_group_tag = metadata
        .resource_group_tagger
        .as_ref()
        .map(|tagger| {
            let key = task
                .ranges
                .get(0)
                .map_or(&[][..], |range| range.start_key.as_slice());
            tagger.encode_tag_with_key(key)
        })
        .unwrap_or_default();
    // By calling variable.EnableGlobalResourceControlFunc() and setting global variables,
    // tikv/client-go can sense whether the rg function is enabled
    // But for tiflash, it check if rgName is empty to decide if resource control is enabled or not.
    let rg_name = if metadata.store_type == tidb_kv::StoreType::TiFlash
        && !tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::Relaxed)
    {
        String::new()
    } else {
        metadata.resource_group_name.clone()
    };
    let mut context = KvrpcContext {
        region_id: task.region_id,
        region_epoch: task.region_epoch.map(|epoch| KvrpcRegionEpoch {
            conf_ver: epoch.conf_ver,
            version: epoch.version,
        }),
        peer: task.peer.map(|peer| KvrpcPeer {
            id: peer.id,
            store_id: peer.store_id,
            role: peer.role,
            is_witness: peer.is_witness,
        }),
        priority: metadata.priority.raw() as i32,
        isolation_level: metadata.isolation_level.raw() as i32,
        not_fill_cache: metadata.not_fill_cache,
        record_time_stat: true,
        record_scan_stat: true,
        replica_read,
        task_id: metadata.task_id,
        stale_read,
        resource_group_tag,
        request_source: tikv_client::util::build_request_source(
            metadata.request_source.internal,
            &metadata.request_source.source_type,
            &metadata.request_source.explicit_source_type,
        ),
        busy_threshold_ms: task.store_busy_threshold_ms as u32,
        resource_control_context: Some(KvrpcResourceControlContext {
            resource_group_name: rg_name,
            override_priority: 0,
            ..Default::default()
        }),
        // cmd/tidb-server sets client-go's process default to TiDB, and
        // tikvrpc.NewRequest fills an unknown context from that default before
        // the request is attached. This builder is TiDB-owned, so encode the
        // resulting wire value directly rather than leaking the pre-fill zero.
        request_origin: KvrpcRequestOrigin::TiDb as i32,
        buckets_version: task.buckets_version,
        cluster_id,
        ..KvrpcContext::default()
    };
    inject_source_stmt(&mut context, trace);
    context
}
