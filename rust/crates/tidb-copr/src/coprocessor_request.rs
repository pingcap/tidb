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

//! Source-shaped serialization of the pre-region TiKV coprocessor request.
//!
//! Go creates `coprocessor.Request` in
//! `pkg/store/copr/coprocessor.go:1745-1757` from the already-built
//! `kv.Request`. This leaf owns only that protobuf projection: it preserves
//! the raw DAG/analyze/checksum payload and ordered key-range bytes, while
//! leaving Context, batch tasks, region routing, and RPC ownership explicit.

use tidb_kv::KvRequestMetadata;
use tidb_proto::CoprocessorRequest;
use tikv_client::request::Keyspace;

use crate::key_ranges::KeyRanges;

/// The `coprocessor.Request` of one task, as Go's `handleTaskOnce` fills it.
///
/// The ranges stay the task's own until the request is sent, when the
/// store's keyspace is known, so that they are written once.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CopRequest {
    /// Every field but `ranges`, and with the batched tasks' ranges as the
    /// statement knows them.
    pub pb: CoprocessorRequest,
    /// The ranges of the task.
    pub ranges: KeyRanges,
}

impl CopRequest {
    /// A task's request with what the statement's `kv.Request` says.
    #[must_use]
    pub fn from_metadata(metadata: &KvRequestMetadata, ranges: KeyRanges) -> Self {
        Self {
            pb: CoprocessorRequest {
                tp: metadata.request_type.raw(),
                data: metadata.data.clone().unwrap_or_default(),
                start_ts: metadata.start_ts,
                schema_ver: metadata.schema_version,
                connection_id: metadata.connection_id,
                connection_alias: metadata.connection_alias.clone(),
                max_keys_read: metadata.max_keys_read,
                paging_size_bytes: metadata.paging.size_bytes,
                allow_batch_task_data_merge: metadata.allow_batch_task_data_merge,
                execute_batch_tasks_serially: metadata.execute_batch_tasks_serially,
                ..Default::default()
            },
            ranges,
        }
    }

    /// The whole message, for a store without a keyspace.
    #[must_use]
    pub fn into_pb(self) -> CoprocessorRequest {
        CoprocessorRequest { ranges: self.ranges.to_pb_ranges(), ..self.pb }
    }

    /// The whole message with the keys as `keyspace`'s store knows them.
    #[must_use]
    pub fn into_pb_for_keyspace(self, keyspace: Keyspace) -> CoprocessorRequest {
        let Some(codec) = keyspace.txn_codec() else {
            return self.into_pb();
        };
        CoprocessorRequest {
            ranges: self.ranges.to_api_v2_pb_ranges(&codec),
            tasks: codec.encode_cop_store_batch_tasks(&self.pb.tasks),
            ..self.pb
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use tidb_kv::KeyRange;
    use tidb_proto::{CoprocessorKeyRange, StoreBatchTask};

    #[test]
    fn prepared_keyspace_request_matches_typed_request_encoding() {
        let ranges: KeyRanges = vec![
            KeyRange::new(b"".as_slice().into(), b"a\0".as_slice().into()),
            KeyRange::new(b"b\xff".as_slice().into(), b"".as_slice().into()),
        ]
        .into();
        let request = CopRequest {
            pb: CoprocessorRequest {
                tasks: vec![
                    StoreBatchTask {
                        region_id: 17,
                        task_id: 3,
                        buckets_version: 5,
                        ranges: ranges.to_pb_ranges(),
                        versioned_ranges: vec![tidb_proto::CoprocessorVersionedKeyRange {
                            range: Some(CoprocessorKeyRange {
                                start: prost::bytes::Bytes::from_static(b"point"),
                                end: prost::bytes::Bytes::from_static(b"point\0"),
                            }),
                            read_ts: 21,
                        }],
                        ..Default::default()
                    },
                    StoreBatchTask {
                        task_id: 4,
                        ranges: ranges.slice(1, 2).to_pb_ranges(),
                        ..Default::default()
                    },
                ],
                data: prost::bytes::Bytes::from_static(b"dag"),
                start_ts: 45,
                paging_size: 256,
                ..Default::default()
            },
            ranges,
        };
        let logical = request.clone().into_pb();
        for keyspace_id in [0, 57, 0xff_ffff] {
            let codec = Keyspace::try_enable(keyspace_id).unwrap().txn_codec().unwrap();
            let projected = request.clone()
                .into_pb_for_keyspace(Keyspace::Enable { keyspace_id });
            let expected = codec.encode_owned_coprocessor_request(logical.clone());
            assert_eq!(projected.encode_to_vec(), expected.encode_to_vec());
            assert_eq!(projected.ranges[1].end.as_ref(), codec.end_key());
            assert_eq!(projected.clone(), projected);
        }
        for keyspace in [Keyspace::Disable, Keyspace::V1Ttl, Keyspace::ApiV2NoPrefix] {
            assert_eq!(request.clone().into_pb_for_keyspace(keyspace), logical);
        }
    }

    #[test]
    fn native_ranges_share_one_buffer_and_keep_empty_boundaries() {
        let request = CopRequest {
            pb: CoprocessorRequest {
                ..Default::default()
            },
            ranges: vec![
                KeyRange::new(b"".as_slice().into(), b"a\0".as_slice().into()),
                KeyRange::new(b"b\xff".as_slice().into(), b"".as_slice().into()),
            ].into(),
        };
        let native = request.into_pb();
        assert!(native.ranges[0].start.is_empty());
        assert!(native.ranges[1].end.is_empty());
        assert_eq!(native.ranges[0].end.as_ref(), b"a\0");
        assert_eq!(native.ranges[1].start.as_ref(), b"b\xff");
        assert_eq!(
            native.ranges[0].end.as_ptr().addr() + native.ranges[0].end.len(),
            native.ranges[1].start.as_ptr().addr(),
        );
        let cloned = native.clone();
        assert_eq!(cloned.ranges[0].end.as_ptr(), native.ranges[0].end.as_ptr());
        assert_eq!(cloned.ranges[1].start.as_ptr(), native.ranges[1].start.as_ptr());
    }
}
