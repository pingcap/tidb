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

//! Resource-group request-tag encoding from `pkg/kv/kv.go`.

use std::sync::OnceLock;

use tidb_resourcegrouptag::{
    get_first_key_from_request, get_resource_group_label_by_key, FirstKeyRequest,
};

/// Go `kv.DecodeTableIDFunc`, which `tablecodec`'s `init` installs
/// (`tidb_tablecodec::init`); unset, a key's table ID is 0, as Go's
/// `kv.decodeTableID` returns for a nil function.
static DECODE_TABLE_ID_FUNC: OnceLock<fn(&[u8]) -> i64> = OnceLock::new();

/// A resource group's name as a setting keeps it: the default group
/// (nearly every statement's) is static text, not a copy per statement.
#[must_use]
pub fn resource_group_name_cow(name: &str) -> std::borrow::Cow<'static, str> {
    match name {
        "default" => std::borrow::Cow::Borrowed("default"),
        name => std::borrow::Cow::Owned(name.to_owned()),
    }
}

/// Go's assignment `kv.DecodeTableIDFunc = ...`; the first installation wins.
pub fn set_decode_table_id_func(decoder: fn(&[u8]) -> i64) {
    let _ = DECODE_TABLE_ID_FUNC.set(decoder);
}

/// Go `kv.decodeTableID`.
fn decode_table_id(key: &[u8]) -> i64 {
    DECODE_TABLE_ID_FUNC.get().map_or(0, |decoder| decoder(key))
}

/// Request mutation consumed by the resource-group tagger.
pub trait ResourceGroupTaggedRequest: FirstKeyRequest {
    /// Replaces the encoded resource-group tag.
    fn set_resource_group_tag(&mut self, tag: Vec<u8>);
}

/// Builds the wire-compatible `tipb.ResourceGroupTag` carried by a KV request.
///
/// `table_id` is always present on the wire, including the default zero, which
/// matches the Go protobuf's non-nullable field.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResourceGroupTagBuilder {
    sql_digest: DigestBytes,
    plan_digest: DigestBytes,
    keyspace_name: Option<Vec<u8>>,
    table_id: i64,
}

/// A digest's raw bytes, kept inline: a builder is made for every tagged
/// request, and a digest (a SHA-256) fits. Empty means unset.
#[derive(Clone, Debug, Eq, PartialEq)]
enum DigestBytes {
    Inline { len: u8, bytes: [u8; 64] },
    Heap(Vec<u8>),
}

impl Default for DigestBytes {
    fn default() -> Self {
        Self::Inline { len: 0, bytes: [0; 64] }
    }
}

impl DigestBytes {
    fn new(digest: &[u8]) -> Self {
        match u8::try_from(digest.len()) {
            Ok(len) if digest.len() <= 64 => {
                let mut bytes = [0; 64];
                bytes[..digest.len()].copy_from_slice(digest);
                Self::Inline { len, bytes }
            }
            _ => Self::Heap(digest.to_owned()),
        }
    }

    fn get(&self) -> Option<&[u8]> {
        let bytes = match self {
            Self::Inline { len, bytes } => &bytes[..usize::from(*len)],
            Self::Heap(bytes) => bytes,
        };
        (!bytes.is_empty()).then_some(bytes)
    }
}

impl ResourceGroupTagBuilder {
    /// Creates a builder with an optional keyspace name.
    #[must_use]
    pub fn new(keyspace_name: Option<&[u8]>) -> Self {
        Self {
            keyspace_name: keyspace_name
                .filter(|name| !name.is_empty())
                .map(ToOwned::to_owned),
            ..Self::default()
        }
    }

    /// Sets the raw SQL digest bytes, clearing the field for an empty digest.
    pub fn set_sql_digest(&mut self, digest: &[u8]) -> &mut Self {
        self.sql_digest = DigestBytes::new(digest);
        self
    }

    /// Sets the raw physical-plan digest bytes, clearing the field when empty.
    pub fn set_plan_digest(&mut self, digest: &[u8]) -> &mut Self {
        self.plan_digest = DigestBytes::new(digest);
        self
    }

    /// Sets the table ID explicitly when a caller has a decoded table ID.
    pub fn set_table_id(&mut self, table_id: i64) -> &mut Self {
        self.table_id = table_id;
        self
    }

    /// Encodes a resource-group tag using the first request key, if available.
    ///
    /// A non-empty key produces a label even when its prefix is unknown, as in
    /// `resourcegrouptag.GetResourceGroupLabelByKey`. Legacy table keys also
    /// replace the default table ID with the decoded key ID.
    #[must_use]
    pub fn encode_tag_with_key(&self, key: &[u8]) -> Vec<u8> {
        let label = (!key.is_empty()).then(|| get_resource_group_label_by_key(key) as i32);
        let table_id = if key.is_empty() {
            self.table_id
        } else {
            decode_table_id(key)
        };
        // `tipb.ResourceGroupTag`'s encoding, written from the builder's
        // fields into one buffer: the same bytes as building the message and
        // encoding it, without copying the digests into it first.
        use prost::encoding::{encode_key, encode_varint, encoded_len_varint, int32, int64, WireType};
        let bytes_field_len = |tag: u32, value: Option<&[u8]>| {
            value.map_or(0, |value| prost::encoding::key_len(tag) + encoded_len_varint(value.len() as u64) + value.len())
        };
        let (sql_digest, plan_digest) = (self.sql_digest.get(), self.plan_digest.get());
        let keyspace_name = self.keyspace_name.as_deref();
        let len = bytes_field_len(1, sql_digest)
            + bytes_field_len(2, plan_digest)
            + label.map_or(0, |label| int32::encoded_len(3, &label))
            + int64::encoded_len(4, &table_id)
            + bytes_field_len(5, keyspace_name);
        let mut buf = Vec::with_capacity(len);
        let put_bytes = |tag: u32, value: Option<&[u8]>, buf: &mut Vec<u8>| {
            if let Some(value) = value {
                encode_key(tag, WireType::LengthDelimited, buf);
                encode_varint(value.len() as u64, buf);
                buf.extend_from_slice(value);
            }
        };
        put_bytes(1, sql_digest, &mut buf);
        put_bytes(2, plan_digest, &mut buf);
        if let Some(label) = label {
            int32::encode(3, &label, &mut buf);
        }
        int64::encode(4, &table_id, &mut buf);
        put_bytes(5, keyspace_name, &mut buf);
        buf
    }

    /// Builds and attaches a tag to a request.
    pub fn build<R: ResourceGroupTaggedRequest + ?Sized>(&self, request: Option<&mut R>) {
        let Some(request) = request else {
            return;
        };
        let encoded = self.encode_tag_with_key(get_first_key_from_request(Some(&*request)));
        if !encoded.is_empty() {
            request.set_resource_group_tag(encoded);
        }
    }
}

/// A request of the node's client-rust store as Go's `*tikvrpc.Request` is
/// seen by `ResourceGroupTagBuilder.Build`: Go `BuildProtoTagger` hands the
/// builder each request client-go sends, so a transaction's tagger reaches
/// the client-rust request it decorates through this view.
pub struct ClientRequest<'a>(pub &'a mut dyn tikv_client::tikv::Request);

impl FirstKeyRequest for ClientRequest<'_> {
    /// Go `resourcegrouptag.GetFirstKeyFromRequest` over client-rust's
    /// request types.
    fn first_key(&self) -> &[u8] {
        use tikv_client::proto::{coprocessor, kvrpcpb};
        let request = self.0.as_any();
        if let Some(request) = request.downcast_ref::<kvrpcpb::GetRequest>() {
            &request.key
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            request.keys.first().map_or(&[], Vec::as_slice)
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::ScanRequest>() {
            &request.start_key
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::PrewriteRequest>() {
            request
                .mutations
                .first()
                .map_or(&[], |mutation| &mutation.key)
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::CommitRequest>() {
            request.keys.first().map_or(&[], Vec::as_slice)
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
            request.keys.first().map_or(&[], Vec::as_slice)
        } else if let Some(request) = request.downcast_ref::<coprocessor::Request>() {
            request.ranges.first().map_or(&[], |range| &range.start)
        } else if let Some(request) = request.downcast_ref::<coprocessor::BatchRequest>() {
            request
                .regions
                .first()
                .and_then(|region| region.ranges.first())
                .map_or(&[], |range| &range.start)
        } else if let Some(request) = request.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
            request
                .mutations
                .first()
                .map_or(&[], |mutation| &mutation.key)
        } else {
            &[]
        }
    }
}

impl ResourceGroupTaggedRequest for ClientRequest<'_> {
    fn set_resource_group_tag(&mut self, tag: Vec<u8>) {
        self.0.set_resource_group_tag(tag);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use tidb_proto::ResourceGroupTag;

    /// The direct encoding is the message's encoding, field for field.
    #[test]
    fn the_tag_encodes_as_the_message_does() {
        let row_key = {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(42_i64 as u64 ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key.extend_from_slice(&7_u64.to_be_bytes());
            key
        };
        let long_digest = vec![7_u8; 70];
        for sql_digest in [&[][..], &[1_u8; 32][..], &long_digest[..]] {
            for plan_digest in [&[][..], &[2_u8; 32][..]] {
                for keyspace in [None, Some(&b"ks1"[..])] {
                    for key in [&[][..], &row_key[..], &b"zz"[..]] {
                        for table_id in [0, -5, 1 << 40] {
                            let mut builder = ResourceGroupTagBuilder::new(keyspace);
                            builder.set_sql_digest(sql_digest).set_plan_digest(plan_digest).set_table_id(table_id);
                            let expected = ResourceGroupTag {
                                sql_digest: (!sql_digest.is_empty()).then(|| sql_digest.to_vec()),
                                plan_digest: (!plan_digest.is_empty()).then(|| plan_digest.to_vec()),
                                label: (!key.is_empty()).then(|| get_resource_group_label_by_key(key) as i32),
                                table_id: Some(if key.is_empty() { table_id } else { decode_table_id(key) }),
                                keyspace_name: keyspace.map(<[u8]>::to_vec),
                            }
                            .encode_to_vec();
                            assert_eq!(builder.encode_tag_with_key(key), expected, "{sql_digest:?} {plan_digest:?} {keyspace:?} {key:?} {table_id}");
                        }
                    }
                }
            }
        }
    }
}
