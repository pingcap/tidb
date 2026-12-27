// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Shared generated TiKV, PD, and ecosystem protocol types.
//!
//! `tikv-client` re-exports this crate as `tikv_client::proto`, so direct
//! consumers and the client always use one Rust type identity.

#![allow(clippy::all)]
#![allow(clippy::doc_lazy_continuation)]
#![allow(clippy::enum_variant_names)]
#![allow(clippy::large_enum_variant)]
#![allow(dead_code)]
#![allow(rustdoc::bare_urls)]

// Tests run on jemalloc, as TiDB's binaries do.
#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

include!("generated/mod.rs");

mod key_range;

impl keyspacepb::KeyspaceMeta {
    /// Go's generated `KeyspaceMeta.GetId()`: 0 when the keyspace is named
    /// by no numeric id.
    #[must_use]
    pub fn get_id(&self) -> u32 {
        match self.keyspace {
            Some(keyspacepb::keyspace_meta::Keyspace::Id(id)) => id,
            _ => 0,
        }
    }
}

/// Pinned descriptor set generated from the same inputs as the Rust modules.
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!("generated/file_descriptor_set.bin");

#[cfg(test)]
mod tests {
    use prost::Message;
    use prost_types::{DescriptorProto, FileDescriptorSet, ServiceDescriptorProto};

    use super::{
        apipb, autoid, cdcpb, db9_coprocessor, externalworkloadpb, keyspace_encryptionpb,
        resource_manager, tsopb, FILE_DESCRIPTOR_SET,
    };

    #[test]
    fn coprocessor_range_boundaries_retain_received_bytes() {
        let wire = prost::bytes::Bytes::from_static(b"\x0a\x01a\x12\x01z");
        let range = super::coprocessor::KeyRange::decode(wire.clone()).unwrap();
        assert_eq!(range.encode_to_vec(), wire);
        assert_eq!(range.start.as_ptr(), wire[2..].as_ptr());
        assert_eq!(range.end.as_ptr(), wire[5..].as_ptr());
    }

    #[test]
    fn coprocessor_request_clones_retain_the_encoded_dag() {
        let wire = prost::bytes::Bytes::from_static(b"\x1a\x04data");
        let request = super::coprocessor::Request::decode(wire.clone()).unwrap();
        let clone = request.clone();
        assert_eq!(request.encode_to_vec(), wire);
        assert_eq!(request.data.as_ptr(), wire[2..].as_ptr());
        assert_eq!(clone.data.as_ptr(), request.data.as_ptr());
    }

    #[test]
    fn go_sharedbytes_fields_retain_the_received_buffer() {
        // Each upstream field has gogoproto.customtype=sharedbytes.SharedBytes.
        // Decoding from an owned Bytes buffer must slice, rather than copy it.
        let wire = prost::bytes::Bytes::from_static(b"\x0a\x04data");
        let original = wire[2..].as_ptr();
        let response = super::coprocessor::Response::decode(wire.clone()).unwrap();
        let batch = super::coprocessor::BatchResponse::decode(wire.clone()).unwrap();
        let task = super::coprocessor::StoreBatchTaskResponse::decode(wire.clone()).unwrap();
        let system = super::kvrpcpb::TiFlashSystemTableResponse::decode(wire.clone()).unwrap();
        assert_eq!(response.encode_to_vec(), wire);
        assert_eq!(batch.encode_to_vec(), wire);
        assert_eq!(task.encode_to_vec(), wire);
        assert_eq!(system.encode_to_vec(), wire);
        assert_eq!(
            [
                response.data.as_ptr() == original,
                batch.data.as_ptr() == original,
                task.data.as_ptr() == original,
                system.data.as_ptr() == original
            ],
            [true; 4],
        );
    }

    #[test]
    fn kv_request_context_keeps_the_optional_resource_penalty_behind_a_pointer() {
        use std::mem::{size_of, size_of_val};

        let absent = super::kvrpcpb::ResourceControlContext::default();
        assert_eq!(
            size_of_val(&absent.penalty),
            size_of::<usize>(),
            "every request context reserved space for an absent consumption report",
        );
        assert!(absent.encode_to_vec().is_empty());

        // resource_control_context.penalty with one read request unit.
        let wire = [0x12, 9, 0x09, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f];
        let present = super::kvrpcpb::ResourceControlContext::decode(wire.as_slice()).unwrap();
        assert_eq!(present.penalty.as_ref().unwrap().r_r_u, 1.0);
        assert_eq!(present.encode_to_vec(), wire);
    }

    fn identity() -> apipb::KeyspaceIdentity {
        apipb::KeyspaceIdentity {
            namespace_id: 1,
            keyspace_id: 2,
        }
    }

    fn descriptor_set() -> FileDescriptorSet {
        FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).unwrap()
    }

    fn message<'a>(descriptors: &'a FileDescriptorSet, full_name: &str) -> &'a DescriptorProto {
        let (package, name) = full_name.rsplit_once('.').unwrap();
        descriptors
            .file
            .iter()
            .filter(|file| file.package.as_deref() == Some(package))
            .flat_map(|file| &file.message_type)
            .find(|message| message.name.as_deref() == Some(name))
            .unwrap()
    }

    fn service<'a>(
        descriptors: &'a FileDescriptorSet,
        full_name: &str,
    ) -> &'a ServiceDescriptorProto {
        let (package, name) = full_name.rsplit_once('.').unwrap();
        descriptors
            .file
            .iter()
            .filter(|file| file.package.as_deref() == Some(package))
            .flat_map(|file| &file.service)
            .find(|service| service.name.as_deref() == Some(name))
            .unwrap()
    }

    #[test]
    fn pinned_generated_keyspace_and_cdc_fields_preserve_wire_tags() {
        let auto_id = autoid::AutoIdRequest {
            keyspace: Some(autoid::auto_id_request::Keyspace::KeyspaceIdentity(
                identity(),
            )),
            ..Default::default()
        };
        assert_eq!(
            auto_id.encode_to_vec(),
            [0x42, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            autoid::AutoIdRequest {
                keyspace: Some(autoid::auto_id_request::Keyspace::KeyspaceId(42)),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x38, 42]
        );
        assert_eq!(
            autoid::RebaseRequest {
                keyspace: Some(autoid::rebase_request::Keyspace::KeyspaceIdentity(
                    identity(),
                )),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x3a, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            tsopb::RequestHeader {
                keyspace: Some(tsopb::request_header::Keyspace::KeyspaceIdentity(
                    identity(),
                )),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x32, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            tsopb::ResponseHeader {
                keyspace: Some(tsopb::response_header::Keyspace::KeyspaceIdentity(
                    identity(),
                )),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x2a, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            tsopb::FindGroupByKeyspaceIdRequest {
                keyspace: Some(
                    tsopb::find_group_by_keyspace_id_request::Keyspace::KeyspaceIdentity(
                        identity(),
                    ),
                ),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x22, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            resource_manager::KeyspaceIdValue {
                keyspace: Some(
                    resource_manager::keyspace_id_value::Keyspace::KeyspaceIdentity(identity()),
                ),
            }
            .encode_to_vec(),
            [0x12, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            cdcpb::ChangeDataRequest {
                scan_priority: cdcpb::ScanPriority::High as i32,
                ..Default::default()
            }
            .encode_to_vec(),
            [0x70, 0x02]
        );

        let descriptors = descriptor_set();
        for (message_name, field_name, number) in [
            ("autoid.AutoIDRequest", "keyspace_identity", 8),
            ("autoid.RebaseRequest", "keyspace_identity", 7),
            ("tsopb.RequestHeader", "keyspace_identity", 6),
            ("tsopb.ResponseHeader", "keyspace_identity", 5),
            ("tsopb.FindGroupByKeyspaceIDRequest", "keyspace_identity", 4),
            ("resource_manager.KeyspaceIDValue", "keyspace_identity", 2),
            ("cdcpb.ChangeDataRequest", "scan_priority", 14),
        ] {
            assert_eq!(
                message(&descriptors, message_name)
                    .field
                    .iter()
                    .find(|field| field.name.as_deref() == Some(field_name))
                    .unwrap()
                    .number,
                Some(number)
            );
        }
    }

    #[test]
    fn pinned_generated_root_includes_every_added_kvproto_family() {
        assert_eq!(
            db9_coprocessor::Db9LimitSpec { limit: 42 }.encode_to_vec(),
            [0x08, 42]
        );
        assert_eq!(
            externalworkloadpb::RequestHeader {
                keyspace: Some(
                    externalworkloadpb::request_header::Keyspace::KeyspaceIdentity(identity()),
                ),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x22, 0x04, 0x08, 0x01, 0x10, 0x02]
        );
        assert_eq!(
            keyspace_encryptionpb::EncryptionMeta {
                keyspace: Some(
                    keyspace_encryptionpb::encryption_meta::Keyspace::KeyspaceIdentity(identity()),
                ),
                ..Default::default()
            }
            .encode_to_vec(),
            [0x32, 0x04, 0x08, 0x01, 0x10, 0x02]
        );

        let descriptors = descriptor_set();
        message(&descriptors, "db9_coprocessor.Db9DagRequest");
        service(
            &descriptors,
            "externalworkloadpb.ExternalWorkloadController",
        );
        service(&descriptors, "routerpb.Router");
    }
}
