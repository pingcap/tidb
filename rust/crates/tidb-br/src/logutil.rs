// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `br/pkg/logutil`: the log fields of regions, peers and SST metas.

use tidb_log::{Field, Value};
use tidb_proto::{import_sstpb, metapb};

/// Go `metapb.RegionEpoch.String`, the compact protobuf text.
#[must_use]
pub fn region_epoch_text(epoch: Option<&metapb::RegionEpoch>) -> String {
    let Some(epoch) = epoch else { return "<nil>".to_owned() };
    let mut text = String::new();
    for (name, value) in [("conf_ver", epoch.conf_ver), ("version", epoch.version)] {
        if value != 0 {
            text.push_str(&format!("{name}:{value} "));
        }
    }
    text
}

/// Go `metapb.Peer.String`, the compact protobuf text.
#[must_use]
pub fn peer_text(peer: Option<&metapb::Peer>) -> String {
    let Some(peer) = peer else { return "<nil>".to_owned() };
    let mut text = String::new();
    for (name, value) in [("id", peer.id), ("store_id", peer.store_id)] {
        if value != 0 {
            text.push_str(&format!("{name}:{value} "));
        }
    }
    if peer.role != 0 {
        text.push_str(&format!("role:{} ", peer.role().as_str_name()));
    }
    if peer.is_witness {
        text.push_str("is_witness:true ");
    }
    text
}

/// Go `Key`: a key, redacted when redaction is on.
#[must_use]
pub fn key(field_key: &'static str, key: &[u8]) -> Field {
    Field::string(field_key, &*tidb_redact::key(key))
}

/// Go `Region`.
#[must_use]
pub fn region(region: &metapb::Region) -> Field {
    let peers: Vec<_> = region.peers.iter().map(|peer| peer_text(Some(peer))).collect();
    Field::new(
        "region",
        Value::Object(vec![
            Field::new("ID", Value::U64(region.id)),
            key("startKey", &region.start_key),
            key("endKey", &region.end_key),
            Field::string("epoch", region_epoch_text(region.region_epoch.as_ref())),
            Field::string("peers", peers.join(",")),
        ]),
    )
}

/// Go `Leader`.
#[must_use]
pub fn leader(peer: Option<&metapb::Peer>) -> Field {
    Field::string("leader", peer_text(peer))
}

/// Go `zapSSTMetaMarshaler`.
fn sst_meta_object(meta: &import_sstpb::SstMeta) -> Value {
    let range = meta.range.clone().unwrap_or_default();
    let uuid = uuid::Uuid::from_slice(&meta.uuid)
        .map_or_else(|_| format!("invalid UUID {}", hex::encode(&meta.uuid)), |uuid| uuid.to_string());
    Value::Object(vec![
        Field::string("CF", &meta.cf_name),
        Field::new("endKeyExclusive", Value::Bool(meta.end_key_exclusive)),
        Field::new("CRC32", Value::U64(meta.crc32.into())),
        Field::new("length", Value::U64(meta.length)),
        Field::new("regionID", Value::U64(meta.region_id)),
        Field::string("regionEpoch", region_epoch_text(meta.region_epoch.as_ref())),
        key("startKey", &range.start),
        key("endKey", &range.end),
        Field::string("UUID", uuid),
    ])
}

/// Go `SSTMeta`.
#[must_use]
pub fn sst_meta(meta: &import_sstpb::SstMeta) -> Field {
    Field::new("sstMeta", sst_meta_object(meta))
}

/// Go `SSTMetas`.
#[must_use]
pub fn sst_metas(metas: &[import_sstpb::SstMeta]) -> Field {
    Field::new("sstMetas", Value::Array(metas.iter().map(sst_meta_object).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn same(got: &Field, want: &Field) {
        assert_eq!(format!("{got:?}"), format!("{want:?}"));
    }

    /// Go `TestRegion`.
    #[test]
    fn test_region() {
        let peer = |id, store_id| metapb::Peer { id, store_id, ..Default::default() };
        let logged = region(&metapb::Region {
            id: 1,
            start_key: vec![0, 1],
            end_key: vec![0, 2],
            region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 1 }),
            peers: vec![peer(2, 3), peer(4, 5)],
            ..Default::default()
        });
        let want = Field::new(
            "region",
            Value::Object(vec![
                Field::new("ID", Value::U64(1)),
                Field::string("startKey", "0001"),
                Field::string("endKey", "0002"),
                Field::string("epoch", "conf_ver:1 version:1 "),
                Field::string("peers", "id:2 store_id:3 ,id:4 store_id:5 "),
            ]),
        );
        same(&logged, &want);
        same(&leader(Some(&peer(2, 3))), &Field::string("leader", "id:2 store_id:3 "));
        same(&leader(None), &Field::string("leader", "<nil>"));
    }

    /// Go `TestSSTMeta`.
    #[test]
    fn test_sst_meta() {
        let meta = import_sstpb::SstMeta {
            uuid: b"mock uuid".to_vec(),
            range: Some(import_sstpb::Range { start: vec![0, 1], end: vec![0, 2] }),
            crc32: 0x55_5555,
            length: 1,
            cf_name: "default".into(),
            region_id: 1,
            region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 1 }),
            ..Default::default()
        };
        let want = Field::new(
            "sstMeta",
            Value::Object(vec![
                Field::string("CF", "default"),
                Field::new("endKeyExclusive", Value::Bool(false)),
                Field::new("CRC32", Value::U64(5_592_405)),
                Field::new("length", Value::U64(1)),
                Field::new("regionID", Value::U64(1)),
                Field::string("regionEpoch", "conf_ver:1 version:1 "),
                Field::string("startKey", "0001"),
                Field::string("endKey", "0002"),
                Field::string("UUID", "invalid UUID 6d6f636b2075756964"),
            ]),
        );
        same(&sst_meta(&meta), &want);
    }
}
