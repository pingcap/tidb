// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! What a keyspace adds to the TiFlash requests of
//! [`tiflash_manager`](crate::tiflash_manager): PD keeps a table's TiFlash
//! rule as `keyspace-<keyspace ID>-table-<table ID>-r` over the keyspace's
//! own key range (Go `encodeRule`), and TiFlash and TiKV are asked about a
//! table of the keyspace (`rust/docs/design/2026-11-24-multi-keyspace-server.md`
//! §6.2). Without a codec -- an API-V1 store -- nothing changes.

use tikv_client::{pd_http, request::ApiV2Codec};

use crate::tiflash_manager::{make_rule_id, tiflash_region_range};

/// Go `codec.GetKeyspaceID()`: the null keyspace of an API-V1 store.
#[must_use]
pub fn keyspace_id(codec: Option<&ApiV2Codec>) -> u32 {
    codec.map_or(tikv_client::tikv::NULLSPACE_ID, ApiV2Codec::keyspace_id)
}

/// Go `encodeRuleID` over `MakeRuleID(table_id)`.
#[must_use]
pub fn rule_id(codec: Option<&ApiV2Codec>, table_id: i64) -> String {
    encode_rule_id(codec, &make_rule_id(table_id))
}

fn encode_rule_id(codec: Option<&ApiV2Codec>, rule_id: &str) -> String {
    match codec {
        Some(codec) => format!("keyspace-{}-{rule_id}", codec.keyspace_id()),
        None => rule_id.to_owned(),
    }
}

/// Go `encodeRule`: `rule` as PD keeps it for the keyspace of `codec`. The
/// keys stay raw: the rule's JSON encodes them.
#[must_use]
pub fn encode_rule(codec: Option<&ApiV2Codec>, rule: &pd_http::Rule) -> pd_http::Rule {
    let mut rule = rule.clone();
    if let Some(codec) = codec {
        (rule.start_key, rule.end_key) = codec.encode_range(&rule.start_key, &rule.end_key);
        // The clone filled these from the keys it had, and the JSON prefers them.
        rule.start_key_hex.clear();
        rule.end_key_hex.clear();
        rule.id = encode_rule_id(Some(codec), &rule.id);
    }
    rule
}

/// The record range of `table_id` as PD's region APIs take it: Go
/// `codec.EncodeRegionRange`.
#[must_use]
pub fn region_range(codec: Option<&ApiV2Codec>, table_id: i64) -> (Vec<u8>, Vec<u8>) {
    match codec {
        Some(codec) => codec.encode_region_range(
            &tidb_tablecodec::table_key::gen_table_record_prefix(table_id),
            &tidb_tablecodec::table_key::encode_table_prefix(table_id + 1),
        ),
        None => tiflash_region_range(tikv_client::request::Keyspace::Disable, table_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{info_syncer::store_codec, tiflash_manager::make_new_rule};

    /// Two keyspaces' rules for the same table ID have their own IDs and
    /// ranges, a delete names the rule its set wrote, and an API-V1 store's
    /// rule is Go's `MakeNewRule` as it is.
    #[test]
    fn each_keyspace_has_its_own_rule_for_a_table_id() {
        let (a, b) = (store_codec(1).unwrap(), store_codec(101).unwrap());
        let of = |codec: Option<&ApiV2Codec>, count| encode_rule(codec, &make_new_rule(100, count, &[]));
        let (rule_a, rule_b) = (of(Some(&a), 2), of(Some(&b), 2));
        assert_eq!(rule_a.id, "keyspace-1-table-100-r");
        assert_eq!(rule_b.id, "keyspace-101-table-100-r");
        assert_eq!(rule_id(Some(&b), 100), rule_b.id);
        assert_eq!(of(Some(&b), 0).id, rule_b.id);
        // `x` and the 3-byte keyspace ID, then the table's own key.
        assert_eq!(rule_a.start_key, [&[b'x', 0, 0, 1], &make_new_rule(100, 2, &[]).start_key[..]].concat());
        assert_eq!(rule_b.start_key[..4], [b'x', 0, 0, 101]);
        assert_eq!(rule_b.end_key[..4], [b'x', 0, 0, 101]);
        assert!(rule_a.end_key < rule_b.start_key, "the keyspaces' ranges overlap");
        assert_eq!(serde_json::to_value(of(None, 2)).unwrap(), serde_json::to_value(make_new_rule(100, 2, &[])).unwrap());
        assert_eq!(rule_id(None, 100), "table-100-r");
    }

    #[test]
    fn each_keyspace_counts_its_own_regions() {
        let (a, b) = (store_codec(1).unwrap(), store_codec(2).unwrap());
        let (start_a, end_a) = region_range(Some(&a), 100);
        let (start_b, end_b) = region_range(Some(&b), 100);
        assert!(start_a < end_a && end_a < start_b && start_b < end_b);
        assert_eq!(region_range(None, 100), tiflash_region_range(tikv_client::request::Keyspace::Disable, 100));
        assert_eq!((keyspace_id(Some(&b)), keyspace_id(None)), (2, tikv_client::tikv::NULLSPACE_ID));
    }

    /// A PD, TiFlash or TiKV that keeps each request it answers, as
    /// `METHOD path body`, until `take`.
    struct Recorder {
        address: String,
        requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl Recorder {
        fn start() -> Self {
            use std::io::{BufRead, Read, Write};
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let recorded = requests.clone();
            // It ends with the test process.
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = std::io::BufReader::new(stream.unwrap());
                    let mut request = String::new();
                    stream.read_line(&mut request).unwrap();
                    let mut length = 0;
                    loop {
                        let mut line = String::new();
                        stream.read_line(&mut line).unwrap();
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).unwrap();
                    let answer = if request.contains("sync-status") {
                        "1\n5 \n"
                    } else if request.contains("columnar_status") {
                        r#"{"ready": 1, "total": 1}"#
                    } else if request.contains("/rule_group/") {
                        r#"{"id": "tiflash", "index": 120}"#
                    } else {
                        r#"{"count": 1}"#
                    };
                    let line = request.trim_end().trim_end_matches(" HTTP/1.1");
                    recorded.lock().unwrap().push(format!("{line} {}", String::from_utf8(body).unwrap()));
                    let answer = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}", answer.len());
                    stream.get_mut().write_all(answer.as_bytes()).unwrap();
                }
            });
            Self { address, requests }
        }

        /// The requests since the last call, without the rule group's.
        fn take(&self) -> Vec<String> {
            let mut requests = std::mem::take(&mut *self.requests.lock().unwrap());
            requests.retain(|request| !request.contains("/rule_group/"));
            requests
        }
    }

    /// Every request of the manager and of the columnar progress names the
    /// keyspace: PD by the rule ID and the keys, TiFlash and TiKV by the
    /// keyspace ID.
    #[test]
    fn each_request_names_its_keyspace() {
        use crate::{info_syncer, tiflash_manager::TiFlashReplicaManagerCtx};
        let server = Recorder::start();
        let client = tidb_kv::driver::tikv_store::new_pd_http_client_with_mock_service_discovery(
            "test",
            &[format!("http://{}", server.address)],
            Vec::new(),
        )
        .unwrap();
        let security = tidb_pd_client::ClusterSecurity::plaintext();
        let syncer = std::sync::Arc::new(info_syncer::InfoSyncer::new(101));
        syncer.init_tiflash_replica_manager(Some(std::sync::Arc::new(
            TiFlashReplicaManagerCtx::new(&client, &security).with_codec(syncer.codec().cloned()),
        )));
        let _entered = info_syncer::enter(syncer);
        let manager = info_syncer::tiflash_replica_manager();
        let one = |requests: Vec<String>, parts: &[&str]| {
            assert_eq!(requests.len(), 1, "{requests:?}");
            assert!(parts.iter().all(|part| requests[0].contains(part)), "{requests:?}: {parts:?}");
        };
        let store = pd_http::StoreInfo {
            store: pd_http::MetaStore { status_address: server.address.clone(), state_name: "Up".to_owned(), ..Default::default() },
            ..Default::default()
        };
        let id = "keyspace-101-table-100-r";
        // `x`, the keyspace ID and `t`, memcomparable, in hex and in a URL.
        let (key, url_key) = ("7800006574800000ff", "x%00%00et%80%00%00%FF");

        manager.set_placement_rule(&make_new_rule(100, 1, &[])).unwrap();
        one(server.take(), &["POST", id, key]);
        manager.set_placement_rule(&make_new_rule(100, 0, &[])).unwrap();
        one(server.take(), &["DELETE", id]);
        info_syncer::delete_tiflash_placement_rules(&[100]).unwrap();
        one(server.take(), &["POST", id, "\"del\""]);
        manager.get_placement_rule(100).unwrap();
        one(server.take(), &["GET", id]);
        manager.post_accelerate_schedule_batch(&[100]).unwrap();
        one(server.take(), &["POST", key]);
        assert_eq!(manager.get_region_count_from_pd(100).unwrap(), 1);
        let requests = server.take();
        assert!(requests[0].to_lowercase().contains(&url_key.to_lowercase()), "{requests:?}");
        manager.sync_tiflash_table_schema(100, std::slice::from_ref(&store)).unwrap();
        one(server.take(), &["/tiflash/sync-schema/keyspace/101/table/100"]);
        assert_eq!(manager.calculate_tiflash_progress(100, 1, std::slice::from_ref(&store)).unwrap(), (1.0, 1.0));
        assert!(server.take().iter().any(|request| request.contains("/tiflash/sync-status/keyspace/101/table/100")));
        assert_eq!(info_syncer::calculate_columnar_progress(100, &[store]).unwrap(), 1.0);
        one(server.take(), &["/kvengine/columnar_status?keyspace_id=101&table_id=100"]);
    }
}
