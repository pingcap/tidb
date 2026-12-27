//! Go `br/pkg/utils` `misc_test.go` and `schema_test.go`.

use tidb_proto::backup::File;

use super::*;

/// Go `TestSummaryFiles`.
#[test]
fn summary_files_xor_and_sum() {
    let file = |crc: u64, kvs: u64, bytes: u64| File {
        crc64xor: crc,
        total_kvs: kvs,
        total_bytes: bytes,
        ..Default::default()
    };
    let (crc, kvs, bytes) = summary_files(&[
        file(0xF, 10, 100),
        file(0xF0, 20, 200),
        file(0xF00, 30, 300),
    ]);
    assert_eq!((crc, kvs, bytes), (0xFFF, 60, 600));
}

/// Go `TestIsSysOrTempSysDB`.
#[test]
fn is_sys_or_temp_sys_db_table() {
    for (db, expected) in [
        ("mysql", true),
        ("sys", true),
        ("workload_schema", true),
        ("__TiDB_BR_Temporary_mysql", true),
        ("__TiDB_BR_Temporary_sys", true),
        ("__TiDB_BR_Temporary_workload_schema", true),
        ("test", false),
        ("__TiDB_BR_Temporary_test", false),
    ] {
        assert_eq!(is_sys_or_temp_sys_db(db), expected, "{db}");
    }
}

/// Go `CheckStoreLiveness`: tombstone and a stale heartbeat are refused.
#[test]
fn store_liveness() {
    let mut s = metapb::Store {
        id: 1,
        state: metapb::StoreState::Up as i32,
        ..Default::default()
    };
    check_store_liveness(&s).unwrap();
    s.state = metapb::StoreState::Offline as i32;
    check_store_liveness(&s).unwrap();
    s.state = metapb::StoreState::Tombstone as i32;
    let err = check_store_liveness(&s).unwrap_err().to_string();
    assert!(
        err.starts_with("the store state isn't up, it is Tombstone"),
        "{err}"
    );
    s.state = metapb::StoreState::Up as i32;
    let old = SystemTime::now() - Duration::from_secs(200);
    s.last_heartbeat = old.duration_since(UNIX_EPOCH).unwrap().as_nanos() as i64;
    let err = check_store_liveness(&s).unwrap_err().to_string();
    assert!(
        err.starts_with("the store last heartbeat is too far, at 3m20"),
        "{err}"
    );
}

/// Go `TestIsTypeCompatible`, and types whose default length does not fit an
/// `i32`.
#[test]
fn test_is_type_compatible() {
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
    let tp = FieldType::parser;
    let flagged = |code, flags| tp(code).with_flags(flags);
    let varchar = |charset: &str, collate: &str| {
        tp(FieldTypeCode::Varchar).with_charset_name(charset.to_owned()).with_collation_name(collate.to_owned())
    };
    let elems = |elems: &[&str]| tp(FieldTypeCode::Enum).with_elems(elems.iter().map(|elem| (*elem).to_owned()));
    let (int24, unsigned) = (tp(FieldTypeCode::Int24), flagged(FieldTypeCode::Int24, FieldTypeFlags::UNSIGNED));
    let timestamp = tp(FieldTypeCode::Timestamp);
    let not_null = flagged(FieldTypeCode::Timestamp, FieldTypeFlags::NOT_NULL);
    let blob = tp(FieldTypeCode::Blob);
    let long_blob = tp(FieldTypeCode::LongBlob);
    for (name, src, target, expected) in [
        ("unsigned source", &unsigned, &int24, (false, true)),
        ("unsigned target", &int24, &unsigned, (false, true)),
        ("NOT NULL to nullable", &not_null, &timestamp, (true, true)),
        ("nullable to NOT NULL", &timestamp, &not_null, (false, true)),
        ("both NOT NULL", &not_null, &not_null, (true, true)),
        ("evaluation type", &int24, &tp(FieldTypeCode::Float), (false, true)),
        ("longer integer", &int24, &tp(FieldTypeCode::Tiny), (false, true)),
        (
            "longer string",
            &tp(FieldTypeCode::Varchar).with_flen(100),
            &flagged(FieldTypeCode::Varchar, 99),
            (false, true),
        ),
        (
            "more decimals",
            &tp(FieldTypeCode::NewDecimal).with_decimal(5),
            &tp(FieldTypeCode::NewDecimal).with_decimal(4),
            (false, true),
        ),
        ("more elements", &elems(&["a", "b"]), &elems(&["a"]), (false, true)),
        ("other elements", &elems(&["a", "b"]), &elems(&["a", "c", "d"]), (false, true)),
        ("charset", &varchar("gbk", ""), &varchar("utf8", ""), (false, true)),
        ("collation", &varchar("utf8", "utf8_bin"), &varchar("utf8", "utf8_general_ci"), (true, false)),
        (
            "shorter string",
            &varchar("utf8", "utf8_bin").with_flen(10),
            &varchar("utf8", "utf8_bin").with_flen(11),
            (true, true),
        ),
        ("BLOB to LONGBLOB", &blob, &long_blob, (true, true)),
        ("LONGBLOB to BLOB", &long_blob, &blob, (false, true)),
        ("written LONGBLOB length", &long_blob.clone().with_flen(4_294_967_295), &long_blob, (true, true)),
        ("fewer elements", &elems(&["a", "b"]), &elems(&["a", "b", "c"]), (true, true)),
        ("fewer decimals", &timestamp, &timestamp.clone().with_decimal(3), (true, true)),
    ] {
        assert_eq!(is_type_compatible(src, target), expected, "{name}");
    }
}
