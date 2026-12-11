// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `pkg/meta/masking/codec_test.go`.

use super::*;
use tidb_datatype::{CoreTime, Time, TimeType};

fn text(value: &str) -> Datum {
    Datum::Bytes(value.as_bytes().to_vec())
}

/// Go `TestDecodeMaskingPolicyAuditTimeAcrossTimeZones`: a legal DATETIME
/// inside New York's spring-forward gap decodes as that UTC wall time,
/// whatever the process zone.
#[test]
fn test_decode_masking_policy_audit_time_across_time_zones() {
    let audit = Datum::Time(
        Time::new(
            CoreTime::from_date(2026, 3, 8, 2, 30, 0, 123_456),
            TimeType::DateTime,
            6,
        )
        .unwrap(),
    );
    let row = vec![
        Datum::Int(1),
        text("p"),
        text("test"),
        text("t"),
        Datum::Int(2),
        text("c"),
        Datum::Int(1),
        text("MASK_NULL(c)"),
        text("ENABLED"),
        text("MASK_NULL"),
        text("NONE"),
        audit.clone(),
        audit,
        text("root"),
    ];
    let policy = decode_masking_policy_row(&row).unwrap();
    let expected = chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 3, 8, 2, 30, 0).unwrap()
        + chrono::Duration::microseconds(123_456);
    assert_eq!(policy.created_at, expected.fixed_offset());
    assert_eq!(policy.updated_at, expected.fixed_offset());
    assert_eq!(policy.created_at.offset().local_minus_utc(), 0);
}

/// Go `parseMaskingPolicyType` and the NULL columns `DecodeMaskingPolicyRow`
/// tolerates: unknown types read as custom, NULL audit fields as zero.
#[test]
fn test_decode_masking_policy_unknown_type_and_nulls() {
    let row = vec![
        Datum::Int(1),
        text("p"),
        text("test"),
        text("t"),
        Datum::Int(2),
        text("c"),
        Datum::Int(1),
        text("c"),
        text(" disable "),
        text("bad"),
        Datum::Null,
        Datum::Null,
        Datum::Null,
        Datum::Null,
    ];
    let policy = decode_masking_policy_row(&row).unwrap();
    assert_eq!(policy.masking_type, MaskingPolicyType::CUSTOM);
    assert_eq!(policy.status, MaskingPolicyStatus::DISABLE);
    assert!(policy.restrict_ops.is_empty());
    assert_eq!(policy.created_at, MaskingPolicyInfo::default().created_at);
    assert_eq!(policy.created_by, "");
    let mut bad = row.clone();
    bad[8] = text("on");
    assert_eq!(
        decode_masking_policy_row(&bad).unwrap_err(),
        "unknown masking policy status: on"
    );
    bad = row;
    bad[10] = text("ctas, nope");
    assert_eq!(
        decode_masking_policy_row(&bad).unwrap_err(),
        "unknown masking policy restrict option:  NOPE"
    );
}

#[test]
fn test_select_sql_and_restrict_ops_to_string() {
    assert_eq!(
        select_sql(),
        "SELECT policy_id, policy_name, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by FROM mysql.tidb_masking_policy"
    );
    assert_eq!(
        restrict_ops_to_string(MaskingPolicyRestrictOps::default()),
        "NONE"
    );
    let mut ops = MaskingPolicyRestrictOps::default();
    assert!(ops.insert_name("ctas"));
    assert!(ops.insert_name("INSERT_INTO_SELECT"));
    assert_eq!(restrict_ops_to_string(ops), "INSERT_INTO_SELECT,CTAS");
}
