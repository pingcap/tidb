// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");

//! Exact translations of all eleven test functions in `pkg/parser/mysql` and
//! focused assertions for the previously untested package production tables.

#![allow(non_upper_case_globals)]

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_mysql::*;

#[test]
fn test_sql_mode() {
    let modes = [
        ModeRealAsFloat,
        ModePipesAsConcat,
        ModeANSIQuotes,
        ModeIgnoreSpace,
        ModeNotUsed,
        ModeOnlyFullGroupBy,
        ModeNoUnsignedSubtraction,
        ModeNoDirInCreate,
        ModePostgreSQL,
        ModeOracle,
        ModeMsSQL,
        ModeDb2,
        ModeMaxdb,
        ModeNoKeyOptions,
        ModeNoTableOptions,
        ModeNoFieldOptions,
        ModeMySQL323,
        ModeMySQL40,
        ModeANSI,
        ModeNoAutoValueOnZero,
        ModeNoBackslashEscapes,
        ModeStrictTransTables,
        ModeStrictAllTables,
        ModeNoZeroInDate,
        ModeNoZeroDate,
        ModeInvalidDates,
        ModeErrorForDivisionByZero,
        ModeTraditional,
        ModeNoAutoCreateUser,
        ModeHighNotPrecedence,
        ModeNoEngineSubstitution,
        ModePadCharToFullLength,
    ];
    for (bit, mode) in modes.into_iter().enumerate() {
        assert_eq!(mode.0, 1_i64 << bit)
    }
    assert_eq!(ModeAllowInvalidDates.0, 1_i64 << 32);
    assert!(set_sql_mode(ModeNone, ModeStrictTransTables).has_strict_mode());
    assert_eq!(delete_sql_mode(ModeANSI | ModeOracle, ModeANSI), ModeOracle);
    assert_eq!(
        format_sql_mode_str("ansi,ANSI  "),
        "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI"
    );
    assert_eq!(format_sql_mode_str("straße"), "STRAßE");
    assert_eq!(priority_from_str("hıgh_priority"), Priority::High);
    let invalid = get_sql_mode("ANSI_QUOTES,BOGUS").unwrap_err();
    assert_eq!(invalid.partial, ModeANSIQuotes);
    assert_eq!(invalid.sql_error.code, 1231);
    assert_eq!(invalid.sql_error.state, "42000");
    assert_eq!(
        invalid.to_string(),
        "ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of 'BOGUS'"
    );

    let oversized = "x".repeat(201);
    let invalid = get_sql_mode(&format!("ANSI_QUOTES,{oversized}")).unwrap_err();
    assert_eq!(invalid.partial, ModeANSIQuotes);
    assert_eq!(
        invalid.sql_error.message,
        format!(
            "Variable 'sql_mode' can't be set to the value of '{}'",
            "x".repeat(200)
        )
    );
}

#[test]
fn every_error_code_finds_its_message_and_state() {
    use tidb_mysql::errors::{errname::MYSQL_ERR_NAME, message_by_code, mysql_state, DEFAULT_MYSQL_STATE, MYSQL_STATE};

    for (code, message) in MYSQL_ERR_NAME {
        assert_eq!(message_by_code(*code), Some(message));
    }
    for (code, state) in MYSQL_STATE {
        assert_eq!(mysql_state(*code), *state);
    }
    for missing in [0, 999, 2500, u16::MAX] {
        assert!(message_by_code(missing).is_none());
        assert_eq!(mysql_state(missing), DEFAULT_MYSQL_STATE);
    }
}

#[test]
fn sql_mode_large_tokens_preserve_partial_result_and_rune_precision() {
    let value = format!("{}z", "🙂".repeat(201));
    let input = format!("{}ANSI_QUOTES,{value},NO_ZERO_DATE", ",".repeat(799));
    let invalid = get_sql_mode(&input).unwrap_err();
    assert_eq!(invalid.partial, ModeANSIQuotes);
    assert_eq!(
        invalid.sql_error.message,
        format!("Variable 'sql_mode' can't be set to the value of '{}'", "🙂".repeat(200))
    );
    assert_eq!(
        format_sql_mode_str("mysql40,MYSQL40,ANSI_QUOTES,mysql40,custom,CUSTOM   "),
        "MYSQL40,HIGH_NOT_PRECEDENCE,ANSI_QUOTES,CUSTOM"
    );
}

mod types_const_tests {
    use super::*;

    /// Exact external-package rows from `pkg/types/const_test.go::TestGetSQLMode`.
    #[test]
    fn test_get_sql_mode() {
        for input in [
            "NO_ZERO_DATE",
            ",,NO_ZERO_DATE",
            "NO_ZERO_DATE,NO_ZERO_IN_DATE",
            "",
            ", ",
            ",",
        ] {
            assert!(
                get_sql_mode(&format_sql_mode_str(input)).is_ok(),
                "{input:?}"
            );
        }
        for input in [
            "NO_ZERO_DATE, NO_ZERO_IN_DATE",
            "NO_ZERO_DATE,adfadsdfasdfads",
            ", ,NO_ZERO_DATE",
            " ,",
        ] {
            assert!(
                get_sql_mode(&format_sql_mode_str(input)).is_err(),
                "{input:?}"
            );
        }
    }

    /// Exact external-package rows from `pkg/types/const_test.go::TestSQLMode`.
    #[test]
    fn test_sql_mode() {
        for (input, zero_date, zero_in_date, division_by_zero) in [
            ("NO_ZERO_DATE", true, false, false),
            ("NO_ZERO_IN_DATE", false, true, false),
            ("ERROR_FOR_DIVISION_BY_ZERO", false, false, true),
            ("NO_ZERO_IN_DATE,NO_ZERO_DATE", true, true, false),
            ("NO_ZERO_DATE,NO_ZERO_IN_DATE", true, true, false),
            ("NO_ZERO_DATE,NO_ZERO_IN_DATE", true, true, false),
            (
                "NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO",
                true,
                true,
                true,
            ),
            (
                "NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO",
                false,
                true,
                true,
            ),
            ("", false, false, false),
        ] {
            let mode = get_sql_mode(input).unwrap();
            assert_eq!(mode.has_no_zero_date_mode(), zero_date, "{input}");
            assert_eq!(mode.has_no_zero_in_date_mode(), zero_in_date, "{input}");
            assert_eq!(
                mode.has_error_for_division_by_zero_mode(),
                division_by_zero,
                "{input}"
            );
        }
    }

    /// Exact external-package rows from `pkg/types/const_test.go::TestServerStatus`.
    #[test]
    fn test_server_status() {
        for (status, expected) in [
            (0, false),
            (ServerStatusInTrans | ServerStatusNoBackslashEscaped, false),
            (ServerStatusCursorExists, true),
            (ServerStatusCursorExists | ServerStatusLastRowSend, true),
        ] {
            assert_eq!(has_cursor_exists_flag(status), expected);
        }
    }
}

#[test]
fn test_version_separator() {
    assert_eq!(VersionSeparator, "-TiDB-")
}

#[test]
fn test_build_tidbx_release_version() {
    assert_eq!(
        build_tidbx_release_version("v26.3.0").unwrap(),
        "CLOUD.202603.0"
    );
    assert_eq!(
        build_tidbx_release_version("v26.3.0-xxx").unwrap(),
        "CLOUD.202603.0-xxx"
    );
    assert_eq!(
        build_tidbx_server_version("v26.3.0").unwrap(),
        "8.0.11-TiDB-CLOUD.202603.0"
    );
    assert_eq!(
        build_tidbx_server_version("v26.3.0-xxx").unwrap(),
        "8.0.11-TiDB-CLOUD.202603.0-xxx"
    );
    for version in ["26.1.1", "v26xxxx", "v24.1.1", "v26.0.1", "v26.13.1"] {
        assert!(build_tidbx_release_version(version)
            .unwrap_err()
            .to_string()
            .contains("invalid TiDB release version"));
    }
    assert_eq!(
        build_tidbx_release_version("v026.03.00").unwrap(),
        "CLOUD.202603.0"
    );
    assert_eq!(
        build_tidbx_release_version("v26.03.00-01+build").unwrap(),
        "CLOUD.202603.0-01"
    );
    for version in ["v18446744073709551615.1.1", "v100.1.1"] {
        assert!(build_tidbx_release_version(version).is_err());
    }
}

#[test]
fn test_normalize_tidb_release_version_for_next_gen() {
    assert_eq!(
        normalize_tidb_release_version_for_next_gen("v8.4.0-this-is-a-placeholder"),
        "v26.3.0-this-is-a-placeholder"
    );
    assert_eq!(
        normalize_tidb_release_version_for_next_gen("v26.3.0"),
        "v26.3.0"
    );
}

#[test]
fn runtime_versions_preserve_build_defaults_and_mutation_semantics() {
    static VERSION_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = VERSION_TEST_LOCK.lock().unwrap();

    let original = runtime_versions();
    assert_eq!(
        runtime_versions(),
        RuntimeVersions {
            tidb_release_version: TIDB_RELEASE_VERSION.to_owned(),
            server_version: format!("8.0.11{VersionSeparator}{TIDB_RELEASE_VERSION}"),
        }
    );

    set_runtime_versions("v26.3.0", "8.0.11-TiDB-CLOUD.202603.0");
    assert_eq!(
        runtime_versions(),
        RuntimeVersions {
            tidb_release_version: "v26.3.0".to_owned(),
            server_version: "8.0.11-TiDB-CLOUD.202603.0".to_owned(),
        }
    );
    set_runtime_versions(original.tidb_release_version, original.server_version);
}

#[test]
fn test_priv_string() {
    let mut privilege = UsagePriv;
    for bit in 0..=34 {
        assert!(!privilege.as_str().is_empty(), "{bit}-th");
        privilege = privilege << 1;
    }
    assert_eq!(OperateViewPriv.0, 1 << 33);
    assert_eq!(OperateViewPriv.as_str(), "Operate View");
    assert_eq!(OperateViewPriv.column_string(), "Operate_view_priv");
    assert_eq!(OperateViewPriv.set_string(), "Operate View");
    assert_eq!(AllPriv.0, 1 << 34);
    assert_eq!(ExtendedPriv.0, 1 << 35);
    assert!(ALL_GLOBAL_PRIVS.contains(&OperateViewPriv));
    assert!(ALL_DB_PRIVS.contains(&OperateViewPriv));
    assert!(ALL_TABLE_PRIVS.contains(&OperateViewPriv));
    // "AllTablePrivMask is the union of AllTablePrivs."
    let table_priv_mask = ALL_TABLE_PRIVS.iter().fold(PrivilegeType(0), |mask, &privilege| mask | privilege);
    assert_eq!(table_priv_mask, AllTablePrivMask);
}

#[test]
fn test_priv_column() {
    for privilege in ALL_GLOBAL_PRIVS
        .iter()
        .chain(STATIC_GLOBAL_ONLY_PRIVS)
        .chain(ALL_DB_PRIVS)
    {
        assert!(!privilege.column_string().is_empty(), "{privilege}");
        assert_eq!(
            privilege_from_column(privilege.column_string()),
            Some(*privilege)
        );
    }
}

#[test]
fn test_priv_set_string() {
    for privilege in ALL_TABLE_PRIVS.iter().chain(ALL_COLUMN_PRIVS) {
        assert!(!privilege.set_string().is_empty(), "{privilege}");
        assert_eq!(
            privilege_from_set_enum(privilege.set_string()),
            Some(*privilege)
        );
    }
}

#[test]
fn test_privs_has() {
    assert!(has_privilege(&[AllPriv], AllPriv));
    assert!(!has_privilege(&[AllPriv], InsertPriv));
    let privileges = [InsertPriv, SelectPriv];
    assert!(has_privilege(&privileges, SelectPriv));
    assert!(has_privilege(&privileges, InsertPriv));
    assert!(!has_privilege(&privileges, DropPriv));
}

#[test]
fn test_priv_all_consistency() {
    for bit in 1..34 {
        let privilege = PrivilegeType(1 << bit);
        assert!(
            !privilege.column_string().is_empty(),
            "priv fail {}",
            privilege.0
        )
    }
    assert_eq!(
        ALL_GLOBAL_PRIVS.len() + 1,
        PRIVILEGE_USER_COLUMNS.len()
    );
    assert_eq!(PRIVILEGE_USER_COLUMNS.len() + 2, PRIVILEGE_NAMES.len());
}

#[test]
fn test_flags() {
    assert!(has_not_null_flag(NotNullFlag));
    assert!(has_uni_key_flag(UniqueKeyFlag));
    assert!(has_no_default_value_flag(NoDefaultValueFlag));
    assert!(has_auto_increment_flag(AutoIncrementFlag));
    assert!(has_unsigned_flag(UnsignedFlag));
    assert!(has_zerofill_flag(ZerofillFlag));
    assert!(has_binary_flag(BinaryFlag));
    assert!(has_pri_key_flag(PriKeyFlag));
    assert!(has_multiple_key_flag(MultipleKeyFlag));
    assert!(has_timestamp_flag(TimestampFlag));
    assert!(has_on_update_now_flag(OnUpdateNowFlag));
}

#[test]
fn production_tables_and_locale_helpers_match_source() {
    assert_eq!(CHARSET_IDS.len(), 41);
    assert_eq!(charset_name_to_id("utf8mb4"), 46);
    assert_eq!(charset_name_to_id("UTF8MB4"), 0);
    assert_eq!(charset_name_to_id("unknown"), 0);
    assert_eq!(collation_name(309), Some("utf8mb4_0900_bin"));
    assert_eq!(collation_id("utf8mb4_0900_ai_ci"), Some(255));
    assert_eq!(collation_name(17), None);
    // Same length and middle bytes as a catalog entry, but not an exact name.
    assert_eq!(collation_id("UTF8mb4_0900_ai_ci"), None);
    for &(id, name) in COLLATIONS {
        assert_eq!(collation_id(name), Some(id));
        assert_eq!(collation_name(id), Some(name));
    }
    assert_eq!(
        format_by_locale("1234567.8", "2", "de_DE").unwrap(),
        (b"1.234.567,80".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("1234567890.1234", "3", "en_IN").unwrap(),
        (b"1,23,45,67,890.123".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("bad", "2", "not_REAL").unwrap(),
        (b"0.00".to_vec(), false)
    );
    assert_eq!(
        format_by_locale("12.3.4", "2", "en_US").unwrap(),
        (b"12.00".to_vec(), true)
    );
    assert_eq!(get_default_field_length_and_decimal(TypeLonglong), (20, 0));
    assert_eq!(
        get_default_field_length_and_decimal_for_cast(TypeJSON),
        (4_194_304, 0)
    );
    assert!(is_auth_plugin_clear_text(AuthCachingSha2Password));
    assert_eq!(command_name(ComQuery), Some("Query"));
    assert_eq!(RANGE_GRAPH.len(), 28);
}

#[test]
fn range_graph_matches_unicode_is_one_of_union() {
    for character in ['A', '_', '-', '١', 'Ⅷ', '½', '\u{0301}', '中', '🦀', '\u{1e6c0}'] {
        assert!(is_range_graph(character), "U+{:04X}", character as u32);
    }
    for character in [' ', '\n', '\u{200D}', '\u{E000}', '\u{0378}'] {
        assert!(!is_range_graph(character), "U+{:04X}", character as u32);
    }
    assert_eq!(
        RANGE_GRAPH
            .iter()
            .filter(|category| **category == RangeGraphCategory::PunctuationDash)
            .count(),
        2
    );
    assert_eq!(
        RANGE_GRAPH
            .iter()
            .filter(|category| **category == RangeGraphCategory::NumberLetter)
            .count(),
        3
    );
    assert!(is_unicode_uppercase_letter('A'));
    assert!(!is_unicode_uppercase_letter('Ⅳ'));
    assert!(is_unicode_lowercase_letter('a'));
    assert!(!is_unicode_lowercase_letter('ⓐ'));
    assert!(is_unicode_decimal_digit('١'));
    assert!(!is_unicode_decimal_digit('²'));
}

#[test]
fn locale_unicode_edges_and_source_panics_follow_go() {
    assert_eq!(
        format_by_locale("١٢٣٤.٥", "2", "en_US").unwrap(),
        (b"0.00".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("Ⅷ", "2", "en_US").unwrap(),
        (b"0.00".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("½", "2", "en_US").unwrap(),
        (b"0.00".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("1234.5", "٢", "en_US").unwrap(),
        (b"1,234".to_vec(), true)
    );
    // Go groups and truncates Go strings by byte offsets even when that splits
    // a UTF-8 rune. The Rust owner returns the same bytes without normalization.
    assert_eq!(
        format_by_locale("1٢34.5", "2", "en_US").unwrap(),
        (b"1\xd9,\xa234.50".to_vec(), true)
    );
    // These byte-grouping boundaries remain valid UTF-8, so Rust preserves
    // the Go result exactly instead of invoking the String normalization.
    assert_eq!(
        format_by_locale("12٣4.5", "2", "en_US").unwrap(),
        ("12,٣4.50".as_bytes().to_vec(), true)
    );
    assert_eq!(
        format_by_locale("123٤.5", "2", "en_US").unwrap(),
        ("12,3٤.50".as_bytes().to_vec(), true)
    );
    // Nl and No are numeric categories, but Go unicode.IsDigit accepts only
    // Nd here, so scanning stops before them.
    assert_eq!(
        format_by_locale("1Ⅷ2.3", "2", "en_US").unwrap(),
        (b"1.00".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("1½2.3", "2", "en_US").unwrap(),
        (b"1.00".to_vec(), true)
    );
    assert_eq!(
        format_by_locale("1.٢", "1", "en_US").unwrap(),
        (b"1.\xd9".to_vec(), true)
    );
    assert!(std::panic::catch_unwind(|| format_by_locale("", "2", "en_US")).is_err());
    assert!(std::panic::catch_unwind(|| format_by_locale("1", "", "en_US")).is_err());
    assert!(std::panic::catch_unwind(|| format_by_locale("-", "2", "en_US")).is_err());
}

#[test]
fn locale_fraction_uses_go_point_and_byte_boundaries() {
    let digits = "3".repeat(32);
    for (input, expected) in [
        (format!("1.{digits}.45"), b"1.33".as_slice()),
        (format!("12.{digits}.45"), b"12.00"),
        (format!("12.{digits}x.45"), b"12.33"),
    ] {
        assert_eq!(format_by_locale(&input, "2", "en_US").unwrap().0, expected);
    }
    let (partial_digit, _) = format_by_locale("-.٣4", "1", "en_US").unwrap();
    assert_eq!(partial_digit, [b'-', b'0', b'.', "٣".as_bytes()[0]]);
}
