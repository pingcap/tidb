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

//! Go master `pkg/ttl/ttlworker/job_manager_integration_test.go`'s TTL scan
//! planner contracts (c5c97d97a64): every page a scan generator emits plans
//! as an ordered range scan (no Sort/TopN), and the pages cover each row
//! exactly once.

use super::*;
use std::collections::HashSet;
use tidb_ast::CiString;
use tidb_ttl::cache::table::{new_physical_table, PhysicalTable};
use tidb_ttl::sql_builder::ScanQueryGenerator;

/// `time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Unix()`.
const EXPIRE_UNIX: i64 = 1_735_689_600;

fn ttl_table(stack: &UnistoreClusterStack, name: &str) -> PhysicalTable {
    let info = stack.factory.catalog.get_latest().v2().unwrap().table_by_name("test", name, None).unwrap().info.clone();
    new_physical_table(CiString::new("test"), &info, CiString::new("")).expect("a TTL table")
}

fn create_table(session: &mut Session, name: &str, definition: &str, values: &str) {
    rows(session, &format!("create table {name} {definition} TTL=`expired_at` + interval 1 day"));
    rows(session, &format!("insert into {name} values {values}"));
}

/// Go `runTTLScanPlannerContract`.
fn run_ttl_scan_planner_contract(
    session: &mut Session,
    generator: &mut ScanQueryGenerator,
    expected_rows: usize,
    index_name: &str,
    case: &str,
) {
    let mut previous: Vec<Vec<Datum>> = Vec::new();
    let mut seen_table_keys = HashSet::new();
    let mut range_scan_count = 0;
    let mut query_count = 0;
    while query_count < 128 {
        let sql = generator.next_sql(&previous, 1).unwrap();
        if sql.is_empty() {
            break;
        }
        if index_name.is_empty() {
            assert!(sql.contains("USE INDEX ()"), "{case}: {sql}");
        }

        let plan_text = format!("{:?}", displayed(rows(session, &format!("explain format='brief' {sql}"))));
        assert!(!plan_text.contains("TopN"), "{case}: {sql}\n{plan_text}");
        assert!(!plan_text.contains("Sort"), "{case}: {sql}\n{plan_text}");
        let dual = plan_text.contains("TableDual");
        // A cursor can reach the maximum value of a finite domain such as
        // ENUM. In that case the planner can prove the range is empty, and a
        // TableDual is preferable to issuing a physical range scan.
        if !dual {
            assert!(plan_text.contains("keep order:true"), "{case}: {sql}\n{plan_text}");
        }
        if !index_name.is_empty() {
            if !dual {
                assert!(plan_text.contains("IndexRangeScan"), "{case}: {sql}\n{plan_text}");
                assert!(plan_text.contains(index_name), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("IndexFullScan"), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("TableFullScan"), "{case}: {sql}\n{plan_text}");
                range_scan_count += 1;
            }
        } else if !dual {
            if query_count == 0 && plan_text.contains("TableFullScan") {
                // Without a PK lower bound, the first page may need to scan
                // the full clustered table.
                assert!(!plan_text.contains("IndexRangeScan"), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("IndexFullScan"), "{case}: {sql}\n{plan_text}");
            } else {
                // Once a cursor exists, every nonempty PK page must seek from
                // it, so the same clustered-key prefix is never rescanned.
                assert!(plan_text.contains("TableRangeScan"), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("TableFullScan"), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("IndexRangeScan"), "{case}: {sql}\n{plan_text}");
                assert!(!plan_text.contains("IndexFullScan"), "{case}: {sql}\n{plan_text}");
                range_scan_count += 1;
            }
        }

        previous = rows(session, &sql);
        for row in &previous {
            let table_key = format!("{:?}", generator.table_key(row));
            assert!(
                seen_table_keys.insert(table_key.clone()),
                "{case}: pagination returned the same table key more than once: {table_key}"
            );
        }
        query_count += 1;
    }

    assert!(query_count < 128, "{case}: scan generator did not terminate");
    assert!(generator.is_exhausted(), "{case}");
    assert_eq!(seen_table_keys.len(), expected_rows, "{case}");
    assert!(range_scan_count > 0, "{case}");
}

/// Go `TestTTLIndexScanPlannerContracts`.
#[test]
fn test_ttl_index_scan_planner_contracts() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(1)).unwrap();
    rows(&mut session, "use test");
    let cases: [(&str, &str, &str, &str); 15] = [
        (
            "non-unique single TTL with row ID suffix",
            "(id bigint, expired_at datetime not null, index idx_ttl(expired_at))",
            "(1, '2024-01-01 00:00:00'), (2, '2024-01-01 00:00:00'), (3, '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
        (
            "non-unique single TTL with signed integer handle suffix",
            "(id bigint primary key clustered, expired_at datetime not null, index idx_ttl(expired_at))",
            "(1, '2024-01-01 00:00:00'), (2, '2024-01-01 00:00:00'), (3, '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
        (
            "non-unique single TTL with common handle suffix",
            "(a bigint not null, b bigint not null, expired_at datetime not null, primary key(a, b) clustered, index idx_ttl(expired_at))",
            "(1, 1, '2024-01-01 00:00:00'), (1, 2, '2024-01-01 00:00:00'), (2, 1, '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
        (
            "non-unique composite without handle columns",
            "(a bigint not null, b bigint not null, expired_at datetime not null, status varchar(16), primary key(a, b) clustered, index idx_ttl(expired_at, status))",
            "(1, 1, '2024-01-01 00:00:00', null), (1, 2, '2024-01-01 00:00:00', null), (2, 1, '2024-01-01 00:00:00', 'ready')",
            "idx_ttl",
        ),
        (
            "non-unique composite with complete reordered common handle",
            "(a bigint not null, b bigint not null, expired_at datetime not null, status varchar(16), primary key(a, b) clustered, index idx_ttl(expired_at, b, status, a))",
            "(1, 1, '2024-01-01 00:00:00', null), (1, 2, '2024-01-01 00:00:00', 'ready'), (2, 1, '2024-01-02 00:00:00', 'done')",
            "idx_ttl",
        ),
        (
            "non-unique composite with explicit unsigned handle",
            "(id bigint unsigned primary key clustered, expired_at datetime not null, status int, index idx_ttl(expired_at, status, id))",
            "(1, '2024-01-01 00:00:00', 1), (9223372036854775808, '2024-01-01 00:00:00', 1), (18446744073709551614, '2024-01-02 00:00:00', 2)",
            "idx_ttl",
        ),
        (
            "non-unique composite with explicit unsigned common handle",
            "(a bigint unsigned not null, b bigint not null, expired_at datetime not null, status int, primary key(a, b) clustered, index idx_ttl(expired_at, status, b, a))",
            "(9223372036854775808, 1, '2024-01-01 00:00:00', 1), (9223372036854775808, 2, '2024-01-01 00:00:00', 1), (18446744073709551614, 1, '2024-01-02 00:00:00', 2)",
            "idx_ttl",
        ),
        (
            "unique nullable TTL with unsigned handle",
            "(id bigint unsigned primary key clustered, expired_at datetime, unique index idx_ttl(expired_at))",
            "(1, '2024-01-01 00:00:00'), (9223372036854775808, '2024-01-02 00:00:00'), (18446744073709551614, '2024-01-03 00:00:00'), (4, null)",
            "idx_ttl",
        ),
        (
            "unique composite without handle columns",
            "(a bigint not null, b bigint not null, expired_at datetime not null, status int not null, primary key(a, b) clustered, unique index idx_ttl(expired_at, status))",
            "(1, 1, '2024-01-01 00:00:00', 1), (1, 2, '2024-01-01 00:00:00', 2), (2, 1, '2024-01-02 00:00:00', 1)",
            "idx_ttl",
        ),
        (
            "unique composite with partial common handle",
            "(a bigint not null, b bigint not null, expired_at datetime not null, status int not null, primary key(a, b) clustered, unique index idx_ttl(expired_at, a, status))",
            "(1, 1, '2024-01-01 00:00:00', 1), (1, 2, '2024-01-01 00:00:00', 2), (2, 1, '2024-01-02 00:00:00', 1)",
            "idx_ttl",
        ),
        (
            "unique composite with complete reordered common handle",
            "(a bigint not null, b bigint not null, expired_at datetime not null, primary key(a, b) clustered, unique index idx_ttl(expired_at, b, a))",
            "(1, 1, '2024-01-01 00:00:00'), (1, 2, '2024-01-01 00:00:00'), (2, 1, '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
        (
            "nonclustered primary index",
            "(expired_at datetime not null, id bigint not null, payload varchar(16), primary key(expired_at, id) nonclustered)",
            "('2024-01-01 00:00:00', 1, 'a'), ('2024-01-01 00:00:00', 2, 'b'), ('2024-01-02 00:00:00', 1, 'c')",
            "PRIMARY",
        ),
        (
            "ENUM declared index column",
            "(id bigint primary key clustered, expired_at datetime not null, state enum('a', 'b', 'c') not null, index idx_ttl(expired_at, state))",
            "(1, '2024-01-01 00:00:00', 'a'), (2, '2024-01-01 00:00:00', 'b'), (3, '2024-01-02 00:00:00', 'c')",
            "idx_ttl",
        ),
        (
            "binary string common handle suffix",
            "(name varchar(16) binary not null, seq bigint not null, expired_at datetime not null, primary key(name, seq) clustered, index idx_ttl(expired_at))",
            "('a', 1, '2024-01-01 00:00:00'), ('a', 2, '2024-01-01 00:00:00'), ('b', 1, '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
        (
            "explicit full prefix common handle column",
            "(name varchar(16) not null, expired_at datetime not null, primary key(name(4)) clustered, index idx_ttl(expired_at, name))",
            "('aaaa-1', '2024-01-01 00:00:00'), ('bbbb-1', '2024-01-01 00:00:00'), ('cccc-1', '2024-01-02 00:00:00')",
            "idx_ttl",
        ),
    ];
    for (i, (case, definition, values, expected_index)) in cases.into_iter().enumerate() {
        let name = format!("ttl_index_plan_{i}");
        create_table(&mut session, &name, definition, values);
        let tbl = ttl_table(&stack, &name);
        let idx = tbl.find_ttl_index().unwrap_or_else(|| panic!("{case}: no TTL index"));
        assert_eq!(idx.read().name.original(), expected_index, "{case}");
        let mut generator = ScanQueryGenerator::new_index_scan(&tbl, EXPIRE_UNIX, &[], &[], Some(&idx)).unwrap();
        run_ttl_scan_planner_contract(&mut session, &mut generator, 3, expected_index, case);
    }
}

/// Go `TestTTLClusteredPKScanPlannerContracts`.
#[test]
fn test_ttl_clustered_pk_scan_planner_contracts() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(1)).unwrap();
    rows(&mut session, "use test");
    let mut cases: Vec<(String, String, String)> = vec![
        (
            "signed integer handle".into(),
            "(k bigint primary key clustered, expired_at datetime not null)".into(),
            "(1, '2024-01-01'), (2, '2024-01-01'), (3, '2024-01-02')".into(),
        ),
        (
            "unsigned integer handle".into(),
            "(k bigint unsigned primary key clustered, expired_at datetime not null)".into(),
            "(1, '2024-01-01'), (9223372036854775808, '2024-01-01'), (18446744073709551614, '2024-01-02')".into(),
        ),
        (
            "full-length prefix string common handle".into(),
            "(k varchar(4) not null, id bigint not null, expired_at datetime not null, primary key(k(4), id) clustered)".into(),
            "('aaaa', 1, '2024-01-01'), ('aaaa', 2, '2024-01-01'), ('bbbb', 1, '2024-01-02')".into(),
        ),
    ];
    for (name, key_type, first_key, second_key) in [
        ("signed integer", "bigint", "1", "2"),
        ("unsigned integer", "bigint unsigned", "9223372036854775808", "18446744073709551614"),
        ("BIT", "bit(8)", "b'00000001'", "b'00000010'"),
        ("binary string", "varbinary(16)", "'a'", "'b'"),
        ("ASCII string", "varchar(16) character set ascii collate ascii_bin", "'a'", "'b'"),
        ("Latin1 string", "char(4) character set latin1 collate latin1_bin", "'a'", "'b'"),
        ("UTF8 binary-collated", "varchar(16) character set utf8mb4 collate utf8mb4_bin", "'a'", "'b'"),
        ("ENUM", "enum('a', 'b', 'c')", "'a'", "'b'"),
        ("DECIMAL", "decimal(10, 2)", "-1.50", "2.50"),
        ("DATE", "date", "'2024-01-01'", "'2024-01-02'"),
        ("DATETIME", "datetime(6)", "'2024-01-01 00:00:00.000001'", "'2024-01-02 00:00:00.000002'"),
        ("TIMESTAMP", "timestamp(3)", "'2024-01-01 00:00:00.001'", "'2024-01-02 00:00:00.002'"),
        ("TIME", "time(6)", "'01:02:03.000001'", "'02:03:04.000002'"),
        ("YEAR", "year", "2000", "2001"),
    ] {
        cases.push((
            format!("{name} common handle"),
            format!("(k {key_type} not null, id bigint not null, expired_at datetime not null, primary key(k, id) clustered)"),
            format!("({first_key}, 1, '2024-01-01'), ({first_key}, 2, '2024-01-01'), ({second_key}, 1, '2024-01-02')"),
        ));
    }

    // SET is intentionally not listed: its lossless physical bitmask cursor
    // is tracked as a separate planner limitation. FLOAT and DOUBLE
    // clustered common handles are rejected by TTL DDL validation. A
    // shortened prefix clustered key is also excluded because ORDER BY the
    // full column does not match its physical prefix order and therefore
    // legitimately needs a TopN.
    for (i, (case, definition, values)) in cases.iter().enumerate() {
        let name = format!("ttl_pk_plan_{i}");
        create_table(&mut session, &name, definition, values);
        let tbl = ttl_table(&stack, &name);
        assert!(tbl.table_info.read().has_clustered_index(), "{case}");
        let mut generator = ScanQueryGenerator::new(&tbl, EXPIRE_UNIX, &[], &[]).unwrap();
        run_ttl_scan_planner_contract(&mut session, &mut generator, 3, "", case);
    }
}

/// Go `TestTTLPKFallbackPlannerContracts`.
#[test]
fn test_ttl_pk_fallback_planner_contracts() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(1)).unwrap();
    rows(&mut session, "use test");
    let cases: [(&str, &str, &str, bool); 7] = [
        (
            "eligible index deliberately disabled",
            "(tenant_id bigint not null, event_id bigint not null, expired_at datetime not null, primary key(tenant_id, event_id) clustered, unique index idx_ttl(expired_at))",
            "(1, 1, '2024-01-01'), (1, 2, '2024-01-02'), (2, 1, '2024-01-03')",
            true,
        ),
        (
            "partial common handle",
            "(a bigint not null, b bigint not null, expired_at datetime not null, primary key(a, b) clustered, index idx_ttl(expired_at, a))",
            "(1, 1, '2024-01-01'), (1, 2, '2024-01-01'), (2, 1, '2024-01-02')",
            false,
        ),
        (
            "implicit unsigned integer handle",
            "(id bigint unsigned primary key clustered, expired_at datetime not null, index idx_ttl(expired_at))",
            "(1, '2024-01-01'), (9223372036854775808, '2024-01-01'), (18446744073709551614, '2024-01-02')",
            false,
        ),
        (
            "nullable unique index column",
            "(id bigint primary key clustered, expired_at datetime not null, state int, unique index idx_ttl(expired_at, state))",
            "(1, '2024-01-01', null), (2, '2024-01-01', null), (3, '2024-01-02', 1)",
            false,
        ),
        (
            "prefix index column",
            "(name varchar(16) not null, id bigint not null, expired_at datetime not null, primary key(name, id) clustered, index idx_ttl(expired_at, name(4)))",
            "('aaaa-1', 1, '2024-01-01'), ('aaaa-2', 2, '2024-01-01'), ('bbbb-1', 1, '2024-01-02')",
            false,
        ),
        (
            "SET pagination column",
            "(id bigint primary key clustered, expired_at datetime not null, state set('a', 'b'), index idx_ttl(expired_at, state))",
            "(1, '2024-01-01', ''), (2, '2024-01-01', 'a'), (3, '2024-01-02', 'a,b')",
            false,
        ),
        (
            "floating-point pagination column",
            "(id bigint primary key clustered, expired_at datetime not null, score double, index idx_ttl(expired_at, score))",
            "(1, '2024-01-01', -1.5), (2, '2024-01-01', 0.5), (3, '2024-01-02', 2.5)",
            false,
        ),
    ];
    for (i, (case, definition, values, index_eligible)) in cases.into_iter().enumerate() {
        let name = format!("ttl_pk_fallback_{i}");
        create_table(&mut session, &name, definition, values);
        let tbl = ttl_table(&stack, &name);
        assert_eq!(tbl.find_ttl_index().is_some(), index_eligible, "{case}");
        let mut generator = ScanQueryGenerator::new(&tbl, EXPIRE_UNIX, &[], &[]).unwrap();
        run_ttl_scan_planner_contract(&mut session, &mut generator, 3, "", case);
    }
}
