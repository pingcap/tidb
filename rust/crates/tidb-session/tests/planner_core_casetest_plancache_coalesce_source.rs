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

//! Go `pkg/planner/core/casetest/plancache/plan_cache_suite_test.go`'s
//! `TestCoalescePlanCacheUpdate` (e953a09d9d5): a non-prepared UPDATE whose
//! assignments are numeric COALESCE over a column of the target's exact type
//! is cached, and its COALESCE parameters require the cached plan's exact
//! DECIMAL precision and scale.

use crate::support::testkit::TestKit;

fn found_in_plan_cache(tk: &mut TestKit) -> bool {
    tk.session().vars().found_in_plan_cache
}

fn cache_session(instance: bool) -> TestKit {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(&format!(
        "set global tidb_enable_instance_plan_cache={instance}"
    ));
    tk.must_exec("set tidb_enable_non_prepared_plan_cache=1");
    tk.must_exec("set tidb_enable_non_prepared_plan_cache_for_dml=1");
    tk
}

/// A second session on the same store, the non-prepared cache on or off.
fn peer(tk: &TestKit, cached: bool) -> TestKit {
    let mut peer = tk.new_tk();
    peer.must_exec("use test");
    peer.must_exec(&format!("set tidb_enable_non_prepared_plan_cache={cached}"));
    peer.must_exec("set tidb_enable_non_prepared_plan_cache_for_dml=1");
    peer
}

/// Go `TestCoalescePlanCacheUpdate`'s instance/prepared matrix.
#[test]
fn coalesce_plan_cache_update() {
    for instance in [false, true] {
        for prepared in [false, true] {
            let mut tk = cache_session(instance);
            // Exercise mixed numeric assignments on a partitioned table.
            tk.must_exec(
                "CREATE TABLE coalesce_update (
  id bigint unsigned NOT NULL,
  tenant_id bigint unsigned NOT NULL,
  state tinyint unsigned NOT NULL DEFAULT 0,
  reason smallint DEFAULT 0,
  source tinyint unsigned DEFAULT 0,
  amount decimal(36,18) DEFAULT 0,
  updated_at bigint unsigned NOT NULL DEFAULT 0,
  revision bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (id, tenant_id),
  KEY tenant_state (tenant_id, state)
) PARTITION BY HASH(tenant_id) PARTITIONS 8",
            );
            tk.must_exec("insert into coalesce_update (id,tenant_id,state,reason,source,amount,updated_at,revision) values (1001,101,1,2,3,4,100,10)");
            let sql = "UPDATE coalesce_update SET state=COALESCE(?,state),
     reason=COALESCE(?,reason), source=COALESCE(?,source),
     amount=COALESCE(?,amount), updated_at=COALESCE(?,updated_at),
     revision=GREATEST(?,revision) WHERE id=? AND tenant_id=? AND revision<=?";
            if prepared {
                tk.must_exec(&format!("prepare upd from '{sql}'"));
            }
            let rows: [([&str; 9], &str); 8] = [
                (
                    ["7", "0", "0", "1", "1000", "11", "1001", "101", "11"],
                    "7 0 0 1.000000000000000000 1000 11",
                ),
                (
                    ["8", "2", "3", "2.5", "2000", "12", "1001", "101", "12"],
                    "8 2 3 2.500000000000000000 2000 12",
                ),
                (
                    [
                        "NULL", "NULL", "NULL", "NULL", "NULL", "13", "1001", "101", "13",
                    ],
                    "8 2 3 2.500000000000000000 2000 13",
                ),
                (
                    ["9", "9", "9", "9", "999", "12", "1001", "101", "12"],
                    "8 2 3 2.500000000000000000 2000 13",
                ),
                (
                    ["9", "9", "9", "9", "999", "14", "1001", "999", "14"],
                    "8 2 3 2.500000000000000000 2000 13",
                ),
                (
                    [
                        "8",
                        "2",
                        "3",
                        "0.123456789012345678",
                        "2000",
                        "14",
                        "1001",
                        "101",
                        "14",
                    ],
                    "8 2 3 0.123456789012345678 2000 14",
                ),
                (
                    [
                        "8",
                        "2",
                        "3",
                        "0.123456789012345679",
                        "2000",
                        "15",
                        "1001",
                        "101",
                        "15",
                    ],
                    "8 2 3 0.123456789012345679 2000 15",
                ),
                (
                    ["8", "2", "3", "0.1", "2000", "16", "1001", "101", "16"],
                    "8 2 3 0.100000000000000000 2000 16",
                ),
            ];
            let mut hits = 0;
            tk.must_exec("begin pessimistic");
            for (values, want) in rows {
                let query = if prepared {
                    let mut names = Vec::new();
                    for (i, v) in values.iter().enumerate() {
                        let name = format!("@p{i}");
                        tk.must_exec(&format!("set {name}={v}"));
                        names.push(name);
                    }
                    format!("execute upd using {}", names.join(","))
                } else {
                    values
                        .iter()
                        .fold(sql.to_owned(), |query, v| query.replacen('?', v, 1))
                };
                for _ in 0..2 {
                    tk.must_exec(&query);
                    if found_in_plan_cache(&mut tk) {
                        hits += 1;
                    }
                    tk.must_query("select state,reason,source,amount,updated_at,revision from coalesce_update")
                        .check([want]);
                }
            }
            if prepared {
                assert_eq!(hits, 0, "instance={instance}");
            } else {
                assert!(hits > 0, "instance={instance}");
            }
            tk.must_exec("rollback");
            tk.must_query("select state,revision from coalesce_update")
                .check(["1 10"]);
        }
    }
}

/// Go `testNonPreparedCoalescePrecision`.
#[test]
fn non_prepared_coalesce_precision() {
    for instance in [false, true] {
        let mut tk = cache_session(instance);
        tk.must_exec("create table coalesce_precision (id int primary key, d decimal(20,8))");
        tk.must_exec("insert into coalesce_precision values(1,0)");
        // The numeric target column determines the stored scale. Parameter
        // precision changes must still select a separate cached plan.
        for (v, want, hit) in [
            ("1.23456789", "1.23456789", false),
            ("2.34567891", "2.34567891", true),
            ("3.14159", "3.14159000", false),
            ("4.14159", "4.14159000", true),
            ("1.2", "1.20000000", false),
            ("2.3", "2.30000000", true),
            ("123.4", "123.40000000", false),
            ("1.23456789", "1.23456789", true),
        ] {
            tk.must_exec(&format!(
                "update coalesce_precision set d=coalesce({v},d) where id=1"
            ));
            assert_eq!(found_in_plan_cache(&mut tk), hit, "instance={instance} {v}");
            tk.must_query("select d from coalesce_precision")
                .check([want]);
        }
        // The same precision isolation must apply when another session shares a plan.
        if instance {
            let mut other = peer(&tk, true);
            other.must_exec("update coalesce_precision set d=coalesce(5.14159,d) where id=1");
            assert!(found_in_plan_cache(&mut other));
            other
                .must_query("select d from coalesce_precision")
                .check(["5.14159000"]);
        }
        // Wider integer literal text must not fragment the cache.
        tk.must_exec("update coalesce_precision set d=coalesce(1,d) where id=1");
        tk.must_exec("update coalesce_precision set d=coalesce(12345,d) where id=1");
        assert!(found_in_plan_cache(&mut tk), "instance={instance}");
        tk.must_query("select d from coalesce_precision")
            .check(["12345.00000000"]);
        // Only COALESCE arguments require exact DECIMAL precision. Other SET
        // and WHERE parameters retain the existing compatibility rules.
        tk.must_exec("create table coalesce_other_params(id int primary key, d decimal(20,8), v decimal(20,8))");
        tk.must_exec("insert into coalesce_other_params values(1,0,0)");
        let mut fresh = peer(&tk, false);
        fresh.must_exec("create table coalesce_other_params_ref like coalesce_other_params");
        fresh.must_exec("insert into coalesce_other_params_ref values(1,0,0)");
        for (coalesce_arg, value, bound, hit) in [
            ("1", "1.23456789", "1000.00", false),
            ("2", "2.34567891", "2000.00", true),
            ("3", "3.14159", "2000.00", true), // Other SET parameter changes scale.
            ("4", "4.14159", "2000.00", true),
            ("5", "4.14159", "2000.0", true), // WHERE parameter changes scale.
            ("6", "5.14159", "3000.0", true),
            ("7", "6.12345678", "2000.00", true), // Reuse the original signature.
            ("1.23456789", "1.23456789", "1000.00", false), // New DECIMAL COALESCE argument.
            ("2.34567891", "3.14159", "1000.0", true), // Only outside parameters shrink.
            ("3.14159", "3.14159", "1000.0", false), // COALESCE scale shrinks.
            ("4.14159", "4.14159", "1000.0", true),
            ("5.12345678", "5.14159", "1000.0", true), // Reuse the wider COALESCE signature.
        ] {
            let query =
                format!(" set d=coalesce({coalesce_arg},d),v={value} where id=1 and v<{bound}");
            tk.must_exec(&format!("update coalesce_other_params{query}"));
            assert_eq!(
                found_in_plan_cache(&mut tk),
                hit,
                "instance={instance} {query}"
            );
            let got_warnings = tk.must_query("show warnings").rows().to_vec();
            fresh.must_exec(&format!("update coalesce_other_params_ref{query}"));
            assert_eq!(
                fresh.must_query("show warnings").rows(),
                got_warnings.as_slice(),
                "{query}"
            );
            let want = fresh
                .must_query("select d,v from coalesce_other_params_ref")
                .rows()
                .to_vec();
            assert_eq!(
                tk.must_query("select d,v from coalesce_other_params")
                    .rows(),
                want.as_slice(),
                "{query}"
            );
        }
    }
}

/// Go `testNonPreparedCoalesceScope`.
#[test]
fn non_prepared_coalesce_scope() {
    let mut tk = cache_session(false);
    tk.must_exec(
        "create table coalesce_scope(id int primary key, d decimal(12,2), s varchar(100))",
    );
    tk.must_exec("insert into coalesce_scope values(1,1,'x')");
    for sql in [
        "select coalesce(1,d) from coalesce_scope",
        "update coalesce_scope set s=coalesce(3.14159,0.1) where id=1",
        "update coalesce_scope set s=coalesce(1.2,d) where id=1",
        "update coalesce_scope set s=coalesce('abc',s) where id=1",
        "update coalesce_scope set s=concat(coalesce(1,d),'x') where id=1",
        "update coalesce_scope set d=2 where id=coalesce(1,id)",
        "update coalesce_scope set d=coalesce(null,d) where id=1",
        "update coalesce_scope set d=coalesce(1,coalesce(2,s)) where id=1",
        "update coalesce_scope set d=coalesce(1,coalesce(null,d)) where id=1",
        "update coalesce_scope set d=coalesce(1,coalesce(2,d)+1) where id=1",
        "update coalesce_scope set d=coalesce(coalesce(1,d),s) where id=1",
        "update coalesce_scope set d=coalesce(1,d) where id=coalesce(1,coalesce(2,id))",
        // Not in Go's list: a string target over its own column is still
        // refused (`./gorun-master`: `@@last_plan_from_cache` 0).
        "update coalesce_scope set s=coalesce(1,s) where id=1",
    ] {
        for _ in 0..2 {
            tk.must_exec(sql);
            assert!(!found_in_plan_cache(&mut tk), "{sql}");
        }
    }
    // A different target column must keep the cache-disabled conversion
    // semantics, even when the first parameter has a smaller scale than the
    // fallback column.
    tk.must_exec("set tidb_enable_non_prepared_plan_cache=0");
    tk.must_exec("update coalesce_scope set s=coalesce(1.2,d) where id=1");
    let want = tk
        .must_query("select s from coalesce_scope")
        .rows()
        .to_vec();
    tk.must_exec("set tidb_enable_non_prepared_plan_cache=1");
    for _ in 0..2 {
        tk.must_exec("update coalesce_scope set s=coalesce(1.2,d) where id=1");
        assert!(!found_in_plan_cache(&mut tk));
        assert_eq!(
            tk.must_query("select s from coalesce_scope").rows(),
            want.as_slice()
        );
    }
    tk.must_exec("prepare st from 'update coalesce_scope set d=coalesce(?,d) where id=1'");
    tk.must_exec("set @p=3");
    for _ in 0..2 {
        tk.must_exec("execute st using @p");
        assert!(!found_in_plan_cache(&mut tk));
    }
    // Existing functions retain their previous eligibility.
    tk.must_exec("update coalesce_scope set d=greatest(4,d) where id=1");
    tk.must_exec("update coalesce_scope set d=greatest(5,d) where id=1");
    assert!(found_in_plan_cache(&mut tk));
}

/// Go `testNonPreparedCoalesceCrossColumnTypes`.
#[test]
fn non_prepared_coalesce_cross_column_types() {
    for instance in [false, true] {
        for (name, target, fallback, cacheable) in [
            ("decimal", "decimal(20,8)", "decimal(20,8)", true),
            ("integer", "bigint", "bigint", true),
            ("unsigned", "bigint unsigned", "bigint unsigned", true),
            ("precision", "decimal(20,8)", "decimal(19,8)", false),
            ("scale", "decimal(20,8)", "decimal(20,7)", false),
            ("signedness", "bigint unsigned", "bigint", false),
            ("integer_width", "bigint", "int", false),
            ("nullability", "bigint not null", "bigint", false),
            ("string", "varchar(50)", "decimal(20,8)", false),
        ] {
            let mut cached = cache_session(instance);
            let mut fresh = peer(&cached, false);
            cached.must_exec(&format!(
                "create table cached_cross(id int primary key, dst {target}, src {fallback})"
            ));
            fresh.must_exec("create table fresh_cross like cached_cross");
            cached.must_exec("insert into cached_cross values(1,0,7)");
            fresh.must_exec("insert into fresh_cross values(1,0,7)");
            // Include rounding into integer targets, precision changes, and
            // NULL fallback. Compare evaluation warnings as well as rows.
            for shape in ["coalesce({},x.src)", "coalesce({},coalesce(0,x.src))"] {
                for literal in ["1.23456789", "2.34567891", "3.14159", "1", "NULL"] {
                    for run in 0..2 {
                        let assignment = shape.replace("{}", literal);
                        let mut results = Vec::new();
                        let mut warnings = Vec::new();
                        for (i, (tk, table)) in
                            [(&mut cached, "cached_cross"), (&mut fresh, "fresh_cross")]
                                .into_iter()
                                .enumerate()
                        {
                            tk.must_exec(&format!(
                                "update {table} as x set x.dst={assignment} where x.id=1"
                            ));
                            if i == 0 && run == 1 {
                                assert_eq!(
                                    found_in_plan_cache(tk),
                                    cacheable && literal != "NULL",
                                    "instance={instance}/{name} {literal}"
                                );
                            }
                            warnings.push(tk.must_query("show warnings").rows().to_vec());
                            results.push(
                                tk.must_query(&format!("select dst,src from {table}"))
                                    .rows()
                                    .to_vec(),
                            );
                        }
                        assert_eq!(
                            results[1], results[0],
                            "instance={instance}/{name} {literal}"
                        );
                        assert_eq!(
                            warnings[1], warnings[0],
                            "instance={instance}/{name} {literal}"
                        );
                    }
                }
            }
        }
    }
}

/// Go `testNonPreparedCoalesceNested`.
#[test]
fn non_prepared_coalesce_nested() {
    for instance in [false, true] {
        for column_type in [
            "decimal(20,8)",
            "decimal(36,18)",
            "bigint",
            "bigint unsigned",
        ] {
            let mut cached = cache_session(instance);
            let mut fresh = peer(&cached, false);
            cached.must_exec(&format!(
                "create table nested_cached(id int primary key, a {column_type}, b {column_type}, c {column_type}, v decimal(20,8))"
            ));
            fresh.must_exec("create table nested_fresh like nested_cached");
            cached.must_exec("insert into nested_cached values(1,0,null,7,0)");
            fresh.must_exec("insert into nested_fresh values(1,0,null,7,0)");
            for shape in [
                "coalesce({outer},coalesce({inner},b))",
                "coalesce(coalesce({outer},b),coalesce({inner},c))",
                "coalesce({outer},coalesce({inner},coalesce(0,b)))",
            ] {
                for (outer, inner, outside, hit) in [
                    ("1.23456789", "2.34567891", "1.23456789", false),
                    ("2.34567891", "3.45678912", "2.34567", true), // Outside precision shrinks.
                    ("3.45678912", "4.14159", "3.34567", false),   // Inner precision shrinks.
                    ("4.56789123", "5.14159", "4.34567", true),
                    ("5.14159", "6.14159", "5.34567", false), // Outer precision shrinks.
                    ("6.14159", "7.14159", "6.34567", true),
                    ("7.12345678", "8.12345678", "7.34567", true), // Revisit both wide precisions.
                    ("1", "2", "1.34567", false),
                    ("12345", "23456", "2.34567", true), // Integer widths retain compatibility.
                    (
                        "1.123456789012345678",
                        "2.123456789012345678",
                        "1.34567",
                        false,
                    ),
                    (
                        "2.123456789012345678",
                        "3.123456789012345678",
                        "2.34567",
                        true,
                    ),
                ] {
                    let assignment = shape.replace("{outer}", outer).replace("{inner}", inner);
                    let query = format!(" set v={outside},a={assignment} where id=1");
                    cached.must_exec(&format!("update nested_cached{query}"));
                    assert_eq!(
                        found_in_plan_cache(&mut cached),
                        hit,
                        "instance={instance}/{column_type} {query}"
                    );
                    let warnings = cached.must_query("show warnings").rows().to_vec();
                    fresh.must_exec(&format!("update nested_fresh{query}"));
                    assert_eq!(
                        fresh.must_query("show warnings").rows(),
                        warnings.as_slice(),
                        "{query}"
                    );
                    let want = fresh
                        .must_query("select a,b,c,v from nested_fresh")
                        .rows()
                        .to_vec();
                    assert_eq!(
                        cached
                            .must_query("select a,b,c,v from nested_cached")
                            .rows(),
                        want.as_slice(),
                        "{query}"
                    );
                }
            }
        }
    }
}
