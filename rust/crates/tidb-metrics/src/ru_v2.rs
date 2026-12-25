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

//! Go `pkg/metrics/ru_v2.go`: the RU v2 (statement RU) families.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{Counter, CounterVec, Opts};
use std::sync::LazyLock;

fn register<C: prometheus::core::Collector + Clone + 'static>(collector: prometheus::Result<C>) -> C {
    let collector = collector.expect("valid metric definition");
    prometheus::default_registry()
        .register(Box::new(collector.clone()))
        .expect("metric registered once");
    collector
}

/// Go `LblRUV2Unit`.
pub const LBL_RUV2_UNIT: &str = "unit";
/// Go `LblRUV2UnitExprLike`.
pub const LBL_RUV2_UNIT_EXPR_LIKE: &str = "expr_like";
/// Go `LblRUV2UnitExprJSON`.
pub const LBL_RUV2_UNIT_EXPR_JSON: &str = "expr_json";
/// Go `LblRUV2UnitExprRegexp`.
pub const LBL_RUV2_UNIT_EXPR_REGEXP: &str = "expr_regexp";
/// Go `LblRUV2UnitExprHash`.
pub const LBL_RUV2_UNIT_EXPR_HASH: &str = "expr_hash";
/// Go `LblRUV2UnitCPUWork`.
pub const LBL_RUV2_UNIT_CPU_WORK: &str = "cpu_work";
/// Go `LblRUV2UnitScanBytes`.
pub const LBL_RUV2_UNIT_SCAN_BYTES: &str = "scan_bytes";
/// Go `LblRUV2UnitNetBytes`.
pub const LBL_RUV2_UNIT_NET_BYTES: &str = "net_bytes";
/// Go `LblRUV2UnitCrossAZNetBytes`.
pub const LBL_RUV2_UNIT_CROSS_AZ_NET_BYTES: &str = "cross_az_net_bytes";
/// Go `LblRUV2UnitFrontendCompileBytes`.
pub const LBL_RUV2_UNIT_FRONTEND_COMPILE_BYTES: &str = "frontend_compile_bytes";
/// Go `LblRUV2UnitHashStateRows`.
pub const LBL_RUV2_UNIT_HASH_STATE_ROWS: &str = "hash_state_rows";
/// Go `LblRUV2UnitJoinOutputRows`.
pub const LBL_RUV2_UNIT_JOIN_OUTPUT_ROWS: &str = "join_output_rows";
/// Go `LblRUV2UnitWriteStatement`.
pub const LBL_RUV2_UNIT_WRITE_STATEMENT: &str = "write_statement";
/// Go `LblRUV2UnitOperatorNum`.
pub const LBL_RUV2_UNIT_OPERATOR_NUM: &str = "operator_num";
/// Go `LblRUV2UnitWriteKeys`.
pub const LBL_RUV2_UNIT_WRITE_KEYS: &str = "write_keys";
/// Go `LblRUV2UnitWriteBytes`.
pub const LBL_RUV2_UNIT_WRITE_BYTES: &str = "write_bytes";

/// Go `LblSQLType` (`session.go`).
const LBL_SQL_TYPE: &str = "sql_type";
/// Go `LblSQLTypeDDL`.
const LBL_SQL_TYPE_DDL: &str = "ddl";
/// Go `LblEngine`.
const LBL_ENGINE: &str = "engine";
/// Go `LblEngineTiKV`.
const LBL_ENGINE_TIKV: &str = "tikv";
/// Go `LblEngineTiFlash`.
const LBL_ENGINE_TIFLASH: &str = "tiflash";

/// Go `RUV2TTLTotal`.
pub static RUV2_TTL_TOTAL: LazyLock<Counter> = LazyLock::new(|| {
    register(Counter::with_opts(Opts::new(
        "tidb_ruv2_ttl_ru_total",
        "Counter of RU v2 consumption from TTL user-table scans and deletes, including their commits; included in ru_total.",
    )))
});

/// Go `RUV2Total`.
pub static RUV2_TOTAL: LazyLock<Counter> = LazyLock::new(|| {
    register(Counter::with_opts(Opts::new(
        "tidb_ruv2_ru_total",
        "Counter of resource unit consumption for RU v2.",
    )))
});

/// Go `RUV2BySQLType`.
pub static RUV2_BY_SQL_TYPE: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_ruv2_ru_by_sql_type_total",
            "Counter of resource unit consumption by SQL type for RU v2.",
        ),
        &[LBL_SQL_TYPE],
    ))
});

/// Go `RUV2BySQLTypeDDL`.
pub static RUV2_BY_SQL_TYPE_DDL: LazyLock<Counter> = LazyLock::new(|| RUV2_BY_SQL_TYPE.with_label_values(&[LBL_SQL_TYPE_DDL]));

/// Go `RUV2ByEngine`.
pub static RUV2_BY_ENGINE: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_ruv2_ru_by_engine_total",
            "Counter of resource unit consumption by engine for RU v2.",
        ),
        &[LBL_ENGINE],
    ))
});

/// Go `RUV2ByEngineTiKV`.
pub static RUV2_BY_ENGINE_TIKV: LazyLock<Counter> = LazyLock::new(|| RUV2_BY_ENGINE.with_label_values(&[LBL_ENGINE_TIKV]));

/// Go `RUV2Unit`.
pub static RUV2_UNIT: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new("tidb_ruv2_unit_total", "Counter of raw statement units for RU v2."),
        &[LBL_ENGINE, "opclass", LBL_RUV2_UNIT],
    ))
});

/// Go `RUV2Statements`.
pub static RUV2_STATEMENTS: LazyLock<CounterVec> = LazyLock::new(|| {
    register(CounterVec::new(
        Opts::new(
            "tidb_ruv2_statements_total",
            "Counter of RU v2 calculation outcomes in full report mode; success with incomplete evidence remains best effort.",
        ),
        &["status", "reason"],
    ))
});

/// Go's per-type and per-engine counters `InitRUV2Metrics` resolves once.
struct RuV2Counters {
    tidb: Counter,
    tiflash: Counter,
    select: Counter,
    insert: Counter,
    replace: Counter,
    update: Counter,
    delete: Counter,
    commit: Counter,
    analyze: Counter,
    other: Counter,
}

static COUNTERS: LazyLock<RuV2Counters> = LazyLock::new(|| {
    let by_type = |sql_type: &str| RUV2_BY_SQL_TYPE.with_label_values(&[sql_type]);
    RuV2Counters {
        tidb: RUV2_BY_ENGINE.with_label_values(&["tidb"]),
        tiflash: RUV2_BY_ENGINE.with_label_values(&[LBL_ENGINE_TIFLASH]),
        select: by_type("select"),
        insert: by_type("insert"),
        replace: by_type("replace"),
        update: by_type("update"),
        delete: by_type("delete"),
        commit: by_type("commit"),
        analyze: by_type("analyze"),
        other: by_type("other"),
    }
});

/// Go `AddRUV2Results`: records the total, SQL-type and engine results
/// without a label lookup on the statement hot path.
pub fn add_ruv2_results(tikv_ru: f64, tidb_ru: f64, tiflash_ru: f64, total_ru: f64, sql_type: &str) {
    let counters = &*COUNTERS;
    let counter = match sql_type {
        "select" => &counters.select,
        "insert" => &counters.insert,
        "replace" => &counters.replace,
        "update" => &counters.update,
        "delete" => &counters.delete,
        "commit" => &counters.commit,
        "analyze" => &counters.analyze,
        _ => &counters.other,
    };
    RUV2_TOTAL.inc_by(total_ru);
    counter.inc_by(total_ru);
    RUV2_BY_ENGINE_TIKV.inc_by(tikv_ru);
    counters.tidb.inc_by(tidb_ru);
    counters.tiflash.inc_by(tiflash_ru);
}

/// Go `InitRUV2Metrics` + its `MustRegister` calls: materializes every
/// family, as Go's startup does.
pub fn init_ruv2_metrics() {
    LazyLock::force(&RUV2_TTL_TOTAL);
    LazyLock::force(&RUV2_TOTAL);
    LazyLock::force(&RUV2_BY_SQL_TYPE_DDL);
    LazyLock::force(&RUV2_BY_ENGINE_TIKV);
    LazyLock::force(&RUV2_UNIT);
    LazyLock::force(&RUV2_STATEMENTS);
    LazyLock::force(&COUNTERS);
}
