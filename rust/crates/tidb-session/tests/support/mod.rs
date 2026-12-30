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

//! Shared SQL result rendering for the session integration suites.
//!
//! Go's pkg/testkit owns query/result helpers centrally. These helpers retain
//! the existing Rust suites' distinct rendering and error expectations; they
//! are not a complete transcreation of that package.

pub mod testkit;

use std::collections::BTreeMap;

use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaPairs, MetaSnapshot};
use tidb_session::mysql_bootstrap::BootstrapLayout;
use tidb_datatype::Datum;
use tidb_session::{Session, StmtResult};
use tidb_infoschema::TableEntry;
use testkit::TestKit;

pub fn execute(session: &mut Session, sql: &str) -> String {
    match session.run(sql) {
        Ok(tidb_session::StmtResult::Affected(n)) => format!("affected {n}"),
        Ok(_) => "done".to_owned(),
        Err(e) => format!("ERR {}", e.to_string()),
    }
}

pub fn debug_rows(session: &mut Session, sql: &str) -> String {
    match session.run(sql).unwrap() {
        tidb_session::StmtResult::Rows(rows) => rows
            .into_iter()
            .map(|row| {
                row.iter()
                    .map(|d| format!("{d:?}"))
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join(";"),
        other => panic!("expected rows, got {other:?}"),
    }
}

pub fn first_debug(session: &mut Session, sql: &str) -> String {
    match session.run(sql).unwrap() {
        tidb_session::StmtResult::Rows(rows) => format!("{:?}", rows[0][0]),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// `Int(1)` is `i:1`, a string `s:a`, NULL `Null`: values by type.
pub fn tagged(datum: &Datum) -> String {
    match datum {
        Datum::Int(v) => format!("i:{v}"),
        Datum::UInt(v) => format!("u:{v}"),
        Datum::Real(v) => format!("f:{v}"),
        Datum::Decimal(v) => format!("d:{}", v.to_string()),
        Datum::String(v) => format!("s:{}", String::from_utf8_lossy(v.bytes())),
        Datum::Json(v) => format!("j:{v}"),
        other => format!("{other:?}"),
    }
}

/// Plain numbers, quoted strings and `NULL`.
pub fn quoted(datum: &Datum) -> String {
    match datum {
        Datum::String(v) => format!("'{}'", String::from_utf8_lossy(v.bytes())),
        Datum::Null => "NULL".to_owned(),
        other => text(other),
    }
}

/// Plain numbers and strings.
pub fn text(datum: &Datum) -> String {
    match datum {
        Datum::Int(v) => v.to_string(),
        Datum::UInt(v) => v.to_string(),
        Datum::Bytes(v) => String::from_utf8_lossy(v).into_owned(),
        Datum::String(v) => String::from_utf8_lossy(v.bytes()).into_owned(),
        other => format!("{other:?}"),
    }
}

/// The rows of `sql`, cell by cell.
pub fn cells(session: &mut Session, sql: &str, cell: impl Fn(&Datum) -> String) -> Vec<Vec<String>> {
    match session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}")) {
        StmtResult::Rows(rows) => rendered(rows, cell),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn rendered(rows: Vec<Vec<Datum>>, cell: impl Fn(&Datum) -> String) -> Vec<Vec<String>> {
    rows.iter().map(|row| row.iter().map(&cell).collect()).collect()
}

/// The rows of `sql`, each its cells joined by `between`.
pub fn lines(session: &mut Session, sql: &str, cell: impl Fn(&Datum) -> String, between: &str) -> Vec<String> {
    cells(session, sql, cell).iter().map(|row| row.join(between)).collect()
}

/// The rows of `sql`, the count of the rows it wrote, `done`, or the first
/// `limit` bytes of its error.
fn tried(session: &mut Session, sql: &str, cell: impl Fn(&Datum) -> String, limit: usize) -> String {
    match session.run(sql) {
        Ok(StmtResult::Rows(rows)) => {
            rendered(rows, cell).iter().map(|row| row.join("|")).collect::<Vec<_>>().join(";")
        }
        Ok(_) => "done".to_owned(),
        Err(error) => {
            let error = error.to_string();
            format!("ERR {}", &error[..limit.min(error.len())])
        }
    }
}

pub fn tagged_rows(session: &mut Session, sql: &str) -> String {
    lines(session, sql, tagged, "|").join(";")
}

pub fn quoted_rows(session: &mut Session, sql: &str) -> String {
    lines(session, sql, quoted, "|").join(";")
}

pub fn text_rows(session: &mut Session, sql: &str) -> String {
    lines(session, sql, text, "|").join(";")
}

pub fn quoted_list(session: &mut Session, sql: &str) -> Vec<String> {
    lines(session, sql, quoted, "|")
}

pub fn text_list(session: &mut Session, sql: &str) -> Vec<String> {
    lines(session, sql, text, "|")
}

/// As [`quoted_rows`], for a query that names no order.
pub fn sorted_rows(session: &mut Session, sql: &str) -> String {
    let mut rows = quoted_list(session, sql);
    rows.sort();
    rows.join(";")
}

/// Every cell on its own line.
pub fn text_lines(session: &mut Session, sql: &str) -> String {
    lines(session, sql, text, "\n").join("\n")
}

pub fn try_tagged(session: &mut Session, sql: &str) -> String {
    tried(session, sql, tagged, usize::MAX)
}

/// `affected 2`, tagged rows, `done`, or `ERR` and the whole text.
pub fn affected_or_tagged(session: &mut Session, sql: &str) -> String {
    match session.run(sql) {
        Ok(tidb_session::StmtResult::Affected(n)) => format!("affected {n}"),
        Ok(tidb_session::StmtResult::Rows(rows)) => {
            rows.iter().map(|row| row.iter().map(tagged).collect::<Vec<_>>().join("|")).collect::<Vec<_>>().join(";")
        }
        Ok(_) => "done".to_owned(),
        Err(e) => format!("ERR {e}"),
    }
}

pub fn try_tagged_60(session: &mut Session, sql: &str) -> String {
    tried(session, sql, tagged, 60)
}

pub fn try_tagged_70(session: &mut Session, sql: &str) -> String {
    tried(session, sql, tagged, 70)
}

/// The error of `sql`.
pub fn error(session: &mut Session, sql: &str) -> String {
    session.run(sql).expect_err(sql).to_string()
}

/// Go `tbl.Meta().ForeignKeys` (the public ones), in the shapes the
/// assertions read.
#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(crate) struct ForeignKeyView {
    pub(crate) version: i64,
    pub(crate) name: String,
    pub(crate) cols: Vec<String>,
    pub(crate) ref_schema: String,
    pub(crate) ref_table: String,
    pub(crate) ref_cols: Vec<String>,
    pub(crate) on_delete: tidb_ast::ReferOptionType,
    pub(crate) on_update: tidb_ast::ReferOptionType,
}

pub(crate) fn foreign_keys(table: &tidb_table::tables::TableCommon) -> Vec<ForeignKeyView> {
    let names = |names: Vec<tidb_ast::CiString>| -> Vec<String> {
        names.iter().map(|name| name.original().to_owned()).collect()
    };
    table
        .meta()
        .read()
        .foreign_keys
        .iter_deref()
        .map(|fk| fk.read().clone())
        .filter(|fk| fk.state == tidb_model::SchemaState::PUBLIC)
        .map(|fk| ForeignKeyView {
            version: fk.version,
            name: fk.name.original().to_owned(),
            cols: names(fk.cols.snapshot()),
            ref_schema: fk.ref_schema.original().to_owned(),
            ref_table: fk.ref_table.original().to_owned(),
            ref_cols: names(fk.ref_cols.snapshot()),
            on_delete: fk.on_delete.into(),
            on_update: fk.on_update.into(),
        })
        .collect()
}

/// Go `getTableInfoReferredForeignKeys`: the constraints in the domain's
/// current schema that name `db.table` as their referenced table (computed
/// on demand here; see the sibling `fk_create_meta_info_source` module doc).
pub(crate) fn referred_foreign_keys(tk: &TestKit, db: &str, table: &str) -> Vec<(String, String, ForeignKeyView)> {
    let catalog = tk.info_schema();
    let mut found = Vec::new();
    for child_db in catalog.database_names() {
        let Some(tables) = catalog.table_names(&child_db) else {
            continue;
        };
        for child_table in tables {
            let Some(TableEntry::Kv(child)) = catalog.table_in(&child_db, &child_table) else {
                continue;
            };
            for foreign_key in foreign_keys(&child) {
                if foreign_key.ref_schema.eq_ignore_ascii_case(db)
                    && foreign_key.ref_table.eq_ignore_ascii_case(table)
                {
                    found.push((child_db.clone(), child_table.clone(), foreign_key.clone()));
                }
            }
        }
    }
    found
}

/// The bootstrap's DDL history, read with SQL (Go `GetAllHistoryDDLJobs`).
pub(crate) fn history_jobs(store: &mut MetaStore) -> Vec<tidb_model::Job> {
    tidb_session::ddl_session_pool::recorded::RecordedDdlSession::new(
        store,
        std::sync::Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
    )
    .unwrap()
    .history_jobs()
    .unwrap()
}

/// The `m` and `t` keys of a store.
#[derive(Clone, Default)]
pub(crate) struct MetaStore {
    pub(crate) pairs: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MetaSnapshot for MetaStore {
    fn get(&mut self, raw_key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        Ok(self.pairs.get(raw_key).cloned())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        Ok(self
            .pairs
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }
}

/// What a fresh store holds once Go's `bootstrap(s)` ran on it in `layout`.
pub(crate) fn bootstrapped_with(layout: BootstrapLayout) -> MetaStore {
    use tidb_infoschema_issyncer::real_tikv_catalog::loader_snapshot;
    let timeout = std::time::Duration::from_secs(20);
    tidb_session::bootstrap_publish::override_layout_on_this_thread(Some(layout));
    let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
    tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).expect("a fresh store bootstraps");
    tidb_session::bootstrap_publish::override_layout_on_this_thread(None);
    let version = tidb_kv::kv_storage::Storage::current_version(&opener).unwrap();
    let mut snapshot = loader_snapshot(&opener, version);
    let pairs = [b"m", b"t"].into_iter().flat_map(|prefix| snapshot.scan_prefix(prefix).unwrap()).collect();
    MetaStore { pairs }
}

/// Runs each statement.
pub fn run_all(session: &mut tidb_session::Session, statements: &[&str]) {
    for sql in statements {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
}

/// `t` with a checked stored column `b` twice its column `a`.
pub fn create_checked_generated(session: &mut tidb_session::Session) {
    run_all(session, &[
        "set global tidb_enable_check_constraint = on",
        "create table t (id int primary key, a int, b int as (a * 2) stored, check (b >= 0))",
    ]);
}

/// `t` with a check on `b` and one on `c`, the second `enforced` or not.
pub fn create_two_checks(session: &mut tidb_session::Session, enforced: &str) {
    let create = format!("create table t (a int primary key, b int, c int, \
        constraint chk_b check (b > 0), constraint chk_c check (c < 0) {enforced})");
    run_all(session, &["set global tidb_enable_check_constraint = on", &create]);
}

/// Parents 1 and 2 with three children, whose key does `action` on delete.
pub fn create_family(session: &mut tidb_session::Session, action: &str) {
    let child = format!("create table c (id int primary key, pid int, foreign key (pid) references p(id) on delete {action})");
    run_all(session, &[
        "create table p (id int primary key)",
        &child,
        "insert into p values (1), (2)",
        "insert into c values (1, 1), (2, 1), (3, 2)",
    ]);
}
