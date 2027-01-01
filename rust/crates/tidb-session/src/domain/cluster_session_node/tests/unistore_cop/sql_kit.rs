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


//! The statement helpers the tests moved off the executor's in-memory tier
//! share (X11): a session in `test`, displayed rows, the error a statement
//! fails with, and Go's `explain format = 'brief'` with plan ids stripped.

use super::*;
use crate::domain::resultset_source::ResultSetSource as _;

pub(super) fn session(stack: &UnistoreClusterStack, connection: u64) -> Session {
    let mut session = stack.factory.open_session(session_context(connection)).expect("session opens");
    rows(&mut session, "use test");
    session
}

/// Runs auto-commit writes optimistically, as a classic kernel does by
/// default (NextGen's `pessimistic-auto-commit` is on), until dropped.
pub(super) struct OptimisticAutoCommit(bool);

impl OptimisticAutoCommit {
    pub(super) fn new() -> Self {
        let on = tidb_config::config_tree::config::get_global_config().pessimistic_txn.pessimistic_auto_commit.load();
        set_pessimistic_auto_commit(false);
        Self(on)
    }
}

impl Drop for OptimisticAutoCommit {
    fn drop(&mut self) {
        set_pessimistic_auto_commit(self.0);
    }
}

pub(super) fn set_pessimistic_auto_commit(on: bool) {
    tidb_config::config_tree::config::update_global(|config| {
        config.pessimistic_txn.pessimistic_auto_commit = tidb_config::config_tree::AtomicBool::new(on);
    });
}

/// A logger that keeps what the process logs while it lives.
pub(super) struct Logged(pub Arc<tidb_log::MemorySink>, #[allow(dead_code, reason = "restores the logger")] Box<dyn std::any::Any>);

impl Logged {
    pub fn new() -> Self {
        let sink = Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
        let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
        Self(sink, Box::new(tidb_log::replace_globals(logger)))
    }

    /// The messages connection `conn` logged since the last call, those of
    /// `wanted` only.
    pub fn take(&self, seen: &mut usize, conn: u64, wanted: &[&str]) -> Vec<String> {
        let text = self.0.string();
        let new = text[*seen..].to_owned();
        *seen = text.len();
        new.lines()
            .filter(|line| line.contains(&format!("[conn={conn}]")))
            .filter_map(|line| wanted.iter().find(|message| line.contains(**message)))
            .map(|message| (*message).to_owned())
            .collect()
    }

    /// The lines of `message` logged so far.
    pub fn lines(&self, message: &str) -> Vec<String> {
        // Text without a space is logged without quotes.
        let logged = if message.contains(' ') { format!("[\"{message}\"]") } else { format!("[{message}]") };
        self.0.string().lines().filter(|line| line.contains(&logged)).map(str::to_owned).collect()
    }
}

pub(super) fn q(tk: &mut Session, sql: &str) -> Vec<Vec<String>> {
    displayed(rows(tk, sql))
}

/// The error a statement fails with, whether it fails while compiling or
/// while its rows are fetched (Go's `tk.ExecToErr` / `QueryToErr`).
pub(super) struct StatementError {
    pub(super) code: u16,
    pub(super) message: String,
}

pub(super) fn error(tk: &mut Session, sql: &str) -> StatementError {
    exec_to_err(tk, sql).unwrap_or_else(|| panic!("{sql}: the statement succeeded"))
}

/// Go `tk.ExecToErr`: the statement's error, if it fails.
pub(super) fn exec_to_err(tk: &mut Session, sql: &str) -> Option<StatementError> {
    let mut result = match tk.node_conn().execute(sql) {
        Ok(result) => result,
        Err(error) => return Some(StatementError { code: error.code, message: error.message }),
    };
    let source = result.source();
    loop {
        match source.next_batch(64) {
            Ok(batch) if batch.is_empty() => break,
            Ok(_) => {}
            Err(error) => {
                let _ = source.close();
                return Some(StatementError { code: error.code, message: error.message });
            }
        }
    }
    if let Err(error) = source.finish() {
        let _ = source.close();
        return Some(StatementError { code: error.code, message: error.message });
    }
    source.close().expect("close");
    None
}

pub(super) fn exec_all(tk: &mut Session, sqls: &[&str]) {
    for sql in sqls {
        rows(tk, sql);
    }
}

pub(super) fn explain_brief(tk: &mut Session, sql: &str) -> Vec<Vec<String>> {
    displayed(rows(tk, &format!("explain format = 'brief' {sql}")))
        .into_iter()
        .map(|mut row| {
            if let Some((name, id)) = row[0].rsplit_once('_') {
                if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
                    row[0] = name.to_owned();
                }
            }
            row
        })
        .collect()
}

/// The brief plan's lines joined by tabs, for substring checks.
pub(super) fn plan_lines(tk: &mut Session, sql: &str) -> Vec<String> {
    explain_brief(tk, sql).into_iter().map(|row| row.join("\t")).collect()
}

/// Runs `sql` and answers the rows it affected.
pub(super) fn affected(tk: &mut Session, sql: &str) -> u64 {
    rows(tk, sql);
    tk.affected_rows()
}

/// The codes of the statement's warnings, from `SHOW WARNINGS`.
pub(super) fn warning_codes(tk: &mut Session) -> Vec<String> {
    q(tk, "SHOW WARNINGS").into_iter().map(|row| row[1].clone()).collect()
}

/// The result set's field metadata as the wire would carry it.
pub(super) fn fields(tk: &mut Session, sql: &str) -> Vec<tidb_executor::adapter::ResultFieldMetadata> {
    let mut result = tk.node_conn().execute(sql).expect(sql);
    let source = result.source();
    let fields = source.fields().expect("fields");
    while !source.next_batch(64).expect("batch").is_empty() {}
    source.finish().expect("finish");
    source.close().expect("close");
    fields
}

/// The result set's column names as the wire would carry them.
pub(super) fn field_names(tk: &mut Session, sql: &str) -> Vec<String> {
    fields(tk, sql).into_iter().map(|field| field.name.to_string()).collect()
}

/// One statement's answer in the form of Go's recorded ones: the rows
/// (columns joined by `|`, rows by `;`), or `ERR code message`. It runs as a
/// connection's does, so SHOW WARNINGS then has the error's row.
pub(super) fn answer(tk: &mut Session, sql: &str) -> String {
    let failed = |code: u16, message: String| format!("ERR {code} {message}").replace('\n', "\\n");
    crate::testkit::commits_land_before_analyze(tk, sql);
    let stmt = match tk.parse_at_statement_boundary(sql) {
        Ok(stmt) => stmt,
        Err(error) => {
            tk.record_parse_failure(&error);
            let error = error.to_mysql_error();
            return failed(error.code, error.message);
        }
    };
    let mut result = match tk.node_conn().execute_stmt(sql, &stmt) {
        Ok(Some(result)) => result,
        Ok(None) => return String::new(),
        Err(error) => return failed(error.code, error.message),
    };
    let source = result.source();
    let mut rows = Vec::new();
    loop {
        match source.next_batch(64) {
            Ok(batch) if batch.is_empty() => break,
            Ok(batch) => rows.extend(batch),
            Err(error) => {
                let _ = source.close();
                return failed(error.code, error.message);
            }
        }
    }
    if let Err(error) = source.finish().and_then(|()| source.close()) {
        return failed(error.code, error.message);
    }
    let rows: Vec<String> = displayed(rows).into_iter().map(|row| row.join("|")).collect();
    rows.join(";").replace('\n', "\\n")
}

/// `text` with the digits after each `ts: ` replaced by `N` (`arguments: ` is
/// another word).
fn mask_timestamps(text: &str) -> String {
    let mut parts = text.split("ts: ");
    let mut masked = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let rest = part.trim_start_matches(|c: char| c.is_ascii_digit());
        let timestamp = !masked.ends_with(|c: char| c.is_ascii_alphabetic()) && rest.len() < part.len();
        masked.push_str(if timestamp { "ts: N" } else { "ts: " });
        masked.push_str(if timestamp { rest } else { part });
    }
    masked
}

/// The recorder's `schema diffs`: what `updateSchemaVersion` stored since the
/// last call, each object id as the order it was first seen in.
struct SchemaDiffs {
    version: i64,
    ids: Vec<i64>,
}

impl SchemaDiffs {
    fn id(&mut self, id: i64) -> String {
        if id <= 0 {
            return id.to_string();
        }
        let seen = self.ids.iter().position(|seen| *seen == id).unwrap_or_else(|| {
            self.ids.push(id);
            self.ids.len() - 1
        });
        format!("#{}", seen + 1)
    }

    fn next(&mut self, tk: &mut Session) -> String {
        let domain = tk.domain_services().unwrap().domain.upgrade().unwrap();
        let ts = domain.transactions.store().get_oracle().get_timestamp().unwrap();
        let mut meta = domain.get_snapshot_meta(ts);
        let from = self.version + 1;
        let stored = tidb_infoschema::cluster_catalog::with_meta_reader(&mut meta, |reader| {
            let versions = from..=reader.get_schema_version()?;
            versions.map(|version| reader.schema_diff(version)).collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
        self.version += stored.len() as i64;
        let mut out = Vec::new();
        for diff in stored {
            let Some(diff) = diff else {
                out.push("none".to_owned());
                continue;
            };
            let mut text = format!("{} {}/{}", diff.action_type.0, self.id(diff.schema_id), self.id(diff.table_id));
            text += &format!(" from {}/{}", self.id(diff.old_schema_id), self.id(diff.old_table_id));
            if !diff.sub_action_types.is_empty() {
                let types: Vec<String> = diff.sub_action_types.iter().map(|action| action.0.to_string()).collect();
                text += &format!(" sub [{}]", types.join(" "));
            }
            if diff.regenerate_schema_map {
                text += " regenerate";
            }
            if diff.read_table_from_meta {
                text += " from-meta";
            }
            for option in diff.affected_options.iter_deref() {
                let option = option.read();
                text += &format!(" + {}/{}", self.id(option.schema_id), self.id(option.table_id));
                text += &format!(" from {}/{}", self.id(option.old_schema_id), self.id(option.old_table_id));
            }
            out.push(text);
        }
        out.join(";")
    }
}

/// New collations are off, as on a cluster that was bootstrapped with
/// `new_collations_enabled_on_first_bootstrap = false`, until it is dropped.
pub(super) struct OldCollations(bool);

impl OldCollations {
    pub(super) fn enter() -> Self {
        let previous = Self(tidb_datatype::new_collation_enabled());
        tidb_datatype::set_new_collation_enabled_for_test(false);
        previous
    }
}

impl Drop for OldCollations {
    fn drop(&mut self) {
        tidb_datatype::set_new_collation_enabled_for_test(self.0);
    }
}

/// Replays the section `## name` of `recorded`, statements each followed by
/// Go's `=> RS rows` (in any order), `=> ROWS rows` (in this order) or
/// `=> ERR code message`; one without an answer line succeeds. A
/// `=> NEXTGEN ` line gives the answer of Go's NextGen build where it is
/// another one (`OK` for success). Timestamps in an error's text are not
/// compared. The statement `last message` gives the OK packet's text of the
/// statement before it. The statement `tiflash replica T` gives table T an available
/// TiFlash replica, on a store with a mock TiFlash node. A section that starts
/// with the statement `old collations` runs with new collations off.
pub(super) fn replay_go_answers(recorded: &str, name: &str) {
    const TIFLASH_REPLICA: &str = "tiflash replica ";
    let mut lines = recorded.lines().skip_while(|line| line.strip_prefix("## ") != Some(name)).skip(1).peekable();
    let mut section = lines.clone().take_while(|line| !line.starts_with("## "));
    // As Go's recovery tests do: the emulated GC deletes a dropped object's
    // ranges at any moment, and a recovery that removes the same rows then
    // conflicts, is retried and skips a schema version.
    tidb_ddl_util::emulator_gc_disable();
    let stack = if section.any(|line| line.starts_with(TIFLASH_REPLICA)) {
        super::tiflash_partition::tiflash_stack(1)
    } else {
        cop_backed_stack().0
    };
    let _restore = lines.next_if_eq(&"old collations").map(|_| OldCollations::enter());
    let mut tk = session(&stack, 910);
    assert!(lines.peek().is_some(), "no section {name}");
    let mut differences = Vec::new();
    let mut previous = "";
    let mut diffs = SchemaDiffs { version: 0, ids: Vec::new() };
    diffs.next(&mut tk);
    diffs.ids.clear();
    while let Some(sql) = lines.next_if(|line| !line.starts_with("## ")) {
        if let Some(table) = sql.strip_prefix(TIFLASH_REPLICA) {
            rows(&mut tk, &format!("alter table {table} set tiflash replica 1"));
            super::mpp_execution::replica_available(&stack, &mut tk, table);
            continue;
        }
        let mut expected = lines.next_if(|line| line.starts_with("=> ") && !line.starts_with("=> NEXTGEN ")).map(str::to_owned);
        if let Some(next_gen) = lines.next_if(|line| line.starts_with("=> NEXTGEN ")) {
            if tidb_config_kerneltype::is_next_gen() {
                expected = Some(next_gen.replacen("NEXTGEN ", "", 1)).filter(|answer| answer != "=> OK");
            }
        }
        let expected = expected.as_deref();
        let got = if sql == "schema diffs" {
            diffs.next(&mut tk)
        } else if sql == "last message" {
            tk.statement_message().to_owned()
        } else {
            mask_timestamps(&answer(&mut tk, sql))
        };
        let same = match expected {
            Some(expected) if expected.starts_with("=> RS ") => {
                // The recorder sorts the rows.
                let rows = |text: &str| {
                    let mut rows: Vec<String> = text.split(';').map(str::to_owned).collect();
                    rows.sort_unstable();
                    rows
                };
                rows(&expected["=> RS ".len()..]) == rows(&got)
            }
            Some(expected) if expected.starts_with("=> ROWS ") => expected["=> ROWS ".len()..] == got,
            Some(expected) => expected[3..] == got,
            None => !got.starts_with("ERR "),
        };
        if !same {
            differences.push(format!("{sql} (after: {previous})\n    go:   {}\n    rust: {got}", expected.map_or("OK", |expected| &expected[3..])));
        }
        previous = sql;
    }
    assert!(differences.is_empty(), "{name}: {} differences\n{}", differences.len(), differences.join("\n"));
}

/// One test for each named section of a file of Go's recorded answers.
macro_rules! go_answers {
    ($file:literal: $($(#[$doc:meta])* $name:ident,)*) => {
        $($(#[$doc])* #[test] fn $name() {
            super::sql_kit::replay_go_answers(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/", $file)), stringify!($name));
        })*
    };
}
pub(super) use go_answers;

pub(crate) fn sorted(tk: &mut Session, sql: &str) -> Vec<String> {
    let mut out = q(tk, sql).into_iter().map(|row| row.join(" ")).collect::<Vec<_>>();
    out.sort();
    out
}

pub(crate) fn login(stack: &UnistoreClusterStack, users: &ConfiguredUserStore, user: &str, connection_id: u64) -> Session {
    let identity = users
        .authenticate_native(
            user,
            "127.0.0.1",
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("{user} logs in"));
    let mut session = stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(connection_id, identity))
        .unwrap();
    rows(&mut session, "USE test");
    session
}
