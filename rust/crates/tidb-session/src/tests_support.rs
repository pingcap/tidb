//! Shared test fixtures and helpers used across the tidb-session test modules.
#![cfg(test)]

use crate::*;

/// The single value a one-column, one-row query returns, as text.
pub(crate) fn scalar_text(session: &mut Session, sql: &str) -> Option<String> {
    match session.run(sql).unwrap() {
        StmtResult::Rows(rows) => rows[0][0].text(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// One result cell as the text a client reads off the wire.
///
/// NULL is the only value that can produce `"NULL"`.
pub(crate) fn cell_text(value: &Datum) -> String {
    if value.is_null() {
        return "NULL".to_owned();
    }
    // A datum the wire cannot render (MinNotNull / MaxValue) is a bug at the
    // producing site, not something to paper over as NULL.
    value.text().unwrap_or_else(|| panic!("cannot render {value:?} as a result cell"))
}

/// Go `require.True(t, ErrX.Equal(err))` with `require.EqualError`: the
/// statement failed with Go's `proto`, raised with `args`.
#[track_caller]
pub(crate) fn assert_go_error<T: std::fmt::Debug>(
    result: Result<T, DriverError>,
    proto: &tidb_terror::TerrorError,
    args: &[tidb_mysql::errors::FormatArg],
) {
    let error = result.expect_err("the statement must fail");
    assert!(error.equal(proto), "{error:?}");
    assert_eq!(
        error.to_string(),
        DriverError::from(proto.gen_with_stack_by_args(args)).to_string()
    );
}

/// The MySQL error code a refused statement answers with, which is what Go's
/// tests check (`MustGetErrCode`): the typed Rust error behind it differs
/// between the in-process tier and a session on the store.
pub(crate) fn err_code<T: std::fmt::Debug>(result: Result<T, DriverError>) -> u16 {
    result.unwrap_err().to_mysql_error().code
}

/// Asserts a refusal by the code and message the client reads (Go's
/// `require.EqualError` on a `*terror.Error`), not by the Rust error type.
#[track_caller]
pub(crate) fn assert_err<T: std::fmt::Debug>(
    result: Result<T, DriverError>,
    code: u16,
    message: &str,
) {
    let error = result.unwrap_err().to_mysql_error();
    assert_eq!((error.code, error.message.as_str()), (code, message));
}

/// The table-data requests a statement sent its store, by kind: what Go's
/// tests read off the store's RPC client (a point get is one `Get`, a batch
/// point get one `BatchGet`, a reader coprocessor requests).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StoreRequests {
    pub(crate) gets: usize,
    pub(crate) batch_gets: usize,
    pub(crate) coprocessor: usize,
}

/// Runs `body` on `session` and counts the requests for table data (keys of
/// the `t` prefix) its store received meanwhile; the node's own reads of
/// meta keys, and its background internal SQL over the `mysql` system tables
/// (statistics, DDL notifier, MDL), are not the statement's.
pub(crate) fn store_requests<R>(
    session: &mut Session,
    body: impl FnOnce(&mut Session) -> R,
) -> (R, StoreRequests) {
    use tikv_client::proto::{coprocessor, kvrpcpb};
    let counted = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(StoreRequests::default()));
    let recorder = std::sync::Arc::clone(&counted);
    let catalog = tidb_telemetry::Session::info_schema(&*session);
    session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
        let any = request.as_any();
        // Go `rowcodec.RemoveKeyspacePrefix`: the transport hook sees API V2 wire keys.
        let table_key = |key: &[u8]| {
            let key = tidb_rowcodec::remove_keyspace_prefix(
                key, tidb_config_kerneltype::is_classic(), true, false,
            );
            key.first() == Some(&b't')
                && !catalog
                    .table_by_id(tidb_tablecodec::table_key::decode_table_id(key))
                    .is_some_and(|(schema, _)| schema.eq_ignore_ascii_case("mysql"))
        };
        let mut counted = recorder.lock().unwrap();
        if let Some(get) = any.downcast_ref::<kvrpcpb::GetRequest>() {
            if table_key(&get.key) {
                counted.gets += 1;
            }
        } else if let Some(get) = any.downcast_ref::<kvrpcpb::BatchGetRequest>() {
            if get.keys.iter().any(|key| table_key(key)) {
                counted.batch_gets += 1;
            }
        } else if let Some(request) = any.downcast_ref::<coprocessor::Request>() {
            if request.ranges.iter().any(|range| table_key(&range.start)) {
                counted.coprocessor += 1;
            }
        }
    })));
    let result = body(session);
    session.set_store_send_hook(None);
    let counted = *counted.lock().unwrap();
    (result, counted)
}

/// RENAME TABLE, checked against captured TiDB behavior.
/// A result's rows as text, so an assertion does not depend on which
/// datum kind the codec hands back for a given column type.
pub(crate) fn row_text(result: Result<StmtResult, DriverError>) -> Vec<Vec<String>> {
    match result.unwrap() {
        StmtResult::Rows(rows) => rows
            .into_iter()
            .map(|row| row.iter().map(cell_text).collect())
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// The warnings the last statement left, as `(code, message)`.
pub(crate) fn warnings_of(session: &Session) -> Vec<(u16, String)> {
    session
        .warnings()
        .iter()
        .map(|w| (w.code(), w.message().to_owned()))
        .collect()
}

/// The `Create Table` text of one table.
/// The `Create Policy` column of `SHOW CREATE PLACEMENT POLICY`.
pub(crate) fn show_create_policy(session: &mut Session, policy: &str) -> String {
    match session
        .run_with_columns(&format!("SHOW CREATE PLACEMENT POLICY {policy}"))
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => rows[0][1].text().unwrap(),
        other => panic!("expected rows, got {other:?}"),
    }
}

pub(crate) fn show_create(session: &mut Session, table: &str) -> String {
    match session
        .run_with_columns(&format!("SHOW CREATE TABLE {table}"))
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => rows[0][1].text().unwrap(),
        other => panic!("expected rows, got {other:?}"),
    }
}

/// The fixture the captured `LATERAL` cases run against: `s` has a
/// different number of rows per key (2, 1, 3), so a per-outer-row
/// re-evaluation is visibly different from any single inner run.
pub(crate) fn lateral_session() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    session.run("CREATE TABLE s (k BIGINT, v BIGINT)").unwrap();
    session
        .run("INSERT INTO s VALUES (1,100),(1,101),(2,200),(3,300),(3,301),(3,302)")
        .unwrap();
    session.run("CREATE TABLE u (a BIGINT, z BIGINT)").unwrap();
    session.run("INSERT INTO u VALUES (1,7),(2,8)").unwrap();
    session
}

/// The two tables the captured semi-join cases run against.
pub(crate) fn semi_join_session() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE t1 (id INT, v INT)").unwrap();
    session.run("CREATE TABLE t2 (t1_id INT, w INT)").unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,10),(2,20),(3,30),(4,NULL)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (1,10),(1,5),(2,25),(2,NULL),(3,30)")
        .unwrap();
    session
}

/// A session seeded with the ranking-window fixture: duplicate `v` values
/// inside each `g` group, so ties are exercised in every direction.
pub(crate) fn window_session() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE t (g BIGINT, v BIGINT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,10),(1,20),(1,20),(1,30),(1,40),(2,5),(2,5),(2,7)")
        .unwrap();
    session
}

/// A result's column names and rows as text, matching how the captured
/// Go output above prints them.
pub(crate) fn query_text(session: &mut Session, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let (columns, rows) = query_rows(session, sql);
    (
        columns,
        rows.into_iter()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        Datum::Null => "<nil>".to_owned(),
                        Datum::Int(v) => v.to_string(),
                        other => other.text().unwrap_or_default(),
                    })
                    .collect()
            })
            .collect(),
    )
}

/// Go `session.ExecuteStmt` for one query, its record set drained through
/// `Next` and closed: the column names and the rows.
pub(crate) fn query_rows(session: &mut Session, sql: &str) -> (Vec<String>, Vec<Vec<Datum>>) {
    use crate::domain::resultset_source::ResultSetSource;
    let mut result = execute_stmt(session, sql).unwrap_or_else(|| panic!("{sql} answers rows"));
    let source = result.source();
    let columns = source
        .fields()
        .unwrap()
        .into_iter()
        .map(|field| field.name.to_string())
        .collect();
    let mut rows = Vec::new();
    loop {
        let batch = source.next_batch(1024).unwrap();
        if batch.is_empty() {
            break;
        }
        rows.extend(batch);
    }
    source.finish().unwrap();
    source.close().unwrap();
    (columns, rows)
}

/// Go `clientConn.handleStmtPrepare`: the binary protocol's PREPARE.
pub(crate) fn prepare_binary(
    session: &mut Session,
    sql: &str,
) -> crate::domain::session_api::PreparedGeneral {
    session.node_conn().prepare_general(sql).unwrap()
}

/// Go `clientConn.handleStmtExecute` with integer parameters: the rows of a
/// query, drained and closed, or the affected count of a write.
pub(crate) fn execute_binary(
    session: &mut Session,
    prepared: &crate::domain::session_api::PreparedGeneral,
    params: &[i64],
) -> StmtOutput {
    use crate::domain::resultset_source::ResultSetSource;
    use crate::domain::session_api::GeneralExecuteOutcome;
    let values: Vec<_> = params
        .iter()
        .map(|value| tidb_param::PreparedValue::SignedLongLong(*value))
        .collect();
    match session.node_conn().execute_general(prepared, &values).unwrap() {
        GeneralExecuteOutcome::Write(outcome) => StmtOutput::Affected(outcome.affected_rows),
        GeneralExecuteOutcome::Rows(mut result) => {
            let source = result.source();
            let columns = source
                .fields()
                .unwrap()
                .into_iter()
                .zip(source.field_types().to_vec())
                .map(|(field, field_type)| (field.name.to_string(), field_type))
                .collect();
            let mut rows = Vec::new();
            loop {
                let batch = source.next_batch(1024).unwrap();
                if batch.is_empty() {
                    break;
                }
                rows.extend(batch);
            }
            source.finish().unwrap();
            source.close().unwrap();
            StmtOutput::Rows { columns, rows }
        }
    }
}

/// Go `session.ExecuteStmt`: one statement through the session, a query's
/// record set left open for the caller.
pub(crate) fn execute_stmt<'a>(
    session: &'a mut Session,
    sql: &str,
) -> Option<crate::domain::session_api::QueryResult<'a>> {
    let stmt = session.parse_at_statement_boundary(sql).unwrap();
    session.node_conn().execute_stmt(sql, &stmt).unwrap()
}

pub(crate) fn collect_record_set(execution: StatementExecution<'_>) -> StmtOutput {
    match execution {
        StatementExecution::Complete(output) => output,
        StatementExecution::Rows(mut result) => {
            let columns = result.columns().to_vec();
            let types = columns.iter().map(|(_, ty)| ty.clone()).collect::<Vec<_>>();
            let mut req = result.new_chunk();
            let mut rows = Vec::new();
            loop {
                result.next(&mut req).unwrap();
                if req.num_rows() == 0 {
                    break;
                }
                for index in 0..req.num_rows() {
                    rows.push(req.get_row(index).get_datum_row(&types));
                }
            }
            result.finish().unwrap();
            result.close().unwrap();
            StmtOutput::Rows { columns, rows }
        }
    }
}

/// A session with `t`, `s` and the views the captures were taken over.
pub(crate) fn view_session() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
    session
        .run("CREATE TABLE s (a BIGINT, c VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO s VALUES (1, 'x'), (2, 'y')")
        .unwrap();
    session.run("CREATE VIEW v AS SELECT a, b FROM t").unwrap();
    session
        .run("CREATE VIEW v2(a2) AS SELECT a FROM t")
        .unwrap();
    session
        .run("CREATE VIEW v3 AS SELECT * FROM v WHERE b > 10")
        .unwrap();
    session
}

/// The fixture the value-measured `RANGE` frame captures ran over: keys
/// with a TIE (`3,3`) and a GAP (`3 -> 7`), which is what separates a
/// value frame from a positional one.
pub(crate) fn range_session() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ri (g BIGINT, k BIGINT, v BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO ri VALUES (1,1,10),(1,3,20),(1,3,30),(1,7,40),(1,8,50)")
        .unwrap();
    session
}

/// The fixture the `RANGE ... INTERVAL` captures ran over: a DATETIME
/// key with a sub-day step, a TIE, a multi-day GAP, and a second
/// partition.
pub(crate) fn interval_session() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE td (g BIGINT, k DATETIME, v BIGINT)")
        .unwrap();
    session
        .run(
            "INSERT INTO td VALUES \
                 (1,'2020-01-01 00:00:00',10),(1,'2020-01-01 12:00:00',20), \
                 (1,'2020-01-02 00:00:00',30),(1,'2020-01-02 00:00:00',40), \
                 (1,'2020-01-05 00:00:00',50),(2,'2020-01-01 00:00:00',60)",
        )
        .unwrap();
    session
}

/// A session with a GLOBAL-scope privilege registry attached, over a
/// fresh store. Root is bootstrapped with every privilege, as a Go
/// testkit store's root is.
pub(crate) fn session_with_privileges() -> Session {
    Session::on_accounts(&tidb_privilege::PrivilegeRegistry::default())
}

/// A session on `registry` with NO authenticated identity, and therefore
/// unrestricted -- the in-process shape the server's own bootstrap uses.
///
/// The privilege gates on `CREATE USER`/`GRANT` exist to stop an
/// AUTHENTICATED session escalating itself, so a test that merely needs the
/// rows to exist provisions them from here rather than from the session
/// under test, exactly as a real deployment provisions them before anybody
/// logs in.
pub(crate) fn bootstrap_session(registry: &tidb_privilege::PrivilegeRegistry) -> Session {
    Session::on_accounts(registry)
}

/// A connection to `registry` authenticated as `user`@`host`, over a fresh
/// catalog. [`session_as`] is the same thing on a catalog the caller owns.
pub(crate) fn authenticated_session(
    registry: &tidb_privilege::PrivilegeRegistry,
    user: &str,
    host: &str,
) -> Session {
    let mut session = Session::on_accounts(registry);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated(user, host, user, host));
    session.attach_privileges(registry.clone());
    session
}

/// A second connection to the same server, authenticated as `user`@`host`.
///
/// The identity is installed BEFORE the registry, which is the order that
/// makes the account's DEFAULT roles activate -- exactly as Go's `Auth`
/// does at login.
pub(crate) fn session_as(
    registry: &tidb_privilege::PrivilegeRegistry,
    catalog: SharedCatalog,
    user: &str,
    host: &str,
) -> Session {
    let mut session = Session::with_catalog(catalog);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated(user, host, user, host));
    session.attach_privileges(registry.clone());
    session
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stored temporal value must never read back as the text `NULL`.
    #[test]
    fn a_temporal_column_renders_its_value_not_null() {
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (d DATE, dt DATETIME, ts TIMESTAMP, tm TIME)")
            .unwrap();
        session
            .run(
                "INSERT INTO t VALUES \
                 ('2020-01-01','2020-01-01 10:20:30','2020-01-01 10:20:30','10:20:30')",
            )
            .unwrap();
        assert_eq!(
            row_text(session.run("SELECT * FROM t")),
            vec![vec![
                "2020-01-01".to_owned(),
                "2020-01-01 10:20:30".to_owned(),
                "2020-01-01 10:20:30".to_owned(),
                "10:20:30".to_owned(),
            ]]
        );
        assert_eq!(
            row_text(session.run("SELECT COUNT(d) FROM t")),
            vec![vec!["1"]]
        );
        assert_eq!(
            row_text(session.run("SELECT d FROM t WHERE d = '2020-01-01'")),
            vec![vec!["2020-01-01"]]
        );
        // A real NULL still reads as NULL, which is the only value that may.
        session
            .run("INSERT INTO t VALUES (NULL,NULL,NULL,NULL)")
            .unwrap();
        assert_eq!(
            row_text(session.run("SELECT d FROM t WHERE d IS NULL")),
            vec![vec!["NULL"]]
        );
    }
}

/// Serialises the tests that publish or assert on a PROCESS-wide switch
/// (Go's `vardef.EnableMDL`, `vardef.EnableTTLJob`): a `SET GLOBAL` of the
/// switch, and a load or replacement of a whole GLOBAL table (which
/// republishes every switch from it), must not interleave with a test that
/// reads the switch back.
pub(crate) fn process_switch_tests() -> tidb_goruntime::sync::MutexGuard<'static, ()> {
    static LOCK: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());
    LOCK.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Session {
    /// Prepares `sql` and executes it once with `values`, as a client's
    /// `COM_STMT_PREPARE` and `COM_STMT_EXECUTE` do.
    pub(crate) fn run_with_params(
        &mut self,
        sql: &str,
        values: &[tidb_param::PreparedValue],
    ) -> Result<StmtOutput, DriverError> {
        let prepared = self.prepare_stmt(sql)?;
        self.execute_prepared_stmt(&prepared, values)
    }
}

/// A fixed latest schema for the MDL check of a session without a domain.
pub(crate) struct FixedLatestInfoSchema(pub(crate) Arc<tidb_infoschema::SessionExtendedInfoSchema>);

impl crate::LatestInfoSchema for FixedLatestInfoSchema {
    fn latest(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        Arc::clone(&self.0)
    }
    fn schema_meta_version(&self) -> i64 {
        self.0.schema_meta_version()
    }
    fn version_of_image(&self, image: &tidb_infoschema::CatalogImage) -> Option<i64> {
        self.0.version_of_image(image)
    }
    fn read_latest_index_schema(&self, read: &mut dyn FnMut(&Arc<tidb_infoschema::table_source::LatestIndexSchema>)) {
        read(self.0.latest_index_schema());
    }
    fn table_from_meta(&self, _: &tidb_model::TableInfo, _: i64) -> Result<tidb_table::tables::TableCommon, String> {
        unreachable!("no index changed")
    }
}

/// Go `tk.MustQuery(sql).Rows()`.
pub(crate) fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

/// Go `testdata.ConvertRowsToStrings` with `|` between the columns.
pub(crate) fn joined_rows(session: &mut Session, sql: &str) -> Vec<String> {
    rows(session, sql).into_iter().map(|row| row.join("|")).collect()
}

/// Go `tk.MustQuery(sql).Sort()`, a line for each row.
pub(crate) fn sorted_rows(session: &mut Session, sql: &str) -> Vec<String> {
    let mut rows = joined_rows(session, sql);
    rows.sort();
    rows
}

/// The operator, task and access object of every line of a `plan_tree` plan.
pub(crate) fn plan_tree(session: &mut Session, sql: &str) -> Vec<String> {
    rows(session, &format!("explain format='plan_tree' {sql}"))
        .into_iter()
        .map(|row| format!("{} {} {}", row[0].trim(), row[2], row[3]))
        .collect()
}

/// Go `tk.MustQuery("show warnings").Rows()`.
pub(crate) fn show_warnings(session: &mut Session) -> Vec<Vec<String>> {
    rows(session, "show warnings")
}

/// Go `tk.MustExec(sql)`.
#[track_caller]
pub(crate) fn exec(session: &mut Session, sql: &str) {
    if let Err(error) = session.run(sql) {
        panic!("{sql}: {:?}", error.to_mysql_error());
    }
}

/// Go `tk.ExecToErr(sql)`: the code and message a client reads.
#[track_caller]
pub(crate) fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).err().unwrap_or_else(|| panic!("{sql} was accepted")).to_mysql_error();
    (error.code, error.message)
}

/// Go `tk.ExecToErr(sql).Error()`.
#[track_caller]
pub(crate) fn error_text(session: &mut Session, sql: &str) -> String {
    session.run(sql).err().unwrap_or_else(|| panic!("{sql} was accepted")).to_string()
}

/// The code the statement fails with, if it fails.
pub(crate) fn error_code(session: &mut Session, sql: &str) -> Option<u16> {
    session.run(sql).err().map(|error| error.to_mysql_error().code)
}

pub(crate) fn rows_of(tk: &mut crate::testkit::TestKit, sql: &str) -> Vec<String> {
    tk.must_query(sql).rows().iter().map(|row| row.join(" ")).collect()
}

/// The stored entry count of one index of `test.<table>`.
pub(crate) fn index_entry_count(session: &mut Session, table: &str, index: &str) -> usize {
    let store = session.transaction_store().expect("a node session has a store");
    session
        .with_committed_catalog_mut(|catalog| {
            let Some(tidb_infoschema::TableEntry::Kv(stored)) = catalog.table_mut_in("test", table)
            else {
                panic!("{table} is not stored as bytes");
            };
            let stored = std::sync::Arc::make_mut(stored);
            let index = stored
                .index_list_for_check()
                .into_iter()
                .find(|candidate| candidate.read().name.original().eq_ignore_ascii_case(index))
                .expect("the index exists");
            let id = index.read().id;
            Ok(stored.index_entries_for_check(&*store, id).expect("entries readable").len())
        })
        .unwrap()
}

/// The partitions an `EXPLAIN` names, in plan order.
///
/// Read per CELL rather than per line: the access object is one column
/// (`table:t2, partition:p1`), so splitting a tab-joined line on `", "`
/// would carry the next column into the name.
pub(crate) fn partitions(session: &mut Session, sql: &str) -> Vec<String> {
    row_text(session.run(sql))
        .into_iter()
        .filter_map(|row| {
            row.iter()
                .find_map(|cell| {
                    cell.split(", ")
                        .find_map(|part| part.strip_prefix("partition:"))
                })
                .map(str::to_owned)
        })
        .collect()
}

/// `SessionVars` over a fresh domain's GLOBAL tier (Go's
/// `GlobalVarsAccessor`, with its scope checks and SetGlobal hooks), as a
/// session installs it.
pub(crate) fn mock_session_vars() -> tidb_variable::vars::SessionVars {
    let mut vars = tidb_variable::vars::SessionVars::new();
    vars.seed_from_globals(std::sync::Arc::new(
        tidb_domain::global_sysvars::GlobalSysvars::new(),
    ))
    .expect("the domain's GLOBAL tier seeds a session");
    vars
}

/// `text` with every duration (`583ns`, `6.42µs`, `1.2ms`, `0s`) as `D`, so
/// execution info can be compared by shape. The store's own times come in
/// whole milliseconds and Go shows them only above zero
/// (`selectResultRuntimeStats.String`), so they are left out.
pub(crate) fn mask_durations(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find(|c: char| c.is_ascii_digit()) {
        out.push_str(&rest[..start]);
        let number = rest[start..]
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .map_or(rest.len(), |end| start + end);
        let unit = ["ns", "µs", "ms", "s"]
            .into_iter()
            .find(|unit| rest[number..].starts_with(unit));
        match unit {
            Some(unit) => {
                out.push('D');
                rest = &rest[number + unit.len()..];
            }
            None => {
                out.push_str(&rest[start..number]);
                rest = &rest[number..];
            }
        }
    }
    out.push_str(rest);
    out.replace(", tot_proc: D", "").replace(", tot_wait: D", "")
}

pub(crate) fn one(session: &mut Session, sql: &str) -> String {
    row_text(session.run(sql))
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .unwrap_or_default()
}

/// The source column of an `EXPLAIN` row set: the `access object` of every
/// row, which is where an index name shows up if one was chosen.
pub(crate) fn access_objects(session: &mut Session, sql: &str) -> Vec<String> {
    row_text(session.run(sql))
        .into_iter()
        .map(|row| row[3].clone())
        .collect()
}

pub(crate) fn warning_texts(session: &Session) -> Vec<String> {
    session
        .warnings()
        .iter()
        .map(|w| format!("{} {}", w.code(), w.message()))
        .collect()
}

/// Runs `sql` and returns its affected-row count.
pub(crate) fn affected(session: &mut Session, sql: &str) -> u64 {
    match session.run(sql).unwrap() {
        StmtResult::Affected(count) => count,
        other => panic!("expected an affected count from `{sql}`, got {other:?}"),
    }
}
