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

//! The prepared-cursor owner: typed materialization, streaming fetch, and
//! one idempotent cleanup path for memory, disk, source, reader, and action.

use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DiskError;
use tidb_chunk::row_container::RowContainer;
use tidb_chunk::row_container_reader::RowContainerReader;
use tidb_memory::{
    ActionWithPriority, ArcAction, DEF_CURSOR_FETCH_SPILL_PRIORITY, LABEL_FOR_CURSOR_FETCH,
};

use crate::connection_writers::{write_eof_or_ok, write_packet_to, ConnectionPacketOutput};
use crate::mysql_connection::MysqlConnectionError;
use tidb_session::domain::resultset_source::ResultSetSource;
use crate::sql_node::{CursorMaterializationAuthority, QueryResult};
use tidb_store_driver_error::sql_query_error::SqlQueryError;

pub(crate) struct CursorState {
    current_tso: Option<tidb_exprctx::CurrentTso>,
    _start_ts_guard: Option<Arc<tidb_kv::StartTsGuard>>,
    keyspace_id: Option<u32>,
    columns: Vec<tidb_server_internal_column::ColumnInfo>,
    field_types: Arc<[tidb_datatype::FieldType]>,
    init_chunk_size: usize,
    max_chunk_size: usize,
    memory: tidb_executor::StatementMemory,
    rows: RowContainer,
    reader: Option<RowContainerReader>,
    registered_action: Option<ArcAction>,
    next_row: usize,
    total_rows: usize,
}

pub(crate) enum CursorFetchError {
    Protocol { message: String, sequence: u8 },
    /// Go `iter.Error()`: the detached executor failed while a lazy cursor
    /// fetched, answered with the error's own code.
    Execution {
        error: tidb_terror::MysqlError,
        sequence: u8,
    },
    Transport(MysqlConnectionError),
}

/// Go `resultset.CursorResultSet` as a statement stores it
/// (`stmt.StoreResultSet`): the eager row-container cursor
/// (`WrapWithRowContainerCursor`) or the lazy one over a detached record set
/// (`WrapWithLazyCursor`).
pub(crate) enum CursorResultSet {
    Eager(CursorState),
    Lazy(LazyCursorState),
}

impl CursorResultSet {
    /// Go `writeChunksWithFetchSize`: sends up to `fetch_size` rows and the
    /// terminating EOF, whose status is `exhausted` once the row iterator
    /// reached its end (`serverStatus &^= CursorExists; |= LastRowSend`) and
    /// `open` otherwise. Returns whether the iterator reached its end.
    pub(crate) fn write_fetch<O: ConnectionPacketOutput + ?Sized>(
        &mut self,
        output: &mut O,
        fetch_size: u32,
        open: crate::resultset::ResultSetOptions,
        exhausted: crate::resultset::ResultSetOptions,
    ) -> Result<bool, CursorFetchError> {
        match self {
            Self::Eager(cursor) => {
                let (row_count, end) = cursor.fetch_plan(fetch_size);
                cursor.write_fetch(output, row_count, if end { exhausted } else { open })?;
                Ok(end)
            }
            Self::Lazy(cursor) => cursor.write_fetch(output, fetch_size, open, exhausted),
        }
    }
}

/// Go `tidbLazyCursorResultSet` and its `lazyRowIterator`: rows come from
/// the detached record set one chunk at a time, as FETCH asks for them.
pub(crate) struct LazyCursorState {
    source: Box<dyn ResultSetSource>,
    columns: Vec<tidb_server_internal_column::ColumnInfo>,
    field_types: Vec<tidb_datatype::FieldType>,
    /// Go `lazyRowIterator.chk`.
    chk: Chunk,
    /// Go `lazyRowIterator.idxInChk`.
    idx_in_chk: usize,
    /// Go `lazyRowIterator.started`.
    started: bool,
    /// Go `lazyRowIterator.err`.
    err: Option<tidb_terror::MysqlError>,
}

impl LazyCursorState {
    /// Go `WrapWithLazyCursor(rs, capacity, maxChunkSize)`, over the
    /// columns the detached record set reports.
    pub(crate) fn wrap_with_lazy_cursor(
        mut source: Box<dyn ResultSetSource>,
        capacity: usize,
        max_chunk_size: usize,
    ) -> Result<Self, SqlQueryError> {
        let columns = source
            .fields()
            .map(|fields| crate::column_convert::convert_column_infos(&fields))
            .map_err(SqlQueryError::from)?;
        let field_types = source.field_types().to_vec();
        let max_chunk_size = max_chunk_size.max(1);
        let chk = Chunk::new(&field_types, capacity.max(1).min(max_chunk_size), max_chunk_size);
        Ok(Self {
            source,
            columns,
            field_types,
            chk,
            idx_in_chk: 0,
            started: false,
            err: None,
        })
    }

    pub(crate) fn columns(&self) -> &[tidb_server_internal_column::ColumnInfo] {
        &self.columns
    }

    /// Go `lazyRowIterator.Next`: advances, pulling the next chunk once the
    /// current one is used up. `false` is Go's `chunk.Row{}` (the end).
    fn next(&mut self) -> bool {
        self.started = true;
        self.idx_in_chk += 1;
        if self.idx_in_chk >= self.chk.num_rows() {
            // Reached the end, update the chunk.
            if let Err(error) = self.source.next_chunk(&mut self.chk) {
                self.err = Some(error);
                return false;
            }
            if self.chk.num_rows() == 0 {
                // Reached the end.
                return false;
            }
            self.idx_in_chk = 0;
        }
        true
    }

    /// Go `lazyRowIterator.Current` compared with `End()`: whether a row is
    /// current.
    fn current(&mut self) -> bool {
        if !self.started {
            return self.next();
        }
        self.idx_in_chk < self.chk.num_rows()
    }

    fn write_fetch<O: ConnectionPacketOutput + ?Sized>(
        &mut self,
        output: &mut O,
        fetch_size: u32,
        open: crate::resultset::ResultSetOptions,
        exhausted: crate::resultset::ResultSetOptions,
    ) -> Result<bool, CursorFetchError> {
        let protocol = |message: String, sequence: u8| CursorFetchError::Protocol { message, sequence };
        let mut stream =
            crate::prepared_statement::BinaryResultSetStream::new(self.columns.clone(), open.clone())
                .map_err(|error| protocol(error.to_string(), 1))?;
        let _ = stream
            .metadata_packets()
            .map_err(|error| protocol(error.to_string(), 1))?;
        stream
            .validate_chunk_types(&self.field_types)
            .map_err(|error| protocol(error.to_string(), 1))?;
        let mut sequence = 1_u8;
        let mut packet = Vec::with_capacity(1024);
        // Send the rows to the client according to fetchSize.
        let mut written = 0_u32;
        while written < fetch_size && self.current() {
            stream
                .row_packet_chunk_into(self.chk.get_row(self.idx_in_chk), &mut packet)
                .map_err(|error| protocol(error.to_string(), sequence))?;
            write_packet_to(output, sequence, &packet).map_err(CursorFetchError::Transport)?;
            sequence = sequence.wrapping_add(1);
            written += 1;
            self.next();
        }
        if let Some(error) = &self.err {
            return Err(CursorFetchError::Execution {
                error: error.clone(),
                sequence,
            });
        }
        // Tell the client COM_STMT_FETCH has finished by setting the proper
        // status once the iterator reached its end.
        let end = !self.current();
        write_eof_or_ok(output, sequence, if end { exhausted } else { open })
            .map_err(CursorFetchError::Transport)?;
        Ok(end)
    }
}

impl Drop for LazyCursorState {
    /// Go `tidbResultSet.Close` on the detached record set, which closes the
    /// session's cursor and the detached executor tree.
    fn drop(&mut self) {
        let _ = self.source.close();
    }
}

impl CursorState {
    /// Materializes a result with the exact statement authority captured by
    /// its producer. Both general prepared reads and optimized point reads go
    /// through this door, so neither route can silently fall back to an
    /// unrelated quota or spill directory.
    pub(crate) fn materialize_result(result: &mut QueryResult<'_>) -> Result<Self, SqlQueryError> {
        let Some(authority) = result.take_cursor_materialization() else {
            let close = result
                .source()
                .close()
                .map_err(|error| SqlQueryError::from(error));
            return match close {
                Ok(()) => Err(SqlQueryError::unknown(
                    "prepared cursor result is missing its materialization authority",
                )),
                Err(error) => Err(error),
            };
        };
        Self::materialize(result, authority)
    }

    pub(crate) fn materialize(
        result: &mut QueryResult<'_>,
        authority: CursorMaterializationAuthority,
    ) -> Result<Self, SqlQueryError> {
        let CursorMaterializationAuthority {
            current_tso,
            start_ts_guard,
            keyspace_id,
            field_types,
            init_chunk_size,
            max_chunk_size,
            memory,
        } = authority;
        let mut rows =
            RowContainer::new(&field_types, max_chunk_size.max(1), memory.spill_storage());
        rows.mem_tracker().set_label(LABEL_FOR_CURSOR_FETCH);
        rows.mem_tracker().attach_to(memory.session_tracker());
        rows.disk_tracker().set_label(LABEL_FOR_CURSOR_FETCH);
        rows.disk_tracker().attach_to(memory.session_disk_tracker());

        let registered_action = if memory.tmp_storage_on_oom() {
            let spill: ArcAction = rows.action_spill();
            let wrapped: ArcAction = Arc::new(ActionWithPriority::new(
                spill,
                DEF_CURSOR_FETCH_SPILL_PRIORITY,
            ));
            memory
                .session_tracker()
                .fallback_old_and_set_new_action(Arc::clone(&wrapped));
            Some(wrapped)
        } else {
            None
        };

        let mut cursor = Self {
            current_tso,
            _start_ts_guard: start_ts_guard,
            keyspace_id,
            columns: Vec::new(),
            field_types,
            init_chunk_size: init_chunk_size.max(1).min(max_chunk_size.max(1)),
            max_chunk_size: max_chunk_size.max(1),
            memory,
            rows,
            reader: None,
            registered_action,
            next_row: 0,
            total_rows: 0,
        };

        let materialized = cursor.materialize_source(result);
        let closed = result
            .source()
            .close()
            .map_err(|error| SqlQueryError::from(error));
        materialized?;
        closed?;

        // Go opens the cursor even when the reader worker has already latched
        // a spill-read failure. COM_STMT_FETCH owns reporting that failure and
        // atomically removes the cursor; surfacing it from COM_STMT_EXECUTE
        // changes both the wire command and cleanup point.
        cursor.reader = Some(RowContainerReader::new(&cursor.rows));
        cursor.finish_materialization();
        Ok(cursor)
    }

    fn retain_activated_snapshot(&mut self) {
        if self._start_ts_guard.is_none() {
            if let Some(ts) = self
                .current_tso
                .as_ref()
                .map(|current| current.value() as u64)
                .filter(|ts| *ts != 0 && *ts != u64::MAX)
            {
                self._start_ts_guard =
                    Some(Arc::new(tidb_kv::ACTIVE_START_TS.of_or_shared(self.keyspace_id).hold(ts)));
            }
        }
    }

    fn materialize_source(&mut self, result: &mut QueryResult<'_>) -> Result<(), SqlQueryError> {
        let mut native = result.source().new_chunk();
        loop {
            if let Some(chunk) = &mut native {
                result
                    .source()
                    .next_chunk(chunk)
                    .map_err(|error| SqlQueryError::from(error))?;
                self.retain_activated_snapshot();
                if chunk.num_rows() == 0 {
                    break;
                }
                self.total_rows = self.total_rows.saturating_add(chunk.num_rows());
                let next = chunk.renew(self.max_chunk_size);
                self.rows
                    .add(std::mem::replace(chunk, next))
                    .map_err(cursor_disk_error)?;
                self.memory.check().map_err(|stop| cursor_exec_error(stop.into()))?;
                continue;
            }
            let batch = result
                .source()
                .next_batch(self.max_chunk_size)
                .map_err(|error| SqlQueryError::from(error))?;
            self.retain_activated_snapshot();
            if batch.is_empty() {
                break;
            }
            let mut chunk =
                Chunk::new(&self.field_types, self.init_chunk_size, self.max_chunk_size);
            for row in batch {
                if row.len() != self.field_types.len() {
                    return Err(SqlQueryError::unknown(format!(
                        "cursor row has {} values for {} columns",
                        row.len(),
                        self.field_types.len()
                    )));
                }
                for (column, datum) in row.iter().enumerate() {
                    chunk.append_datum(column, datum);
                }
            }
            self.total_rows = self.total_rows.saturating_add(chunk.num_rows());
            self.rows.add(chunk).map_err(cursor_disk_error)?;
            self.memory.check().map_err(|stop| cursor_exec_error(stop.into()))?;
        }
        self.columns = result
            .source()
            .fields()
            .map(|fields| crate::column_convert::convert_column_infos(&fields))
            .map_err(|error| SqlQueryError::from(error))?;
        if self.columns.len() != self.field_types.len() {
            return Err(SqlQueryError::unknown(format!(
                "cursor metadata has {} columns for {} field types",
                self.columns.len(),
                self.field_types.len()
            )));
        }
        result
            .source()
            .finish()
            .map_err(|error| SqlQueryError::from(error))
    }

    pub(crate) fn columns(&self) -> &[tidb_server_internal_column::ColumnInfo] {
        &self.columns
    }

    pub(crate) fn fetch_plan(&self, fetch_size: u32) -> (usize, bool) {
        let remaining = self.total_rows.saturating_sub(self.next_row);
        let row_count = remaining.min(fetch_size as usize);
        (row_count, row_count >= remaining)
    }

    pub(crate) fn write_fetch<O: ConnectionPacketOutput + ?Sized>(
        &mut self,
        output: &mut O,
        row_count: usize,
        options: crate::resultset::ResultSetOptions,
    ) -> Result<(), CursorFetchError> {
        let mut stream =
            crate::prepared_statement::BinaryResultSetStream::new(self.columns.clone(), options.clone())
                .map_err(|error| CursorFetchError::Protocol {
                    message: error.to_string(),
                    sequence: 1,
                })?;
        let _ = stream
            .metadata_packets()
            .map_err(|error| CursorFetchError::Protocol {
                message: error.to_string(),
                sequence: 1,
            })?;
        stream
            .validate_chunk_types(&self.field_types)
            .map_err(|error| CursorFetchError::Protocol {
                message: error.to_string(),
                sequence: 1,
            })?;
        let mut sequence = 1_u8;
        let mut packet = Vec::with_capacity(1024);
        for _ in 0..row_count {
            let reader = self
                .reader
                .as_mut()
                .expect("materialized cursor has a reader");
            if let Some(error) = reader.error() {
                return Err(CursorFetchError::Protocol {
                    message: error.to_owned(),
                    sequence,
                });
            }
            let row = reader.current().ok_or_else(|| CursorFetchError::Protocol {
                message: "cursor ended before its retained row count".to_owned(),
                sequence,
            })?;
            stream
                .row_packet_chunk_into(row, &mut packet)
                .map_err(|error| CursorFetchError::Protocol {
                    message: error.to_string(),
                    sequence,
                })?;
            write_packet_to(output, sequence, &packet).map_err(CursorFetchError::Transport)?;
            sequence = sequence.wrapping_add(1);
            reader.next_row();
            self.next_row += 1;
            if let Some(error) = reader.error() {
                return Err(CursorFetchError::Protocol {
                    message: error.to_owned(),
                    sequence,
                });
            }
        }
        write_eof_or_ok(output, sequence, options).map_err(CursorFetchError::Transport)
    }

    fn finish_materialization(&mut self) {
        if let Some(action) = self.registered_action.take() {
            self.memory
                .session_tracker()
                .unbind_action_from_hard_limit(&action);
            action.set_finished();
        }
        self.memory.finish_statement();
    }

    fn close(&mut self) {
        if let Some(reader) = self.reader.as_mut() {
            reader.close();
        }
        self.finish_materialization();
        self.rows.close();
    }
}

impl Drop for CursorState {
    fn drop(&mut self) {
        self.close();
    }
}

fn cursor_exec_error(error: tidb_driver_error::ExecError) -> SqlQueryError {
    let mapped = tidb_driver_error::DriverError::Exec(error).to_mysql_error();
    SqlQueryError::from(mapped)
}

fn cursor_disk_error(error: DiskError) -> SqlQueryError {
    cursor_exec_error(tidb_driver_error::ExecError::SpillFailed(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tidb_goruntime::sync::Mutex;

    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_executor::StatementMemory;
    use tidb_vardef::OomAction;
    use tidb_spill_storage::{SpillEncryptionMethod, SpillStorage, SpillStorageSpec};

    use super::*;
    use crate::pipeline_session::select_fields;

    #[derive(Default)]
    struct SourceLifecycle {
        finish: usize,
        close: usize,
    }

    struct CountingRows {
        current_tso: tidb_exprctx::CurrentTso,
        /// The timestamp the first read activates.
        start_ts: u64,
        fields: Vec<tidb_executor::adapter::ResultFieldMetadata>,
        rows: VecDeque<Vec<Datum>>,
        lifecycle: Arc<Mutex<SourceLifecycle>>,
    }

    impl ResultSetSource for CountingRows {
        fn next_batch(
            &mut self,
            max_rows: usize,
        ) -> Result<Vec<Vec<Datum>>, tidb_terror::MysqlError> {
            self.current_tso.publish(self.start_ts);
            Ok((0..max_rows.max(1))
                .map_while(|_| self.rows.pop_front())
                .collect())
        }

        fn fields(&mut self) -> Result<Vec<tidb_executor::adapter::ResultFieldMetadata>, tidb_terror::MysqlError> {
            Ok(self.fields.clone())
        }

        fn finish(&mut self) -> Result<(), tidb_terror::MysqlError> {
            self.current_tso.clear();
            self.lifecycle.lock().unwrap().finish += 1;
            Ok(())
        }

        fn close(&mut self) -> Result<(), tidb_terror::MysqlError> {
            self.lifecycle.lock().unwrap().close += 1;
            Ok(())
        }
    }

    fn non_lock_files(path: &std::path::Path) -> usize {
        fs::read_dir(path)
            .expect("spill directory remains readable")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name() != "_dir.lock")
            .count()
    }

    #[test]
    fn quota_spills_cursor_rows_and_drop_releases_every_resource() {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "tidb_cursor_state_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        let storage = Arc::new(
            SpillStorage::open(SpillStorageSpec {
                path: path.clone(),
                quota_bytes: -1,
                encryption: SpillEncryptionMethod::Plaintext,
            })
            .expect("isolated cursor spill authority"),
        );
        let memory = StatementMemory::new(1, OomAction::Cancel, 7)
            .with_spill_storage(Arc::clone(&storage))
            .with_tmp_storage_on_oom(true);
        let session_tracker = Arc::clone(memory.session_tracker());
        let disk_tracker = Arc::clone(memory.session_disk_tracker());
        let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
        let lifecycle = Arc::new(Mutex::new(SourceLifecycle::default()));
        let current_tso = tidb_exprctx::CurrentTso::default();
        let source = CountingRows {
            current_tso: current_tso.clone(),
            start_ts: 765432109,
            fields: select_fields(&[("v".to_owned(), fields[0].clone())]),
            rows: (0..64).map(|value| vec![Datum::Int(value)]).collect(),
            lifecycle: Arc::clone(&lifecycle),
        };
        let mut result = QueryResult::new(Box::new(source));

        let cursor = CursorState::materialize(
            &mut result,
            CursorMaterializationAuthority {
                current_tso: Some(current_tso),
                start_ts_guard: None,
                keyspace_id: None,
                field_types: fields.into(),
                init_chunk_size: 2,
                max_chunk_size: 8,
                memory,
            },
        )
        .expect("cursor spill releases memory before CANCEL");
        // An authority that names no keyspace holds back every keyspace's
        // GC (design §6.5).
        for keyspace_id in [1, 2] {
            assert!(tidb_kv::ACTIVE_START_TS.snapshot_for(keyspace_id).contains(&765432109));
        }
        assert!(cursor.rows.already_spilled());
        assert_eq!(cursor.fetch_plan(u32::MAX), (64, true));
        assert_eq!(session_tracker.bytes_consumed(), 0);
        assert!(disk_tracker.bytes_consumed() > 0);
        assert!(storage.global_tracker().bytes_consumed() > 0);
        assert!(non_lock_files(&path) > 0);
        assert_eq!(lifecycle.lock().unwrap().finish, 1);
        assert_eq!(lifecycle.lock().unwrap().close, 1);

        drop(cursor);
        assert!(!tidb_kv::ACTIVE_START_TS.snapshot_all().contains(&765432109));
        assert_eq!(session_tracker.bytes_consumed(), 0);
        assert_eq!(disk_tracker.bytes_consumed(), 0);
        assert_eq!(storage.global_tracker().bytes_consumed(), 0);
        assert_eq!(non_lock_files(&path), 0);
        drop(result);
        drop(storage);
        fs::remove_dir_all(path).expect("remove isolated cursor spill directory");
    }

    /// Design §6.5: a cursor kept past its statement holds its snapshot in
    /// the set of the producing session's keyspace, as the session's
    /// authority hands it over (`QueryResult::with_cursor_materialization`):
    /// that keyspace's min-start-ts report still reads it once the
    /// statement is done, another keyspace's does not, and the cursor's
    /// close releases it. Both holders: the statement result's, whose read
    /// timestamp is active when the session opens it, and the cursor's
    /// own, whose source activates it on the first read.
    #[test]
    fn a_retained_cursor_holds_back_only_its_own_keyspace() {
        use crate::driver::QuerySession;
        use tidb_executor::stmt_ctx_build::{ResetContextOfStmt as _, StmtCtxSession as _};
        use tidb_session::domain::cluster_session_node::DomainSessions as _;

        let status_port = crate::node_status::free_status_port().to_string();
        let config = crate::parse_node_config([
            "tidb-server", "--store", "unistore", "-P", "0", "--status", status_port.as_str(),
        ])
        .unwrap();
        let users = Arc::new(
            tidb_session::domain::configured_user_store::ConfiguredUserStore::parse(&format!(
                "root\t%\tmysql_native_password\t{}\n",
                crate::domain_test_support::ABC_HASH
            ))
            .unwrap(),
        );
        let stack =
            tidb_session::domain::unistore_node::unistore_cluster_session_stack(&config, &users, None, None).unwrap();
        let mut session = stack.factory.open_session(crate::domain_test_support::session_context(1201)).unwrap();
        for sql in ["create database cursor_gc", "use cursor_gc", "create table t (a int)", "insert into t values (1), (2)"] {
            session.run(sql).unwrap();
        }
        let own = session.store_keyspace_id();
        let other = own.wrapping_add(1);
        let held = |ts: u64| {
            (
                tidb_kv::ACTIVE_START_TS.snapshot_for(own).contains(&ts),
                tidb_kv::ACTIVE_START_TS.snapshot_for(other).contains(&ts),
            )
        };

        // The statement result's hold, past its transaction's COMMIT.
        session.run("begin").unwrap();
        let ts = session.current_tso().value() as u64;
        let sql = "select * from t";
        let stmt = QuerySession::parse_statement(&mut session, sql).unwrap();
        let mut result = QuerySession::execute_stmt(&mut session, sql, &stmt).unwrap().expect("a row result");
        let cursor = CursorState::materialize_result(&mut result).unwrap();
        drop(result);
        session.run("commit").unwrap();
        assert_ne!(ts, 0);
        assert_eq!(held(ts), (true, false), "the result's hold");
        drop(cursor);
        assert_eq!(held(ts), (false, false), "the result's hold");

        // The cursor's own hold: no timestamp is active when the session
        // hands over its authority; the source's first read activates one.
        let current = session.current_tso();
        assert_eq!(current.value(), 0);
        let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
        let source = CountingRows {
            current_tso: current.clone(),
            start_ts: 876543210,
            fields: select_fields(&[("v".to_owned(), fields[0].clone())]),
            rows: (0..4).map(|value| vec![Datum::Int(value)]).collect(),
            lifecycle: Arc::default(),
        };
        let mut result = QueryResult::new(Box::new(source))
            .with_cursor_materialization(fields, session.result_materialization_authority());
        let cursor = CursorState::materialize_result(&mut result).unwrap();
        drop(result);
        assert_eq!(held(876543210), (true, false), "the cursor's hold");
        drop(cursor);
        assert_eq!(held(876543210), (false, false), "the cursor's hold");
    }
}
