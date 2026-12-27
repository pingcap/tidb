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

//! Go `pkg/ddl/executor.go`'s session-interruption and cancellation
//! helpers, and its TiFlash replica admission.

use tidb_terror::TerrorError;
use tidb_dbterror as dbterror;
use tidb_exeerrors as exeerrors;
use tidb_sqlkiller::{KillSignal, SqlKiller};

/// Go `isSystemSchemaInNextGen`: NextGen refuses DDL that removes the
/// `mysql` or `sys` schema, identified by name (a Classic-bootstrapped
/// keyspace keeps ordinary IDs for them).
#[must_use]
pub fn is_system_schema_in_next_gen(schema_name: &str) -> bool {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/skipCheckReservedSchemaObjInNextGen").is_some() {
        return false;
    }
    tidb_config_kerneltype::is_next_gen()
        && (tidb_metadef::is_system_db(schema_name) || schema_name == tidb_mysql::SysDB)
}

/// Go `isSystemTableInNextGen`: on NextGen, whether lower-case names
/// identify a built-in `mysql` table, independently of its ID.
#[must_use]
pub fn is_system_table_in_next_gen(schema: &str, table: &str) -> bool {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/skipCheckReservedSchemaObjInNextGen").is_some() {
        return false;
    }
    tidb_config_kerneltype::is_next_gen() && tidb_metadef::is_builtin_system_table(schema, table)
}

/// Go's `if isSystemTableInNextGen(schema, table) { return
/// dbterror.ErrForbiddenDDL.FastGenByArgs(...) }`, `forbidden` naming what
/// the statement would do.
///
/// # Errors
///
/// `ErrForbiddenDDL` for a system table.
pub fn check_system_table_in_next_gen(
    schema: &str,
    table: &str,
    forbidden: impl FnOnce() -> String,
) -> Result<(), tidb_terror::TerrorError> {
    if is_system_table_in_next_gen(schema, table) {
        return Err(tidb_dbterror::ERR_FORBIDDEN_DDL.fast_gen_by_args(&[forbidden().into()]));
    }
    Ok(())
}

/// Reports whether a DDL statement's session has been interrupted, together
/// with the Go-compatible kill flag.
///
/// This is Go `isSessionDone` (`pkg/ddl/executor.go`): a test ends the batch
/// through `BatchAddTiFlashSendDone` with a zero kill flag.
#[must_use]
pub fn is_session_done(killer: &SqlKiller) -> (bool, u32) {
    let mut done = false;
    let killed = killer
        .handle_signal()
        .is_some_and(|error| exeerrors::ERR_QUERY_INTERRUPTED.equal(Some(&error)));
    if killed {
        return (true, KillSignal::QueryInterrupted.raw());
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/BatchAddTiFlashSendDone", |val| {
        done = val.bool();
    });
    (done, 0)
}

/// Converts the DDL wait loop's numeric kill flag into the canonical
/// interrupted-query error.
///
/// This is Go `convertKillFlag` (`pkg/ddl/executor.go:475`): zero is the
/// failpoint-only abort and therefore succeeds, while any non-zero flag is a
/// query interruption.
pub fn convert_kill_flag(killed: u32) -> Result<(), TerrorError> {
    if killed == 0 {
        return Ok(());
    }
    Err(exeerrors::ERR_QUERY_INTERRUPTED
        .gen_with_stack(exeerrors::ERR_QUERY_INTERRUPTED.message()))
}

/// Reports whether a failed system DDL cancellation should be retried.
///
/// This is Go `isRetryableDDLCancelErr` (`pkg/ddl/executor.go:7227`). The
/// three terminal cancellation errors are rejected through terror identity
/// equality, including wrapped errors; every other error remains retryable.
#[must_use]
pub fn is_retryable_ddl_cancel_err(error: &(dyn std::error::Error + 'static)) -> bool {
    !dbterror::ERR_CANCEL_FINISHED_DDL_JOB.equal(Some(error))
        && !dbterror::ERR_CANNOT_CANCEL_DDL_JOB.equal(Some(error))
        && !dbterror::ERR_DDL_JOB_NOT_FOUND.equal(Some(error))
}

/// Go `isTableTiFlashSupported`: memory and system tables, temporary tables,
/// views and sequences, and a table with a column in a charset TiFlash
/// lacks, cannot have a TiFlash replica.
pub fn is_table_tiflash_supported(
    db_name: &str,
    table: &tidb_model::table_info::TableInfo,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_terror::MysqlError;
    use tidb_hack::GoToLower;
    if tidb_metadef::db::is_mem_or_sys_db(&db_name.go_to_lower()) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_SYS_OR_MEM_TABLE
                .gen_with_stack_by_args(&[]),
        ));
    }
    if table.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["set TiFlash replica".into()]),
        ));
    }
    if table.is_view() || table.is_sequence() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack(format!(
                "'{db_name}.{}' is not BASE TABLE",
                table.name.original()
            )),
        ));
    }
    for column in table.cols().iter_deref() {
        let column = column.read();
        let charset = column.field_type.charset_name();
        if !tidb_charset::TIFLASH_SUPPORTED_CHARSETS.contains(&charset) {
            return Err(MysqlError::from_terror(&tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_UNSUPPORTED_CHARSET_TABLE.gen_with_stack_by_args(&[charset.into()])));
        }
    }
    Ok(())
}

/// Go `shouldModifyTiFlashReplica`: whether the request differs from the
/// table's replica.
#[must_use]
pub fn should_modify_tiflash_replica(
    current: Option<&tidb_model::table::TiFlashReplicaInfo>,
    count: u64,
    labels: &[String],
) -> bool {
    match current {
        Some(current)
            if current.count == count && current.location_labels.len() == labels.len() =>
        {
            current
                .location_labels
                .iter()
                .zip(labels)
                .any(|(current, wanted)| current != wanted)
        }
        _ => true,
    }
}
