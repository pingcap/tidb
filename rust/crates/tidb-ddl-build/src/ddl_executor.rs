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
//! helpers, its TiFlash replica admission, and the partitioning its ALTER
//! TABLE statements ask a job for.

use tidb_ast::{Expr, PartitionDefinition, PartitionType};
use tidb_model::partition::{PartitionDefinition as StoredDefinition, PartitionInfo};
use tidb_model::table_info::TableInfo;
use tidb_model::{ActionType, GoShared};
use tidb_terror::{MysqlError, TerrorError};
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
/// views and sequences, and a table with a geometry column or a column in a
/// charset TiFlash lacks, cannot have a TiFlash replica.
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
        // TiFlash does not support geometry values.
        if column.field_type.code() == tidb_datatype::FieldTypeCode::Geometry {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_GEOMETRY_TABLE
                    .gen_with_stack_by_args(&[column.name.original().into()]),
            ));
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

/// What Go's `ast.AlterTableSpec` says about the partitions an ALTER TABLE
/// adds: `Tp`, `PartDefinitions` and `Num`.
#[derive(Clone, Copy)]
pub struct PartitionSpec<'a> {
    /// `Tp`.
    pub tp: PartitionSpecType<'a>,
    /// `PartDefinitions`.
    pub definitions: &'a [PartitionDefinition],
    /// `Num`.
    pub num: u64,
}

/// The `ast.AlterTableType`s that add partitions.
#[derive(Clone, Copy)]
pub enum PartitionSpecType<'a> {
    /// `AlterTableAddPartitions`.
    AddPartitions,
    /// `AlterTableAddLastPartition` with its bound.
    AddLastPartition(&'a tidb_ast::NodeBox<Expr>),
    /// `AlterTableCoalescePartitions`.
    CoalescePartitions,
    /// `AlterTableReorganizePartition`.
    ReorganizePartition,
    /// `AlterTableRemovePartitioning`.
    RemovePartitioning,
}

/// A bare error.
fn refuse(prototype: &TerrorError) -> MysqlError {
    MysqlError::from_terror(&prototype.gen_with_stack_by_args(&[]))
}

/// Go `dbterror.ErrGeneralUnsupportedDDL.GenWithStackByArgs(message)`: 8200
/// "Unsupported <message>".
#[must_use]
pub fn general_unsupported_ddl(message: impl Into<String>) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[message.into().into()]),
    )
}

/// Go `BuildAddedPartitionInfo`: the partitioning of `meta`, a partitioned
/// table, holding the definitions `spec` adds. For HASH and KEY they are all
/// the partitions the table is to have.
///
/// # Errors
///
/// What is wrong with the specification or with one definition alone.
pub fn build_added_partition_info(
    ctx: &tidb_metabuild::Context,
    meta: &TableInfo,
    spec: &PartitionSpec<'_>,
) -> Result<PartitionInfo, MysqlError> {
    let partition = meta.partition.as_ref().expect("the table is partitioned").read().clone();
    let mut num_parts = 0;
    let last_partitions;
    let mut definitions = spec.definitions;
    match partition.partition_type {
        PartitionType::NONE => {}
        PartitionType::LIST => {
            if definitions.is_empty() {
                return Err(crate::partition::partitions_must_be_defined(PartitionType::LIST));
            }
            crate::partition::check_list_partitions(definitions)?;
        }
        PartitionType::RANGE => {
            if let PartitionSpecType::AddLastPartition(bound) = spec.tp {
                last_partitions = build_added_partition_defs(ctx, meta, spec, bound)?;
                definitions = &last_partitions;
            } else if definitions.is_empty() {
                return Err(crate::partition::partitions_must_be_defined(PartitionType::RANGE));
            }
        }
        PartitionType::HASH | PartitionType::KEY => {
            let existing = partition.definitions.len() as u64;
            num_parts = match spec.tp {
                PartitionSpecType::RemovePartitioning => 1,
                PartitionSpecType::CoalescePartitions => {
                    if spec.num >= existing {
                        return Err(refuse(&tidb_dbterror::ERR_DROP_LAST_PARTITION));
                    }
                    existing - spec.num
                }
                PartitionSpecType::AddPartitions if definitions.is_empty() => existing.wrapping_add(spec.num),
                PartitionSpecType::AddPartitions => existing + definitions.len() as u64,
                PartitionSpecType::AddLastPartition(_) | PartitionSpecType::ReorganizePartition => {
                    return Err(refuse(&tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTITION))
                }
            };
        }
        // we don't support ADD PARTITION for all other partition types yet.
        _ => return Err(refuse(&tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTITION)),
    }
    let definitions = crate::partition::build_partition_definitions_info(ctx, definitions, meta, num_parts)?;
    Ok(PartitionInfo {
        partition_type: partition.partition_type,
        expr: partition.expr,
        columns: partition.columns,
        enable: partition.enable,
        num: definitions.len() as u64,
        definitions: definitions.into(),
        ..PartitionInfo::default()
    })
}

/// Go `buildAddedPartitionDefs`: what LAST PARTITION LESS THAN (`bound`) adds
/// to a table an INTERVAL would have generated.
fn build_added_partition_defs(
    ctx: &tidb_metabuild::Context,
    meta: &TableInfo,
    spec: &PartitionSpec<'_>,
    bound: &Expr,
) -> Result<Vec<PartitionDefinition>, MysqlError> {
    use crate::partition_interval::{
        generate_part_defs_from_interval, get_partition_interval_from_table, IntervalStatement,
    };
    let Some(interval) = get_partition_interval_from_table(ctx, meta) else {
        return Err(general_unsupported_ddl("LAST PARTITION, does not seem like an INTERVAL partitioned table"));
    };
    if interval.maxvalue_partition {
        return Err(general_unsupported_ddl("LAST PARTITION when MAXVALUE partition exists"));
    }
    if !spec.definitions.is_empty() {
        return Err(refuse(&tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTITION));
    }
    generate_part_defs_from_interval(ctx, IntervalStatement::AddLast(bound), meta, &interval, Vec::new())
}

/// Go `getReplacedPartitionIDs`: the ordinals of the named partitions, in
/// order.
///
/// # Errors
///
/// An unknown name (1735), one given twice (1517), RANGE partitions that are
/// not adjacent, or not every partition of a HASH or KEY table (8200).
pub fn get_replaced_partition_ids(
    names: &[String],
    partition: &PartitionInfo,
) -> Result<Vec<usize>, MysqlError> {
    let definitions = partition.definitions.snapshot();
    let mut ordinals: Vec<usize> = Vec::with_capacity(names.len());
    for name in names {
        let Some(ordinal) = definitions.iter().position(|definition| {
            crate::partition::partition_names_equal(definition.name.original(), name)
        })
        else {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_PARTITION_NAME.gen_with_stack_by_args(&[]),
            ));
        };
        if ordinals.contains(&ordinal) {
            // Go returns the bare error, so the name slot stays unformatted.
            return Err(MysqlError::from_terror(&tidb_dbterror::ERR_SAME_NAME_PARTITION));
        }
        ordinals.push(ordinal);
    }
    ordinals.sort_unstable();
    let refused = match partition.partition_type {
        PartitionType::RANGE if span(&ordinals) != ordinals.len() => {
            "REORGANIZE PARTITION of RANGE; not adjacent partitions"
        }
        PartitionType::HASH | PartitionType::KEY if ordinals.len() != definitions.len() => {
            "REORGANIZE PARTITION of HASH/RANGE; must reorganize all partitions"
        }
        _ => return Ok(ordinals),
    };
    Err(MysqlError::from_terror(
        &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[refused.into()]),
    ))
}

/// Go's `lastPartIdx - firstPartIdx + 1`; both are -1 when no partition was
/// named, which counts as one.
fn span(ordinals: &[usize]) -> usize {
    match (ordinals.first(), ordinals.last()) {
        (Some(first), Some(last)) => last - first + 1,
        _ => 1,
    }
}

/// Go `getReorganizedDefinitions`: `definitions` with `added` where the first
/// of the `replaced` ordinals stood, or at the end when there is none.
#[must_use]
pub fn get_reorganized_definitions<T>(definitions: Vec<T>, added: Vec<T>, replaced: &[usize]) -> Vec<T> {
    let at = replaced.first().copied().unwrap_or(definitions.len());
    let mut kept = definitions
        .into_iter()
        .enumerate()
        .filter(|(ordinal, _)| !replaced.contains(ordinal))
        .map(|(_, definition)| definition)
        .collect::<Vec<_>>();
    kept.splice(at..at, added);
    kept
}

/// Go `checkAndNormalizeReorgPartitionDefinitions`: the definitions
/// `part_info` adds, checked within the table the reorganization of the
/// partitions `replaced` leaves, and folded.
///
/// # Errors
///
/// What the check of the whole list answers; 1493 when a reorganization of
/// RANGE partitions before the last moves their end; 8200 for a job that must
/// replace every partition and does not.
pub fn check_and_normalize_reorg_partition_definitions(
    ctx: &tidb_metabuild::Context,
    action: ActionType,
    tb_info: &TableInfo,
    part_info: &PartitionInfo,
    replaced: &[usize],
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let pi = tb_info.partition.as_ref().expect("a reorganized table is partitioned").read().clone();
    let first = replaced.first().map_or(-1, |first| *first as isize);
    let reorganize = action == ActionType::ACTION_REORGANIZE_PARTITION;
    let mut cloned = tb_info.clone();
    let offset = match action {
        ActionType::ACTION_REMOVE_PARTITIONING | ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
            cloned.partition = Some(GoShared::new(part_info.clone()));
            cloned.id = part_info.new_table_id;
            0
        }
        ActionType::ACTION_REORGANIZE_PARTITION => {
            let mut partition = pi.clone();
            partition.definitions = get_reorganized_definitions(
                pi.definitions.snapshot(),
                part_info.definitions.snapshot(),
                replaced,
            )
            .into();
            cloned.partition = Some(GoShared::new(partition));
            first
        }
        _ => return Err(general_unsupported_ddl("partition type")),
    };
    let definitions = crate::partition::check_and_normalize_partition_definitions(
        ctx,
        &cloned,
        offset,
        part_info.definitions.len(),
    )?;
    if !reorganize {
        // Every partition has to be changed.
        if pi.definitions.len() != span(replaced) {
            return Err(refuse(&tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED));
        }
        return Ok(definitions);
    }
    let old = pi.definitions.snapshot();
    let last = replaced.last().copied();
    // Without the table's last partition the end may change, MAXVALUE included.
    let (Some(last), Some(added)) = (last.filter(|last| last + 1 != old.len()), definitions.last()) else {
        return Ok(definitions);
    };
    if pi.partition_type != PartitionType::RANGE {
        return Ok(definitions);
    }
    let moved = if pi.columns.is_empty() {
        let unsigned = crate::partition::is_part_expr_unsigned(ctx, tb_info);
        let value = |definition: &StoredDefinition| {
            crate::partition::get_range_value(ctx, &definition.less_than.snapshot()[0], unsigned)
                .map(|(value, _)| value)
        };
        value(&old[last])? != value(added)?
    } else {
        crate::partition::check_two_range_columns(ctx, added, &old[last], &pi, tb_info)?
            || crate::partition::check_two_range_columns(ctx, &old[last], added, &pi, tb_info)?
    };
    if moved {
        return Err(refuse(&tidb_dbterror::ERR_RANGE_NOT_INCREASING));
    }
    Ok(definitions)
}
