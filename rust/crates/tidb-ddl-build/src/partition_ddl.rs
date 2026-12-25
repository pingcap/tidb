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

//! Go `pkg/ddl/executor.go`'s partition management, checked against the
//! table its `TableFromMeta` loads: ADD / DROP PARTITION (and INTERVAL's
//! FIRST / LAST PARTITION), `hashPartitionManagement` (ADD on HASH/KEY,
//! COALESCE), `ReorganizePartitions`, `AlterTablePartitioning` and
//! `RemovePartitioning`. Each answers what the job carries; the owner's job
//! steps apply it.

use tidb_ast::{PartitionDefinition, PartitionMethod, PartitionType, TablePartitioning};
use tidb_datatype::FieldType;
use tidb_terror::MysqlError;
use tidb_hack::GoCaseCompare;
use tidb_model::index::IndexInfo;
use tidb_model::table_info::TableInfo;
use tidb_model::partition::{partition_name_position, PartitionDefinition as StoredDefinition};
use tidb_table::partition_routing::{PartitionKind, PartitionExpr, RangeColumnBound};

use crate::table_partition::self;

/// Go `StatementContext.AppendNote(err)` for a refusal `IF [NOT] EXISTS` turns into a
/// note.
fn note(ctx: &tidb_metabuild::Context, proto: &tidb_terror::TerrorError, message: impl Into<String>) {
    ctx.append_note(tidb_context::WarnErr::Terror(proto.generate(message)));
}

/// Go `table.Table` as the partition DDL reads it: `Meta()`, and for a
/// partitioned table the partition expression Go builds from it
/// (`tables.newPartitionExpr`).
pub struct PartitionedTable<'a> {
    meta: &'a TableInfo,
    partition: Option<PartitionExpr>,
}

impl<'a> PartitionedTable<'a> {
    /// Go `TableFromMeta`'s partitioned half over `meta`.
    ///
    /// # Errors
    ///
    /// When the stored partitioning cannot be rebuilt.
    pub fn new(meta: &'a TableInfo) -> Result<Self, MysqlError> {
        let partition = meta
            .get_partition_info()
            .map(|partition| {
                let columns = meta.columns.iter_deref().collect::<Vec<_>>();
                tidb_table::table_from_meta::partition_spec_for(meta.name.original(), &columns, &partition.read())
            })
            .transpose()?;
        Ok(Self { meta, partition })
    }

    /// Go `Table.Meta()`.
    #[must_use]
    pub fn meta(&self) -> &TableInfo {
        self.meta
    }

    fn partition(&self) -> Option<&PartitionExpr> {
        self.partition.as_ref()
    }

    /// Go `Meta().GetPartitionInfo().Definitions`.
    fn definitions(&self) -> Vec<StoredDefinition> {
        self.meta
            .get_partition_info()
            .map(|pi| pi.read().definitions.snapshot())
            .unwrap_or_default()
    }

    /// Go `Meta().GetPartitionInfo().Expr`.
    fn partition_expr(&self) -> String {
        self.meta
            .get_partition_info()
            .map(|pi| pi.read().expr.clone())
            .unwrap_or_default()
    }

    /// Go `TableInfo.Indices`.
    fn indexes(&self) -> Vec<IndexInfo> {
        self.meta
            .indices
            .iter_deref()
            .map(|index| index.read().clone())
            .collect()
    }
}

/// Go's partition-management refusal of a table with AFFINITY
/// (`ErrGeneralUnsupportedDDL`, 8200).
pub fn refuse_affinity(table: &PartitionedTable<'_>, operation: &str) -> Result<(), MysqlError> {
    if table.meta.affinity.is_some() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[
                format!("{} of a table with AFFINITY option", operation).into(),
            ]),
        ));
    }
    Ok(())
}

/// What a HASH/KEY reorganization asks for (Go `hashPartitionManagement`).
#[derive(Clone, Copy)]
pub enum HashPartitionManagement<'a> {
    /// `ADD PARTITION PARTITIONS n` or `ADD PARTITION (definitions)`.
    Add {
        /// The written `PARTITIONS n`, zero for a definition list.
        count: u64,
        /// The written definitions.
        definitions: &'a [tidb_ast::PartitionDefinition],
    },
    /// `COALESCE PARTITION n`.
    Coalesce(u64),
}

/// Go `hashPartitionManagement` and the `ReorganizePartitions` it calls for
/// a HASH/KEY table, planned against `table`: every partition is reorganized
/// into `buildHashPartitionDefinitions`' list -- the existing definitions
/// keep their names, comments and placement policies, the written ones
/// follow, and the rest are named `p{i}` -- whose names must be unique
/// (1517), every row is re-hashed into a fresh physical table, and the global
/// indexes are recreated. Refusals in Go's order: a non-partitioned table
/// (1505), AFFINITY (8200), a COALESCE on another method (1509), a count
/// below one (1515) or one removing the last partition (1508), and a value
/// clause on an added definition (1480).
pub fn hash_partition_management(
    table: &PartitionedTable<'_>,
    change: HashPartitionManagement<'_>,
    ctx: &tidb_metabuild::Context,
    host: &mut dyn ReorgHost,
) -> Result<PartitionReorgPlan, MysqlError> {
    let Some(partition) = table.partition() else {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    };
    let hash_or_key = matches!(
        partition.kind,
        tidb_table::partition_routing::PartitionKind::Hash
            | tidb_table::partition_routing::PartitionKind::Key
    );
    refuse_affinity(
        table,
        match change {
            HashPartitionManagement::Add { .. } => "ADD PARTITION",
            HashPartitionManagement::Coalesce(_) => "COALESCE PARTITION",
        },
    )?;
    let existing = table.definitions();
    let (count, written) = match change {
        HashPartitionManagement::Add { count, definitions } => {
            for definition in definitions {
                let (method, clause) = match definition.clause {
                    tidb_ast::PartitionDefinitionClause::None => continue,
                    tidb_ast::PartitionDefinitionClause::LessThan(_) => ("RANGE", "LESS THAN"),
                    tidb_ast::PartitionDefinitionClause::In(_)
                    | tidb_ast::PartitionDefinitionClause::Default => ("LIST", "IN"),
                    tidb_ast::PartitionDefinitionClause::History { .. } => {
                        ("SYSTEM_TIME", "HISTORY")
                    }
                };
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_PARTITION_WRONG_VALUES
                        .gen_with_stack_by_args(&[
                            method.to_string().into(),
                            clause.to_string().into(),
                        ]),
                ));
            }
            let added = if definitions.is_empty() {
                count as usize
            } else {
                definitions.len()
            };
            (existing.len() + added, definitions)
        }
        HashPartitionManagement::Coalesce(count) => {
            // Go's ErrCoalesceOnlyOnHashPartition fires on HASH and KEY
            // alike (oracle g-partition: COALESCE on a KEY table is ok).
            if !hash_or_key {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_COALESCE_ONLY_ON_HASH_PARTITION
                        .gen_with_stack_by_args(&[]),
                ));
            }
            if count < 1 {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_ast::ast_errors::ERR_COALESCE_PARTITION_NO_PARTITION
                        .gen_with_stack_by_args(&[]),
                ));
            }
            if count as usize >= existing.len() {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_DROP_LAST_PARTITION.gen_with_stack_by_args(&[]),
                ));
            }
            (existing.len() - count as usize, &[][..])
        }
    };
    if count > crate::table_partition::MAX_PARTITIONS as usize {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_MANY_PARTITIONS.gen_with_stack_by_args(&[]),
        ));
    }
    let mut built = Vec::with_capacity(count);
    for ordinal in 0..count {
        if let Some(definition) = existing.get(ordinal) {
            built.push((
                definition.name.original().to_owned(),
                definition.comment.clone(),
                definition
                    .placement_policy_ref
                    .as_ref()
                    .map(|reference| reference.read().clone()),
            ));
        } else if let Some(definition) = written.get(ordinal - existing.len()) {
            built.push((
                definition.name.clone(),
                crate::table_partition::partition_definition_comment(definition, ctx, false)?,
                crate::table_partition::partition_definition_placement(definition),
            ));
        } else {
            built.push((format!("p{ordinal}"), String::new(), None));
        }
    }
    // Go `checkPartitionNameUnique` over the reorganized definitions.
    let mut seen = std::collections::HashSet::with_capacity(built.len());
    for (name, _, _) in &built {
        if !seen.insert(crate::table_partition::go_to_lower(name)) {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_SAME_NAME_PARTITION
                    .gen_with_stack_by_args(&[(name.clone()).to_string().into()]),
            ));
        }
    }
    let mut definitions = built
        .into_iter()
        .map(|(name, comment, placement_policy)| StoredDefinition {
            name: tidb_ast::CiString::new(name),
            comment,
            placement_policy_ref: placement_policy.map(tidb_model::GoShared::new),
            ..StoredDefinition::default()
        })
        .collect::<Vec<_>>();
    // Go `handlePartitionPlacement`: each policy must exist.
    host.handle_partition_placement(&mut definitions)?;
    // Go `buildPartitionDefinitionsInfo` ->
    // `rebuildStorageClassForPartitionDefinitions` over the reorganized list.
    crate::storage_class::rebuild_storage_class_for_partitions(
        &table.meta.engine_attribute,
        &partition.kind,
        &table.partition_expr(),
        &mut definitions,
        ctx,
    )?;
    // Every partition gets a fresh physical id, as Go's reorganize does.
    for definition in &mut definitions {
        definition.id = host.allocate_table_id();
    }
    let source_ids = existing.iter().map(|definition| definition.id).collect();
    let key = matches!(partition.kind, tidb_table::partition_routing::PartitionKind::Key);
    let mut stored = tidb_model::partition::PartitionInfo {
        partition_type: if key {
            tidb_ast::PartitionType::KEY
        } else {
            tidb_ast::PartitionType::HASH
        },
        enable: true,
        num: definitions.len() as u64,
        expr: if key {
            String::new()
        } else {
            table
                .meta
                .get_partition_info()
                .map(|pi| pi.read().expr.clone())
                .unwrap_or_default()
        },
        is_empty_columns: false,
        ..tidb_model::partition::PartitionInfo::default()
    };
    if key {
        stored.columns = partition
            .dependencies
            .iter()
            .map(|name| tidb_ast::CiString::from(name.as_str()))
            .collect::<Vec<_>>()
            .into();
    }
    stored.definitions = definitions.into();
    Ok(PartitionReorgPlan {
        source_ids,
        interval_rewrite: None,
        stored: Some(stored),
    })
}

/// The partitioning an ADD or DROP PARTITION leaves, and Go's job-query
/// rewrite for INTERVAL's FIRST / LAST PARTITION sugar (the written clause and
/// the partitions it stands for).
pub struct PartitionChange {
    /// Go `PartitionInfo.Definitions` after the change.
    pub definitions: Vec<StoredDefinition>,
    /// Go `ctx.SetValue(sessionctx.QueryString, ...)`'s rewrite, as
    /// (written, generated) text.
    pub query_rewrite: Option<(String, String)>,
}

/// Go's partition-change builders over one table, for the DDL job path:
/// `buildAddedPartitionInfo` / `checkAddPartition` /
/// `CheckAndUpdateAddedPartitionDefinitions` for an ADD (and INTERVAL's LAST
/// PARTITION), `CheckDropTablePartition` for a DROP (and INTERVAL's FIRST
/// PARTITION). `table` is the stored table as Go's `TableFromMeta` loads it;
/// added partitions carry no ids yet (Go's `assignGIDsForJobs` draws them).
///
/// # Errors
///
/// The builders' refusals.
pub fn plan_partition_change(
    table: &PartitionedTable<'_>,
    action: &tidb_ast::AlterPartitionAction,
    ctx: &tidb_metabuild::Context,
) -> Result<PartitionChange, MysqlError> {
    if table.partition().is_none() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    }
    let mut definitions = table.definitions();
    let mut query_rewrite = None;
    match action {
        tidb_ast::AlterPartitionAction::Add {
            if_not_exists,
            spec,
            ..
        } => {
            if let Some((added, _)) = add_table_partitions(table, *if_not_exists, spec, ctx)? {
                definitions.extend(added);
            }
        }
        tidb_ast::AlterPartitionAction::LastPartitionLessThan { expr, .. } => {
            let (added, _, rewrite) = plan_last_partition_less_than(table, expr, ctx)?;
            definitions.extend(added);
            query_rewrite = Some(rewrite);
        }
        tidb_ast::AlterPartitionAction::Drop { if_exists, names } => {
            if let Some(ordinals) = drop_partition_ordinals(table, *if_exists, names, ctx)? {
                drop_partitions(&mut definitions, &ordinals);
            }
        }
        tidb_ast::AlterPartitionAction::FirstPartitionLessThan { expr, .. } => {
            let (ordinals, rewrite) = drop_table_partition(table, expr, ctx)?;
            drop_partitions(&mut definitions, &ordinals);
            query_rewrite = Some(rewrite);
        }
        _ => {
            return Err(tidb_terror::MysqlError::unknown(
                "the job path plans only ADD and DROP PARTITION changes",
            ));
        }
    }
    Ok(PartitionChange {
        definitions,
        query_rewrite,
    })
}

/// Go `updateDroppingPartitionInfo`'s effect on the definitions: the ones at
/// `ordinals` leave.
fn drop_partitions(definitions: &mut Vec<StoredDefinition>, ordinals: &[usize]) {
    let mut ordinal = 0;
    definitions.retain(|_| {
        let keep = !ordinals.contains(&ordinal);
        ordinal += 1;
        keep
    });
}

/// Go `CheckDropTablePartition`.
#[inline]
pub fn check_drop_table_partition(meta: &TableInfo, part_lower_names: &[String]) -> Result<(), MysqlError> {
    let pi = meta
        .partition
        .as_ref()
        .expect("CheckDropTablePartition runs on a partitioned table");
    let pi = pi.read();
    if !matches!(pi.partition_type, tidb_ast::PartitionType::RANGE | tidb_ast::PartitionType::LIST) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_ONLY_ON_RANGE_LIST_PARTITION.gen_with_stack_by_args(&["DROP".into()]),
        ));
    }
    if meta.affinity.is_some() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&["DROP PARTITION of a table with AFFINITY option".into()]),
        ));
    }
    // To be error compatible with MySQL, we need to do this first!
    if pi.definitions.len() <= part_lower_names.len() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_DROP_LAST_PARTITION.gen_with_stack_by_args(&[]),
        ));
    }
    if !part_lower_names.is_empty()
        && !pi
            .definitions
            .with_visible(|defs| contains_drop_partition_names(defs, part_lower_names))
    {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_DROP_PARTITION_NON_EXISTENT.gen_with_stack_by_args(&["DROP".into()]),
        ));
    }
    Ok(())
}

fn contains_drop_partition_names(
    definitions: &[StoredDefinition],
    part_lower_names: &[String],
) -> bool {
    // Short DROP lists can check for duplicates and matches without allocating.
    if part_lower_names.len() <= 16 {
        return part_lower_names.iter().enumerate().all(|(i, name)| {
            !part_lower_names[..i].contains(name)
                && partition_name_position(definitions, name).is_some()
        });
    }
    // A duplicate request and a missing name produce the same MySQL error.
    let mut remaining: std::collections::HashSet<_> =
        part_lower_names.iter().map(String::as_str).collect();
    if remaining.len() != part_lower_names.len() {
        return false;
    }
    definitions.iter().any(|def| {
        remaining.remove(def.name.lowercase());
        remaining.is_empty()
    })
}

/// Go executor `DropTablePartition` around `CheckDropTablePartition`: the
/// ordinals of the partitions `names` drops, or `None` when `IF EXISTS` met
/// a missing one (its error left as a note).
fn drop_partition_ordinals(
    table: &PartitionedTable<'_>,
    if_exists: bool,
    names: &[String],
    ctx: &tidb_metabuild::Context,
) -> Result<Option<Vec<usize>>, MysqlError> {
    if table.partition().is_none() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    }
    let part_names: Vec<String> = names.iter().map(|name| tidb_hack::go_to_lower(name)).collect();
    if let Err(error) = check_drop_table_partition(table.meta, &part_names) {
        let non_existent = tidb_dbterror::ERR_DROP_PARTITION_NON_EXISTENT.gen_with_stack_by_args(&["DROP".into()]);
        if if_exists && error.code == MysqlError::from_terror(&non_existent).code {
            ctx.append_note(tidb_context::WarnErr::Terror(non_existent));
            return Ok(None);
        }
        return Err(error);
    }
    Ok(Some(
        part_names
            .iter()
            .map(|pn| {
                table
                    .definitions()
                    .iter()
                    .position(|def| def.name.lowercase() == pn)
                    .expect("CheckDropTablePartition found every name")
            })
            .collect(),
    ))
}

/// What new definitions of an existing RANGE or LIST table are built against:
/// Go `BuildAddedPartitionInfo`'s copy of the table's `Type` and `Columns`,
/// with the columns' types and `isPartExprUnsigned`.
struct ExistingMethod<'a> {
    kind: PartitionType,
    columns: &'a [String],
    field_types: &'a [FieldType],
    unsigned: bool,
}

impl<'a> ExistingMethod<'a> {
    /// `None` for a method whose definitions carry no values.
    fn of(partition: &'a PartitionExpr) -> Option<Self> {
        let columns = partition.dependencies.as_slice();
        let (kind, columns, field_types, unsigned) = match &partition.kind {
            PartitionKind::Range { unsigned, .. } => (PartitionType::RANGE, &[][..], &[][..], *unsigned),
            PartitionKind::List { unsigned, .. } => (PartitionType::LIST, &[][..], &[][..], *unsigned),
            PartitionKind::RangeColumns { field_types, .. } => {
                (PartitionType::RANGE, columns, field_types.as_slice(), false)
            }
            PartitionKind::ListColumns { field_types, .. } => {
                (PartitionType::LIST, columns, field_types.as_slice(), false)
            }
            PartitionKind::Hash | PartitionKind::Key | PartitionKind::None => return None,
        };
        Some(Self { kind, columns, field_types, unsigned })
    }

    /// Go `buildPartitionDefinitionsInfo`, over `definitions`.
    fn build(
        &self,
        definitions: &[PartitionDefinition],
        ctx: &tidb_metabuild::Context,
    ) -> Result<table_partition::BuiltPartitions, MysqlError> {
        table_partition::build_partition_definitions_info(
            self.kind,
            self.field_types,
            self.unsigned,
            definitions,
            0,
            &mut || 0,
            ctx,
        )
    }
}

/// Go `AddTablePartitions` for a RANGE or LIST table: `BuildAddedPartitionInfo`
/// and `CheckAndUpdateAddedPartitionDefinitions`, which checks the table's
/// definitions and the added ones as one list. Answers the added definitions,
/// without ids; `None` when `IF NOT EXISTS` met an existing name (Go's note is
/// left on `ctx`).
pub fn add_table_partitions(
    table: &PartitionedTable<'_>,
    if_not_exists: bool,
    spec: &tidb_ast::AddPartitionSpec,
    ctx: &tidb_metabuild::Context,
) -> Result<Option<(Vec<StoredDefinition>, PartitionKind)>, MysqlError> {
    let Some(partition) = table.partition() else {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    };
    refuse_affinity(table, "ADD PARTITION")?;
    let Some(method) = ExistingMethod::of(partition) else {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTITION.gen_with_stack_by_args(&[]),
        ));
    };
    // A bare count carries no definitions.
    let written = match spec {
        tidb_ast::AddPartitionSpec::Definitions(definitions) => definitions.as_slice(),
        tidb_ast::AddPartitionSpec::Count(_) => &[],
    };
    if written.is_empty() {
        return Err(MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                .gen_with_stack_by_args(&[method.kind.sql().into()]),
        ));
    }
    let existing = table.definitions();
    let mut definitions = tidb_table::partition_metadata::stored_definitions_as_ast(&existing)?;
    definitions.extend_from_slice(written);
    let built = method.build(&definitions, ctx)?;
    if matches!(
        partition.kind,
        PartitionKind::List { default_partition: Some(_), .. }
            | PartitionKind::ListColumns { default_partition: Some(_), .. }
    ) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&["ADD List partition, already contains DEFAULT partition. Please use REORGANIZE PARTITION instead".into()]),
        ));
    }
    let (mut checked, kind) = match built.check_constraints(method.columns) {
        Ok(checked) => checked,
        Err(error) if if_not_exists && error.identity == Some(tidb_dbterror::ERR_SAME_NAME_PARTITION.identity()) => {
            note(ctx, &tidb_dbterror::ERR_SAME_NAME_PARTITION, error.message);
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    table_partition::fill_stored_bounds(&definitions, &kind, &mut checked, ctx)?;
    crate::storage_class::rebuild_storage_class_for_partitions(
        &table.meta.engine_attribute,
        &kind,
        &table.partition_expr(),
        &mut checked,
        ctx,
    )?;
    let added = checked.split_off(existing.len());
    Ok(Some((added, kind)))
}

/// Go `DropTablePartition` for `FIRST PARTITION LESS THAN (expr)` over
/// `table`: the ordinals of the partitions the INTERVAL names below the new
/// first one. Go's job-query rewrite (the clause becomes the names) is left
/// on `ctx`.
pub fn drop_table_partition(
    table: &PartitionedTable<'_>,
    bound: &tidb_ast::NodeBox<tidb_ast::Expr>,
    ctx: &tidb_metabuild::Context,
) -> Result<(Vec<usize>, (String, String)), MysqlError> {
    let Some(partition) = table.partition() else {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    };
    let unsupported = |message: &str| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&[message.into()]),
        )
    };
    let Some(interval) = crate::partition_interval::get_partition_interval_from_table(partition, &table.definitions(), ctx) else {
        return Err(unsupported(
            "FIRST PARTITION, does not seem like an INTERVAL partitioned table",
        ));
    };
    let generated = crate::partition_interval::generate_part_defs_from_interval(
        &interval.interval(),
        crate::partition_interval::IntervalStatement::DropFirst(bound),
        interval.column.as_ref(),
        table.definitions().len(),
        ctx,
    )?;
    let null_offset = usize::from(interval.null_partition);
    if generated.is_empty() || generated.len() >= table.definitions().len() - null_offset {
        return Err(unsupported(
            "FIRST PARTITION, number of partitions does not match",
        ));
    }
    if generated.len() <= 1 {
        return Err(unsupported(
            "FIRST PARTITION, given value does not generate a list of partition names to be dropped",
        ));
    }
    // The last generated partition becomes the new first one.
    let names = table.definitions()[null_offset..null_offset + generated.len() - 1]
        .iter()
        .map(|definition| definition.name.original().to_owned())
        .collect::<Vec<_>>();
    let ordinals = drop_partition_ordinals(table, false, &names, ctx)?
        .expect("without IF EXISTS a missing partition is an error");
    // Go `DropTablePartition` rewrites the job's query: the FIRST clause
    // becomes the partitions it names.
    let replacement = format!(
        "DROP PARTITION {}",
        names
            .iter()
            .map(|name| crate::table_partition::escape_identifier(name, ctx.get_sql_mode().has_ansi_quotes_mode()))
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok((
        ordinals,
        (
            String::from_utf8_lossy(bound.original_text()).into_owned(),
            replacement,
        ),
    ))
}

/// Go `AddTablePartitions` for `LAST PARTITION LESS THAN (expr)`
/// (`buildAddedPartitionDefs`) over `table`: the INTERVAL the table was
/// generated with extends it up to the new last bound. Answers what
/// [`plan_add_partitions`] answers; Go's job-query rewrite (the clause
/// becomes the added partitions) is left on `ctx`.
pub fn plan_last_partition_less_than(
    table: &PartitionedTable<'_>,
    bound: &tidb_ast::NodeBox<tidb_ast::Expr>,
    ctx: &tidb_metabuild::Context,
) -> Result<(Vec<StoredDefinition>, PartitionKind, (String, String)), MysqlError> {
    let Some(partition) = table.partition() else {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    };
    refuse_affinity(table, "ADD PARTITION")?;
    let unsupported = |message: &str| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&[message.into()]),
        )
    };
    match partition.kind {
        PartitionKind::Hash | PartitionKind::Key => {
            return Err(unsupported("LAST PARTITION of HASH/KEY partitioned table"))
        }
        PartitionKind::List { .. } | PartitionKind::ListColumns { .. } => {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                    .gen_with_stack_by_args(&["LIST".into()]),
            ))
        }
        _ => {}
    }
    let Some(interval) = crate::partition_interval::get_partition_interval_from_table(partition, &table.definitions(), ctx) else {
        return Err(unsupported(
            "LAST PARTITION, does not seem like an INTERVAL partitioned table",
        ));
    };
    if interval.maxvalue_partition {
        return Err(unsupported("LAST PARTITION when MAXVALUE partition exists"));
    }
    let definitions = crate::partition_interval::generate_part_defs_from_interval(
        &interval.interval(),
        crate::partition_interval::IntervalStatement::AddLast(bound),
        interval.column.as_ref(),
        table.definitions().len(),
        ctx,
    )?;
    let (added_definitions, added_kind) = add_table_partitions(
        table,
        false,
        &tidb_ast::AddPartitionSpec::Definitions(definitions),
        ctx,
    )?
    .expect("without IF NOT EXISTS an existing partition is an error");
    let text = crate::table_partition::append_partition_defs(
        &added_definitions,
        &added_kind,
        ctx.get_sql_mode().has_ansi_quotes_mode(),
    );
    let rewrite = (
        String::from_utf8_lossy(bound.original_text()).into_owned(),
        format!("ADD PARTITION {}", text.trim_start_matches('\n')),
    );
    Ok((added_definitions, added_kind, rewrite))
}

/// Go `TableInfo.Columns`' names and types, the list the partition builders
/// resolve against.
fn names_and_types(meta: &TableInfo) -> (Vec<String>, Vec<FieldType>) {
    meta
        .columns
        .iter_deref()
        .map(|column| {
            let column = column.read();
            (column.name.original().to_owned(), column.field_type.clone())
        })
        .unzip()
}

/// The clustered primary key's column offsets in [`names_and_types`]:
/// Go `GetPkColInfo` for an integer handle, the PRIMARY index's columns for a
/// common handle, none for a heap table.
fn handle_offsets(table: &PartitionedTable<'_>) -> Vec<usize> {
    let meta = table.meta;
    let names = names_and_types(table.meta).0;
    let offset_of = |name: &str| names.iter().position(|candidate| candidate.go_lower_eq(name));
    if meta.pk_is_handle {
        return meta
            .columns
            .iter_deref()
            .find(|column| column.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
            .and_then(|column| offset_of(column.read().name.original()))
            .into_iter()
            .collect();
    }
    if meta.is_common_handle {
        if let Some(primary) = meta.indices.iter_deref().find(|index| index.read().primary) {
            return primary
                .read()
                .columns
                .iter_deref()
                .filter_map(|column| offset_of(column.read().name.original()))
                .collect();
        }
    }
    Vec::new()
}

/// What a partition reorganization needs from the catalog that owns the
/// table: the ids Go's submitter allocates, and the placement policies a new
/// definition may name.
pub trait ReorgHost {
    /// Go `genGlobalIDs`, one id.
    fn allocate_table_id(&mut self) -> i64;
    /// Go `handlePartitionPlacement`: every policy a new definition names
    /// must exist, and the reference records its id; under
    /// `tidb_placement_mode = 'IGNORE'` the references are removed instead.
    fn handle_partition_placement(
        &mut self,
        definitions: &mut [StoredDefinition],
    ) -> Result<(), MysqlError>;
}

/// A partition reorganization planned against the table before it: Go's
/// executor checks and the job's first state, and what `onReorganizePartition`
/// leaves behind once the job is done.
pub struct PartitionReorgPlan {
    /// The physical ids the reorganization replaces.
    pub source_ids: Vec<i64>,
    /// Go `rewritePartitionQueryString`: INTERVAL sugar's job query records
    /// the partitions it generated, as (written, generated) text.
    pub interval_rewrite: Option<(String, String)>,
    /// The partition metadata the table stores afterwards, rendered as Go
    /// stores it (folded COLUMNS bounds, written expression bounds), the new
    /// definitions under the host's placeholder ids; `None` once
    /// partitioning is removed.
    pub stored: Option<tidb_model::partition::PartitionInfo>,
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
    partition: &tidb_model::partition::PartitionInfo,
) -> Result<Vec<usize>, MysqlError> {
    let definitions = partition.definitions.snapshot();
    let mut ordinals: Vec<usize> = Vec::with_capacity(names.len());
    for name in names {
        let Some(ordinal) = definitions.iter().position(|definition| {
            table_partition::partition_names_equal(definition.name.original(), name)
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

/// Go `checkAndNormalizeReorgPartitionDefinitions` for REORGANIZE PARTITION
/// of a RANGE or LIST table: the `written` definitions, evaluated and checked
/// within the list the reorganization leaves.
fn check_and_normalize_reorg_partition_definitions(
    table: &PartitionedTable<'_>,
    partition: &PartitionExpr,
    method: &ExistingMethod<'_>,
    replaced: &[usize],
    written: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let existing = tidb_table::partition_metadata::stored_definitions_as_ast(&table.definitions())?;
    let count = existing.len();
    let definitions = get_reorganized_definitions(existing, written.to_vec(), replaced);
    let (mut checked, kind) = method.build(&definitions, ctx)?.check_constraints(method.columns)?;
    table_partition::fill_stored_bounds(&definitions, &kind, &mut checked, ctx)?;
    crate::storage_class::rebuild_storage_class_for_partitions(
        &table.meta.engine_attribute,
        &kind,
        &table.partition_expr(),
        &mut checked,
        ctx,
    )?;
    let (Some(&first), Some(&last)) = (replaced.first(), replaced.last()) else {
        return Err(MysqlError::unknown(format!(
            "invalid partition definition range [-1, {}) for {} final definitions",
            written.len() as i64 - 1,
            checked.len()
        )));
    };
    // Unless the last partition is replaced, the new last bound must equal
    // the old one.
    if last != count - 1 {
        let new_last = first + written.len() - 1;
        let same_end = match (&partition.kind, &kind) {
            (
                PartitionKind::Range { less_than: old, .. },
                PartitionKind::Range { less_than: new, .. },
            ) => old[last] == new[new_last],
            (
                PartitionKind::RangeColumns { less_than: old, field_types },
                PartitionKind::RangeColumns { less_than: new, .. },
            ) => range_columns_bounds_equal(&old[last], &new[new_last], field_types)?,
            _ => true,
        };
        if !same_end {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_RANGE_NOT_INCREASING.gen_with_stack_by_args(&[]),
            ));
        }
    }
    Ok(checked.drain(first..first + written.len()).collect())
}

/// Go `ReorganizePartitions`, planned against `table`. The answer stores only
/// the new definitions.
pub fn reorganize_partitions(
    table: &PartitionedTable<'_>,
    names: &[String],
    definitions: &[PartitionDefinition],
    ctx: &tidb_metabuild::Context,
    host: &mut dyn ReorgHost,
) -> Result<PartitionReorgPlan, MysqlError> {
    let (Some(partition), Some(info)) = (table.partition(), table.meta.get_partition_info()) else {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    };
    refuse_affinity(table, "REORGANIZE PARTITION")?;
    let Some(method) = ExistingMethod::of(partition) else {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_REORGANIZE_PARTITION.gen_with_stack_by_args(&[]),
        ));
    };
    let mut info = info.read().clone_like_go();
    let replaced = get_replaced_partition_ids(names, &info)?;
    // Go `BuildAddedPartitionInfo`: RANGE and LIST need written definitions.
    if definitions.is_empty() {
        return Err(MysqlError::from_terror(
            &tidb_ast::ast_errors::ERR_PARTITIONS_MUST_BE_DEFINED
                .gen_with_stack_by_args(&[method.kind.sql().into()]),
        ));
    }
    let mut added = check_and_normalize_reorg_partition_definitions(
        table, partition, &method, &replaced, definitions, ctx,
    )?;
    host.handle_partition_placement(&mut added)?;
    for definition in &mut added {
        definition.id = host.allocate_table_id();
    }
    let old = info.definitions.snapshot();
    info.definitions = added.into();
    Ok(PartitionReorgPlan {
        source_ids: replaced.iter().map(|ordinal| old[*ordinal].id).collect(),
        interval_rewrite: None,
        stored: Some(info),
    })
}

/// The part of Go `validateReorganizePartition` that checks the definitions
/// a job adds against the table the job finds, which another job may have
/// changed since the statement was admitted. `part_info` keeps the
/// definitions as they are evaluated now.
///
/// # Errors
///
/// What the statement would answer for the table as it is now.
pub fn recheck_reorg_partition(
    meta: &TableInfo,
    schema: &str,
    action: tidb_model::ActionType,
    part_names: &[String],
    part_info: &mut tidb_model::partition::PartitionInfo,
    ctx: &tidb_metabuild::Context,
) -> Result<(), MysqlError> {
    let current = meta
        .partition
        .as_ref()
        .expect("getReorgPartitionInfo gives the table a partitioning")
        .read()
        .clone_like_go();
    let replaced = get_replaced_partition_ids(part_names, &current)?;
    let mut added = part_info.definitions.snapshot();
    let written = tidb_table::partition_metadata::stored_definitions_as_ast(&added)?;
    let checked = if action == tidb_model::ActionType::ACTION_REORGANIZE_PARTITION {
        let table = PartitionedTable::new(meta)?;
        let partition = table.partition().expect("a reorganized table is partitioned");
        match ExistingMethod::of(partition) {
            Some(method) => check_and_normalize_reorg_partition_definitions(
                &table, partition, &method, &replaced, &written, ctx,
            )?,
            None => {
                let mut checked = added.clone();
                crate::storage_class::rebuild_storage_class_for_partitions(
                    &meta.engine_attribute,
                    &partition.kind,
                    &current.expr,
                    &mut checked,
                    ctx,
                )?;
                checked
            }
        }
    } else {
        let checked = if action == tidb_model::ActionType::ACTION_ALTER_TABLE_PARTITIONING {
            rebuild_table_partitioning(meta, schema, part_info, written, ctx)?
        } else {
            added.clone()
        };
        // Every partition is to be replaced; one added since is not.
        if span(&replaced) != current.definitions.len() {
            return Err(MysqlError::from_terror(&tidb_dbterror::ERR_ALTER_OPERATION_NOT_SUPPORTED));
        }
        checked
    };
    for (added, checked) in added.iter_mut().zip(checked) {
        added.less_than = checked.less_than;
        added.in_values = checked.in_values;
        added.storage_class_tier = checked.storage_class_tier;
        added.storage_class_transitions = checked.storage_class_transitions;
    }
    part_info.definitions = added.into();
    Ok(())
}

/// ALTER TABLE ... PARTITION BY's definitions, built again from the job's
/// `part_info` over the columns of `meta`.
fn rebuild_table_partitioning(
    meta: &TableInfo,
    schema: &str,
    part_info: &tidb_model::partition::PartitionInfo,
    definitions: Vec<PartitionDefinition>,
    ctx: &tidb_metabuild::Context,
) -> Result<Vec<StoredDefinition>, MysqlError> {
    let expr = if part_info.expr.is_empty() {
        None
    } else {
        Some(tidb_model::generated_expr::parse_expression(&part_info.expr).map_err(|error| {
            MysqlError::from_terror(&tidb_util::misc::syntax_error(error.message))
        })?)
    };
    let clause = TablePartitioning {
        method: PartitionMethod {
            kind: part_info.partition_type,
            linear: false,
            expr,
            columns: part_info
                .columns
                .snapshot()
                .iter()
                .map(|name| tidb_ast::name_path([name.original()]))
                .collect(),
            key_algorithm: None,
            unit: None,
            limit: 0,
            count: definitions.len() as u64,
            interval: None,
        },
        subpartition: None,
        definitions,
        update_indexes: Vec::new(),
    };
    let (names, types) = names_and_types(meta);
    // The indexes are checked on their own, one by one, as the job stages
    // their replacements.
    let (spec, info) = table_partition::build_table_partition_info(
        &clause,
        None,
        Some((schema, meta.name.lowercase())),
        &names,
        &types,
        &[],
        &[],
        &mut || 0,
        ctx,
    )?;
    let mut checked = info.definitions.snapshot();
    crate::storage_class::rebuild_storage_class_for_partitions(
        &meta.engine_attribute,
        &spec.kind,
        &info.expr,
        &mut checked,
        ctx,
    )?;
    Ok(checked)
}

/// Go `checkTwoRangeColumns` in both directions: neither bound is above the
/// other.
fn range_columns_bounds_equal(
    old: &[RangeColumnBound],
    new: &[RangeColumnBound],
    field_types: &[FieldType],
) -> Result<bool, MysqlError> {
    for ((old, new), field_type) in old.iter().zip(new).zip(field_types) {
        match (old, new) {
            (RangeColumnBound::MaxValue, RangeColumnBound::MaxValue) => {}
            (RangeColumnBound::Value(old), RangeColumnBound::Value(new)) => {
                let order =
                    tidb_expr::compare_datums_with_collation(old, new, field_type.collation())
                        .map_err(|_| {
                            tidb_terror::MysqlError::from_terror(
                                &tidb_dbterror::ERR_WRONG_TYPE_COLUMN_VALUE
                                    .gen_with_stack_by_args(&[]),
                            )
                        })?;
                if order != std::cmp::Ordering::Equal {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// Go `AlterTablePartitioning`, planned against `table`: the table is
/// repartitioned as `CREATE TABLE ... PARTITION BY` would partition it, and
/// takes a new table id.
pub fn alter_table_partitioning(
    table: &PartitionedTable<'_>,
    schema: &str,
    partitioning: &TablePartitioning,
    ctx: &tidb_metabuild::Context,
    host: &mut dyn ReorgHost,
) -> Result<PartitionReorgPlan, MysqlError> {
    let (spec, mut info, source_ids) = {
        refuse_affinity(table, "ALTER TABLE PARTITIONING")?;
        let (names, types) = names_and_types(table.meta);
        let handle_offsets = handle_offsets(table);
        let table_name = table.meta.name.lowercase().to_owned();
        let (spec, mut info) = table_partition::build_table_partition_info(
            partitioning,
            None,
            Some((schema, &table_name)),
            &names,
            &types,
            &table.indexes(),
            &handle_offsets,
            &mut || 0,
            ctx,
        )?;
        // Go `checkAddPartitionOnTemporaryMode`, inside
        // `checkPartitionDefinitionConstraints`.
        if table.meta.temp_table_type != tidb_model::TempTableType::NONE {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_NO_TEMPORARY.gen_with_stack_by_args(&[]),
            ));
        }
        let mut built = info.definitions.snapshot();
        crate::storage_class::rebuild_storage_class_for_partitions(
            &table.meta.engine_attribute,
            &spec.kind,
            &info.expr,
            &mut built,
            ctx,
        )?;
        host.handle_partition_placement(&mut built)?;
        info.definitions = built.into();
        // Go builds the reorganized table in the job's next state, and a KEY
        // method that resolved no column has no expression to build
        // (`extractPartitionExprColumns`).
        if matches!(spec.kind, PartitionKind::Key) && spec.dependencies.is_empty() {
            return Err(tidb_terror::MysqlError::unknown(
                "expression should not be an empty string".to_owned(),
            ));
        }
        // Go `buildTablePartitionInfo`'s UPDATE INDEXES checks.
        table_partition::apply_update_indexes(partitioning, &table.indexes(), &handle_offsets)?;
        let source_ids = match table.partition() {
            Some(_) => table.definitions().iter().map(|definition| definition.id).collect(),
            None => vec![table.meta.id],
        };
        (spec, info, source_ids)
    };
    // Go's submitter allocates the partition ids (then the new table id).
    let mut built = info.definitions.snapshot();
    for definition in &mut built {
        definition.id = host.allocate_table_id();
    }
    info.definitions = built.into();
    // Go `rewritePartitionQueryString`: INTERVAL sugar's job query records
    // the partitions it generated.
    let interval_rewrite = partitioning.method.interval.as_ref().map(|interval| {
        let definitions = crate::table_partition::append_partition_defs(
            &info.definitions.snapshot(),
            &spec.kind,
            ctx.get_sql_mode().has_ansi_quotes_mode(),
        );
        (
            String::from_utf8_lossy(interval.original_text()).into_owned(),
            definitions.trim_start_matches('\n').to_owned(),
        )
    });
    // Go master (74567244061): the rules can mean something new under the
    // new partition key.
    let mut new_meta = table.meta.clone_like_go();
    new_meta.partition = Some(tidb_model::GoShared::new(info.clone()));
    crate::storage_class_interval::check_storage_class_rules_for_new_partition_key(table.meta, &new_meta)?;
    Ok(PartitionReorgPlan {
        source_ids,
        interval_rewrite,
        stored: Some(info),
    })
}

/// Go `RemovePartitioning`, planned against `table`.
pub fn remove_partitioning(table: &PartitionedTable<'_>) -> Result<PartitionReorgPlan, MysqlError> {
    if table.partition().is_none() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        ));
    }
    refuse_affinity(table, "REMOVE PARTITIONING")?;
    let source_ids = table
        .definitions()
        .iter()
        .map(|definition| definition.id)
        .collect::<Vec<_>>();
    Ok(PartitionReorgPlan {
        source_ids,
        interval_rewrite: None,
        stored: None,
    })
}
