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

//! Go `ddl/executor.go`: the ALTER TABLE statements whose job ends in one
//! step. The owner's steps are in [`super::table`], [`super::index`],
//! [`super::column`], [`super::engine_attribute`] and [`super::ttl`].

use super::executor_alter::{Executor, ExecutorResult};
use super::table::{is_column_affected_by_charset_conversion, verify_no_overflow_shard_bits};
use super::*;
use crate::executor::ExecutorStore;
use tidb_model::{Ident, JobArgs};

/// The involving objects of a job that also reads a placement policy (Go's
/// `InvolvingSchemaInfo` of a table's own row and the policy's shared one).
fn involve_placement_policy(job: &mut Job, policy: Option<&GoShared<tidb_model::PolicyRefInfo>>) {
    let Some(policy) = policy else { return };
    job.involving_schema_info = GoSharedSlice::from_vec(vec![
        tidb_model::InvolvingSchemaInfo {
            database: job.schema_name.clone(),
            table: job.table_name.clone(),
            ..tidb_model::InvolvingSchemaInfo::default()
        },
        tidb_model::InvolvingSchemaInfo {
            policy: policy.read().name.lowercase().to_owned().into(),
            mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
            ..tidb_model::InvolvingSchemaInfo::default()
        },
    ]);
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.AlterTableEngineAttribute`.
    pub(super) fn alter_table_engine_attribute(
        &mut self,
        ident: &Ident,
        engine_attribute: String,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let job = {
            let table = table.read();
            // Go master (74567244061): the rule must fit the table's partition
            // key, and an interval selector waits for every node to evaluate it.
            tidb_ddl_build::storage_class_interval::check_storage_class_less_than_partition_key(
                &engine_attribute,
                &table,
            )?;
            tidb_ddl_build::storage_class_interval::check_storage_class_interval_compatibility(
                &engine_attribute,
            )?;
            self.table_job(ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::ModifyTableEngineAttribute(Some(GoShared::new(
                tidb_model::ModifyTableEngineAttributeArgs {
                    engine_attribute: GoField::new(engine_attribute.into()),
                },
            ))),
        )
    }

    /// Go `executor.AlterTableComment`.
    pub(super) fn alter_table_comment(&mut self, ident: &Ident, comment: &str) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        // Strict SQL mode refuses a comment that is too long, else it warns
        // and truncates.
        let comment = tidb_ddl_build::validate_comment_length(
            comment,
            ident.name.lowercase(),
            tidb_ddl_build::CommentOwner::Table,
            &self.context.metabuild_context(),
        )?;
        let job = self.table_job(ActionType::ACTION_MODIFY_TABLE_COMMENT, &schema, &table.read());
        self.do_ddl_job2(
            job,
            JobArgsValue::ModifyTableComment(Some(GoShared::new(tidb_model::ModifyTableCommentArgs {
                comment: GoField::new(comment.into()),
            }))),
        )
    }

    /// Go `executor.AlterIndexVisibility`.
    pub(super) fn alter_index_visibility(
        &mut self,
        ident: &Ident,
        index_name: &str,
        visibility: tidb_ast::IndexVisibility,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let index_name = CiString::new(index_name);
        let invisible = visibility == tidb_ast::IndexVisibility::Invisible;
        let catalog = self.info_schema()?;
        let job = {
            let table = table.read();
            if super::index::validate_alter_index_visibility(
                &index_name,
                invisible,
                &table,
                self.multi_schema_info.is_some(),
            )? {
                return Ok(());
            }
            super::materialized_view::check_index_operation_materialized_view_constraints(
                &table,
                "ALTER INDEX",
                false,
            )?;
            if invisible && self.multi_schema_info.is_none() {
                super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints(
                    self.context,
                    &catalog,
                    ident.schema.original(),
                    &table,
                    index_name.original(),
                    "ALTER INDEX INVISIBLE",
                )?;
            }
            self.table_job(ActionType::ACTION_ALTER_INDEX_VISIBILITY, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterIndexVisibility(Some(GoShared::new(
                tidb_model::AlterIndexVisibilityArgs {
                    index_name: GoField::new(index_name),
                    invisible: GoField::new(invisible),
                },
            ))),
        )
    }

    /// Go `executor.RenameIndex`.
    pub(super) fn rename_index(&mut self, ident: &Ident, from: &str, to: &str) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (from, to) = (CiString::new(from), CiString::new(to));
        let job = {
            let table = table.read();
            super::index::check_rename_index_cache(&table)?;
            if super::index::validate_rename_index(&from, &to, &table)? {
                return Ok(());
            }
            self.table_job(ActionType::ACTION_RENAME_INDEX, &schema, &table)
        };
        let index_arg = |index_name| tidb_model::IndexArg {
            index_name,
            ..tidb_model::IndexArg::default()
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::ModifyIndex(Some(GoShared::new(tidb_model::ModifyIndexArgs {
                index_args: vec![index_arg(from), index_arg(to)].into(),
                ..tidb_model::ModifyIndexArgs::default()
            }))),
        )
    }

    /// Go `executor.DropForeignKey`.
    pub(super) fn drop_foreign_key(&mut self, ident: &Ident, fk_name: &str) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let fk_name = CiString::new(fk_name);
        let mut job = {
            let table = table.read();
            if !table
                .foreign_keys
                .iter_deref()
                .any(|fk| fk.read().name.lowercase() == fk_name.lowercase())
            {
                let error = &tidb_infoschema::infoschema_errors::ERR_FOREIGN_KEY_NOT_EXISTS;
                return Err(error.gen_with_stack_by_args(&[fk_name.original().into()]).into());
            }
            self.table_job(ActionType::ACTION_DROP_FOREIGN_KEY, &schema, &table)
        };
        job.schema_state = SchemaState::PUBLIC;
        self.do_ddl_job2(
            job,
            JobArgsValue::DropForeignKey(Some(GoShared::new(tidb_model::DropForeignKeyArgs {
                foreign_key_name: GoField::new(fk_name),
            }))),
        )
    }

    /// Go `executor.AlterTableCharsetAndCollate`.
    pub(super) fn alter_table_charset_and_collate(
        &mut self,
        ident: &Ident,
        to_charset: &str,
        to_collate: &str,
        needs_overwrite_cols: bool,
    ) -> ExecutorResult {
        if to_charset.is_empty() && to_collate.is_empty() {
            return Err(tidb_dbterror::ERR_UNKNOWN_CHARACTER_SET.gen_with_stack_by_args(&["".into()]).into());
        }
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let catalog = self.info_schema()?;
        let (job, args) = {
            let table = table.read();
            // An omitted charset does not change; an omitted collation is the
            // default one of the charset.
            let to_charset = if to_charset.is_empty() { table.charset.clone() } else { to_charset.to_owned() };
            let to_collate = if to_collate.is_empty() {
                tidb_ddl_build::column_types::get_default_collation(
                    &to_charset,
                    self.context.default_collation_for_utf8mb4(),
                )?
            } else {
                to_collate.to_owned()
            };
            if check_alter_table_charset(&table, &schema.read(), &to_charset, &to_collate, needs_overwrite_cols)? {
                return Ok(());
            }
            // Go: "Combined ALTER reaches its actual column states in the
            // owner's batch."
            if needs_overwrite_cols && self.multi_schema_info.is_none() {
                for column in table.columns.iter_deref() {
                    let column = column.read();
                    if !is_column_affected_by_charset_conversion(&column, &to_charset, &to_collate) {
                        continue;
                    }
                    let masked = catalog
                        .masking_policy_by_table_column(&tidb_gocontext::Context::background(), table.id, column.id)?
                        .is_some();
                    if masked {
                        return Err(super::modify_column::unsupported_modify_column(
                            "masked column charset/collation change is forbidden",
                        )
                        .into());
                    }
                }
            }
            (
                self.table_job(ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE, &schema, &table),
                tidb_model::ModifyTableCharsetAndCollateArgs {
                    to_charset: GoField::new(to_charset.into()),
                    to_collate: GoField::new(to_collate.into()),
                    needs_overwrite_columns: GoField::new(needs_overwrite_cols),
                },
            )
        };
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyTableCharsetAndCollateJob",
            &mut (),
        );
        self.do_ddl_job2(job, JobArgsValue::ModifyTableCharsetAndCollate(Some(GoShared::new(args))))
    }

    /// Go `executor.AlterColumn`: SET DEFAULT with `default_value`, else DROP
    /// DEFAULT.
    pub(super) fn alter_column(
        &mut self,
        ident: &Ident,
        column: &str,
        default_value: Option<&tidb_ast::Expr>,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, column) = {
            let table = table.read();
            let mut column = tidb_model::column::find_column_info(&table.columns, column)
                .filter(|column| column.read().state == SchemaState::PUBLIC)
                .ok_or_else(|| {
                    tidb_dbterror::ERR_BAD_FIELD
                        .gen_with_stack_by_args(&[column.to_owned().into(), ident.name.original().to_owned().into()])
                })?
                .read()
                .clone_like_go();
            if default_value.is_some() && is_auto_random_column_id(&table, column.id) {
                return Err(tidb_dbterror::ERR_INVALID_AUTO_RANDOM
                    .gen_with_stack_by_args(&["auto_random is incompatible with default".into()])
                    .into());
            }
            let name = column.name.original().to_owned();
            tidb_ddl_build::table_info_build::alter_column(
                &name,
                &mut column,
                default_value,
                &self.context.metabuild_context(),
            )?;
            (self.table_job(ActionType::ACTION_SET_DEFAULT_VALUE, &schema, &table), column)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::SetDefaultValue(Some(GoShared::new(tidb_model::SetDefaultValueArgs {
                column: GoField::new(Some(GoShared::new(column))),
            }))),
        )
    }

    /// Go `executor.ShardRowID`.
    pub(super) fn shard_row_id(&mut self, ident: &Ident, bits: u64) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, info) = {
            let table = table.read();
            if table.temp_table_type != tidb_model::TempTableType::NONE {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
                    "`shard_row_id_bits` is unsupported on temporary tables.".to_owned(),
                )
                .into());
            }
            if bits == table.shard_row_id_bits {
                return Ok(());
            }
            if bits > 0 && (table.pk_is_handle || table.is_common_handle) {
                return Err(tidb_dbterror::ERR_UNSUPPORTED_SHARD_ROW_ID_BITS.gen_with_stack_by_args(&[]).into());
            }
            (self.table_job(ActionType::ACTION_SHARD_ROW_ID, &schema, &table), table.clone())
        };
        let schema_id = job.schema_id;
        verify_no_overflow_shard_bits(self.snapshot()?, schema_id, &info, bits)?;
        self.do_ddl_job2(
            job,
            JobArgsValue::ShardRowId(Some(GoShared::new(tidb_model::ShardRowIDArgs {
                shard_row_id_bits: GoField::new(bits),
            }))),
        )
    }

    /// Go `executor.AlterTableAutoIDCache`.
    pub(super) fn alter_table_auto_id_cache(&mut self, ident: &Ident, new_cache: i64) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let job = {
            let table = table.read();
            if (new_cache == 1) != (table.auto_id_cache == 1) {
                return Err(DdlPlanError::Unsupported(
                    "Can't Alter AUTO_ID_CACHE between 1 and non-1, the underlying implementation is different"
                        .to_owned(),
                )
                .into());
            }
            self.table_job(ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::ModifyTableAutoIdCache(Some(GoShared::new(
                tidb_model::ModifyTableAutoIDCacheArgs {
                    new_cache: GoField::new(new_cache),
                },
            ))),
        )
    }

    /// Go `executor.RebaseAutoID` for the counter `tp`.
    pub(super) fn rebase_auto_id(
        &mut self,
        ident: &Ident,
        new_base: i64,
        tp: AutoIdKind,
        force: bool,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let schema_id = schema.read().id;
        let (job, new_base) = {
            let table = table.read();
            let action = match tp {
                AutoIdKind::Random => {
                    if table.auto_random_bits == 0 || table.get_pk_col_info().is_none() {
                        return Err(tidb_dbterror::ERR_INVALID_AUTO_RANDOM
                            .gen_with_stack_by_args(&["alter auto_random_base of a non auto_random table".into()])
                            .into());
                    }
                    let maximum = tidb_autoid::shard_id_format::ShardIdFormat::new(
                        table.is_auto_random_bit_col_unsigned(),
                        table.auto_random_bits,
                        table.auto_random_range_bits,
                    )
                    .incremental_mask();
                    if maximum & new_base != new_base {
                        return Err(tidb_dbterror::ERR_INVALID_AUTO_RANDOM
                            .gen_with_stack_by_args(&[format!(
                                "alter auto_random_base to {new_base} overflows the incremental bits, max allowed base is {maximum}"
                            )
                            .into()])
                            .into());
                    }
                    ActionType::ACTION_REBASE_AUTO_RANDOM_BASE
                }
                AutoIdKind::Increment => ActionType::ACTION_REBASE_AUTO_ID,
            };
            let adjusted = if force {
                new_base
            } else {
                adjust_new_base_to_next_global_id(self.snapshot()?, tp, schema_id, &table, new_base)?
            };
            if adjusted != new_base {
                self.context
                    .append_warning_parts(tidb_mysql::errors::errcode::ErrUnknown, &cant_reset_auto_increment(new_base, adjusted));
            }
            (self.table_job(action, &schema, &table), adjusted)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::RebaseAutoId(Some(GoShared::new(tidb_model::RebaseAutoIDArgs {
                new_base: GoField::new(new_base),
                force: GoField::new(force),
            }))),
        )
    }

    /// Go `executor.AlterTableTTLInfoOrEnable`.
    pub(super) fn alter_table_ttl_info_or_enable(
        &mut self,
        ident: &Ident,
        ttl_info: Option<tidb_model::TTLInfo>,
        ttl_enable: Option<bool>,
        ttl_cron_job_schedule: Option<String>,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let catalog = self.info_schema()?;
        let ttl_info = ttl_info.map(GoShared::new);
        let job = {
            let table = table.read();
            if let Some(ttl_info) = &ttl_info {
                let mut changed = table.clone_like_go();
                changed.ttl_info = Some(GoShared::clone(ttl_info));
                let referred = !catalog
                    .get_table_referred_foreign_keys(ident.schema.original(), ident.name.original())
                    .is_empty();
                tidb_ddl_build::table_info_build::check_ttl_info_valid(&changed, referred)?;
            } else {
                if table.ttl_info.is_none() {
                    let option = if ttl_enable.is_some() { "TTL_ENABLE" } else { "TTL_JOB_INTERVAL" };
                    return Err(tidb_dbterror::ERR_SET_TTL_OPTION_FOR_NON_TTL_TABLE
                        .gen_with_stack_by_args(&[option.into()])
                        .into());
                }
                if let Some(interval) = &ttl_cron_job_schedule {
                    tidb_ddl_build::check_ttl_job_interval(interval)?;
                }
            }
            self.table_job(ActionType::ACTION_ALTER_TTLINFO, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTtlInfo(Some(GoShared::new(tidb_model::AlterTTLInfoArgs {
                ttl_info,
                ttl_enable,
                ttl_cron_job_schedule,
            }))),
        )
    }

    /// Go `executor.AlterTableRemoveTTL`.
    pub(super) fn alter_table_remove_ttl(&mut self, ident: &Ident) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        if table.read().ttl_info.is_none() {
            return Ok(());
        }
        let job = self.table_job(ActionType::ACTION_ALTER_TTLREMOVE, &schema, &table.read());
        self.do_ddl_job2(job, empty_args())
    }

    /// Go `executor.AlterTablePlacement`.
    pub(super) fn alter_table_placement(&mut self, ident: &Ident, policy: &str) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        if table.read().temp_table_type != tidb_model::TempTableType::NONE {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
                "`placement` is unsupported on temporary tables.".to_owned(),
            )
            .into());
        }
        let policy = check_and_normalize_placement_policy(self.snapshot()?, policy_ref_named(policy))?;
        let mut job = self.table_job(ActionType::ACTION_ALTER_TABLE_PLACEMENT, &schema, &table.read());
        involve_placement_policy(&mut job, policy.as_ref());
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTablePlacement(Some(GoShared::new(tidb_model::AlterTablePlacementArgs {
                placement_policy_ref: policy,
            }))),
        )
    }

    /// Go `executor.AlterTablePartitionOptions`: PLACEMENT POLICY is the one
    /// partition option; the last one written wins.
    pub(super) fn alter_table_partition_options(
        &mut self,
        ident: &Ident,
        partition: &str,
        options: &[tidb_ast::TableOption],
    ) -> ExecutorResult {
        let mut policy = None;
        for option in options {
            match option {
                tidb_ast::TableOption::PlacementPolicy(name) => policy = Some(name),
                _ => return Err(DdlAdmissionError::plain("unknown partition option").into()),
            }
        }
        match policy {
            Some(policy) => self.alter_table_partition_placement(ident, partition, policy),
            None => Ok(()),
        }
    }

    /// Go `executor.AlterTablePartitionPlacement`.
    fn alter_table_partition_placement(
        &mut self,
        ident: &Ident,
        partition: &str,
        policy: &str,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let partition_id = find_partition_id(&table.read(), partition)?;
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        let policy = check_and_normalize_placement_policy(self.snapshot()?, policy_ref_named(policy))?;
        let mut job = self.table_job(ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT, &schema, &table.read());
        involve_placement_policy(&mut job, policy.as_ref());
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTablePartition(Some(GoShared::new(tidb_model::AlterTablePartitionArgs {
                partition_id: GoField::new(partition_id),
                policy_ref_info: GoField::new(policy),
                ..tidb_model::AlterTablePartitionArgs::default()
            }))),
        )
    }

    /// Go `executor.AlterTableAttributes`.
    pub(super) fn alter_table_attributes(
        &mut self,
        ident: &Ident,
        attributes: &tidb_ast::AttributesSpec,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, rule) = {
            let table = table.read();
            let rule = label_rules::table_attributes_rule(
                &self.store.store_keyspace(),
                attributes,
                schema.read().name.lowercase(),
                &LabelRuleTable::from_table_info(&table),
            )
            .map_err(invalid_attributes_spec)?;
            (self.table_job(ActionType::ACTION_ALTER_TABLE_ATTRIBUTES, &schema, &table), rule)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTableAttributes(Some(GoShared::new(tidb_model::AlterTableAttributesArgs {
                label_rule: Some(GoShared::new(label_rule_json(&rule)?)),
            }))),
        )
    }

    /// Go `executor.AlterTablePartitionAttributes`.
    pub(super) fn alter_table_partition_attributes(
        &mut self,
        ident: &Ident,
        partition: &str,
        attributes: &Option<String>,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, partition_id, rule) = {
            let table = table.read();
            let partition_id = find_partition_id(&table, partition)?;
            let rule = label_rules::partition_attributes_rule(
                &self.store.store_keyspace(),
                attributes,
                schema.read().name.lowercase(),
                table.name.lowercase(),
                &partition.go_to_lower(),
                partition_id,
            )
            .map_err(invalid_attributes_spec)?;
            (
                self.table_job(ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES, &schema, &table),
                partition_id,
                rule,
            )
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTablePartition(Some(GoShared::new(tidb_model::AlterTablePartitionArgs {
                partition_id: GoField::new(partition_id),
                label_rule: GoField::new(Some(GoShared::new(label_rule_json(&rule)?))),
                ..tidb_model::AlterTablePartitionArgs::default()
            }))),
        )
    }

    /// Go `executor.AlterTableAffinity`.
    pub(super) fn alter_table_affinity(&mut self, ident: &Ident, affinity_level: &str) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let affinity = tidb_ddl_build::table_affinity(affinity_level).map_err(driver_refusal)?;
        let job = {
            let table = table.read();
            tidb_ddl_build::validate_table_affinity(
                table.temp_table_type != tidb_model::TempTableType::NONE,
                table.get_partition_info().is_some(),
                affinity.as_ref(),
            )
            .map_err(driver_refusal)?;
            self.table_job(ActionType::ACTION_ALTER_TABLE_AFFINITY, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTableAffinity(Some(GoShared::new(tidb_model::AlterTableAffinityArgs {
                affinity: affinity.map(GoShared::new),
                old_affinity: None,
            }))),
        )
    }

    /// Go `executor.AlterTableAffinityPolicy`: sets the balance policy of the
    /// affinity groups of a table, or of the group of a partition, which PD
    /// stores.
    pub(super) fn alter_table_affinity_policy(
        &mut self,
        ident: &Ident,
        partition: Option<&str>,
        raw_policy: &str,
    ) -> ExecutorResult {
        if self.multi_schema_info.is_some() {
            return Err(go_unsupported_multi_schema_change("AFFINITY_POLICY").into());
        }
        let (policy, ok) = tidb_ast::normalize_table_affinity_policy(raw_policy);
        if !ok {
            return Err(tidb_dbterror::ERR_INVALID_AFFINITY_POLICY
                .gen_with_stack_by_args(&[format!("'{raw_policy}'").into()])
                .into());
        }
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let partition_names: Vec<CiString> = partition.map(CiString::new).into_iter().collect();
        let job = {
            let table = table.read();
            // The job resolves the groups again when it runs.
            crate::ddl_affinity::affinity_policy_group_ids(&self.store.store_keyspace(), &table, &partition_names)?;
            if table.affinity.as_ref().is_some_and(|affinity| affinity.read().level == "table") {
                self.context.append_sql_warn(tidb_context::SqlWarn::with_code(
                    WarningLevel::Note,
                    tidb_errno::errcode::ErrUnknown,
                    TABLE_AFFINITY_POLICY_NOT_BALANCED,
                ));
            }
            self.table_job(ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTableAffinityPolicy(Some(GoShared::new(
                tidb_model::AlterTableAffinityPolicyArgs {
                    policy,
                    partition_names,
                },
            ))),
        )
    }

    /// Go `executor.AlterTableSetRegionSplitPolicy`.
    pub(super) fn alter_table_set_region_split_policy(
        &mut self,
        ident: &Ident,
        target: &tidb_ast::SplitTarget,
        option: &tidb_ast::SplitOption,
    ) -> ExecutorResult {
        use tidb_ddl_build::split_region::SplitPolicyTarget;
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let target = match target {
            tidb_ast::SplitTarget::Table => SplitPolicyTarget::Table,
            tidb_ast::SplitTarget::PrimaryKey => SplitPolicyTarget::PrimaryKey,
            tidb_ast::SplitTarget::Index(name) => SplitPolicyTarget::Index(name),
        };
        let (job, index_name, policy) = {
            let table = table.read();
            let (index_name, policy) = tidb_ddl_build::split_region::normalize_split_policy(
                target,
                option,
                &table,
                &self.context.session_zone(),
            )
            .map_err(driver_refusal)?;
            let mut job = self.table_job(ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY, &schema, &table);
            add_scatter_region(&mut job, self.context);
            (job, index_name, policy)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::AlterTableSetRegionSplitPolicy(Some(GoShared::new(
                tidb_model::AlterTableSetRegionSplitPolicyArgs {
                    index_name,
                    policy: Some(GoShared::new(policy)),
                },
            ))),
        )
    }

    /// Go `executor.AlterTableSetTiFlashReplica`. `reset_available` is Go's
    /// rule repair (`refreshTiFlashPlacementRules`), which submits its reset
    /// job directly (`doDDLJob2`), past the statement's checks.
    pub(crate) fn alter_table_set_ti_flash_replica(
        &mut self,
        ident: &Ident,
        count: u64,
        labels: &[String],
        hypo: bool,
        reset_available: bool,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let job = {
            let table = table.read();
            if !reset_available {
                tidb_ddl_build::ddl_executor::is_table_tiflash_supported(ident.schema.original(), &table)?;
                let current = table.tiflash_replica.as_ref().map(|replica| replica.read().clone());
                if !tidb_ddl_build::ddl_executor::should_modify_tiflash_replica(current.as_ref(), count, labels) {
                    return Ok(());
                }
                // Go `setHypoTiFlashReplica`: session state, no job.
                if hypo {
                    self.context.set_hypo_tiflash_replica(
                        ident.schema.lowercase(),
                        table.name.lowercase(),
                        count > 0,
                    );
                    return Ok(());
                }
                check_tiflash_replica_count(count, &|| self.store.tiflash_store_count())?;
                if count > 0 {
                    check_columnar_storage_enabled(&|name| self.context.get_global_var(name))?;
                }
            }
            self.table_job(ActionType::ACTION_SET_TI_FLASH_REPLICA, &schema, &table)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::SetTiFlashReplica(Some(GoShared::new(tidb_model::SetTiFlashReplicaArgs {
                tiflash_replica: tidb_model::TiFlashReplicaSpec {
                    count,
                    labels: Some(labels.to_vec()),
                    hypo: false,
                },
                reset_available,
                ..tidb_model::SetTiFlashReplicaArgs::default()
            }))),
        )
    }

    /// Go `executor.AlterTableCache`. Its size check and the lock row in
    /// `mysql.table_cache_meta` run as the job is submitted
    /// (`prepare_executor_job`).
    pub(super) fn alter_table_cache(&mut self, ident: &Ident) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let job = {
            let table = table.read();
            if table.table_cache_status_type == tidb_model::TableCacheStatusType::ENABLE {
                return Ok(());
            }
            if tidb_metadef::is_mem_or_sys_db(ident.schema.lowercase()) {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_UNSUPPORTED_ALTER_CACHE_FOR_SYS_TABLE,
                    "ALTER table cache for tables in system database is currently unsupported",
                )
                .into());
            }
            if table.temp_table_type != tidb_model::TempTableType::NONE {
                return Err(alter_temporary_table_cache().into());
            }
            if table.partition.is_some() {
                return Err(partition_mode_on_cache_table().into());
            }
            self.table_job(ActionType::ACTION_ALTER_CACHE_TABLE, &schema, &table)
        };
        self.do_ddl_job2(job, empty_args())
    }

    /// Go `executor.AlterTableNoCache`.
    pub(super) fn alter_table_no_cache(&mut self, ident: &Ident) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        if table.read().table_cache_status_type == tidb_model::TableCacheStatusType::DISABLE {
            return Ok(());
        }
        let job = self.table_job(ActionType::ACTION_ALTER_NO_CACHE_TABLE, &schema, &table.read());
        self.do_ddl_job2(job, empty_args())
    }

    /// Go `executor.OrderByColumns`.
    pub(super) fn order_by_columns(&mut self, ident: &Ident) -> ExecutorResult {
        let (_, table) = self.get_schema_and_table_by_ident(ident)?;
        if table.read().get_pk_col_info().is_some() {
            self.context.append_warning_parts(
                tidb_mysql::errors::errcode::ErrUnknown,
                &format!(
                    "ORDER BY ignored as there is a user-defined clustered index in the table '{}'",
                    ident.name.original()
                ),
            );
        }
        Ok(())
    }

    /// Go `executor.UpdateTableReplicaInfo`.
    pub(crate) fn update_table_replica_info(&mut self, physical_id: i64, available: bool) -> ExecutorResult {
        let catalog = self.info_schema()?;
        // Go `is.TableByID`, else `FindTableByPartitionID`.
        let found = catalog.physical_table_info_by_id(physical_id).and_then(|table| {
            let schema = catalog.schema_name_by_table_id(table.read().id)?;
            Some((catalog.schema_by_name(&schema)?, table))
        });
        let (schema, table) = found.ok_or_else(|| {
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack(format!("Table which ID = {physical_id} does not exist."))
        })?;
        let job = {
            let table = table.read();
            let unchanged = table.tiflash_replica.as_ref().is_none_or(|replica| {
                let replica = replica.read();
                let current = if table.id == physical_id {
                    replica.available
                } else {
                    replica.is_partition_available(physical_id)
                };
                current == available
            });
            if unchanged {
                return Ok(());
            }
            self.table_job(ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS, &schema, &table)
        };
        let args = tidb_model::UpdateTiFlashReplicaStatusArgs { available, physical_id };
        self.do_ddl_job2(job, JobArgsValue::UpdateTiFlashReplicaStatus(Some(GoShared::new(args))))
    }
}

fn empty_args() -> JobArgsValue {
    tidb_model::EmptyArgs::into_job_args_value(Some(GoShared::new(tidb_model::EmptyArgs::default())))
}

/// Go `checkAlterTableCharset`; `true` when there is nothing to change.
///
/// # Errors
///
/// The refusal of a charset or collation the table or, with
/// `needs_overwrite_cols`, one of its columns cannot take.
pub(super) fn check_alter_table_charset(
    info: &TableInfo,
    database: &DBInfo,
    to_charset: &str,
    to_collate: &str,
    needs_overwrite_cols: bool,
) -> Result<bool, DdlPlanError> {
    // Loading an old schema may have changed its charset, so its table is
    // altered even when both are equal.
    if info.charset == to_charset
        && info.collate == to_collate
        && info.version >= tidb_model::table_info::TABLE_INFO_VERSION2
        && info.columns.iter_deref().all(|column| {
            let column = column.read();
            let charset = column.field_type.charset_name();
            charset == "binary" || (charset == to_charset && column.field_type.collation_name() == to_collate)
        })
    {
        return Ok(true);
    }

    let (orig_charset, orig_collate) = resolve_charset_collation(
        &[
            (info.charset.as_str(), info.collate.as_str()),
            (database.charset.as_str(), database.collate.as_str()),
        ],
        "",
    )
    .map_err(DdlPlanError::from_mysql_error)?;
    check_column_charset("", to_charset, to_collate, &orig_charset, &orig_collate, false)?;
    if !needs_overwrite_cols {
        // The columns keep their charset and collation.
        return Ok(false);
    }

    check_index_length_with_new_charset(info, to_charset, to_collate)?;
    for column in info.columns.iter_deref() {
        let column = column.read();
        if column.field_type.code() == tidb_datatype::FieldTypeCode::Varchar {
            tidb_ddl_build::column_field_type::is_varchar_too_big_field_length(
                column.field_type.flen(),
                column.name.original(),
                to_charset,
            )
            .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::from_terror(&error)))?;
        }
        let charset = column.field_type.charset_name();
        if charset == "binary" || charset.is_empty() {
            continue;
        }
        let name = column.name.lowercase();
        check_column_charset(
            name,
            to_charset,
            to_collate,
            charset,
            column.field_type.collation_name(),
            is_column_with_index(name, info),
        )?;
    }
    Ok(false)
}

/// Go `checkModifyCharsetAndCollation` as `checkAlterTableCharset` calls it,
/// which rewords the refusal of an indexed column's collation.
fn check_column_charset(
    column: &str,
    to_charset: &str,
    to_collate: &str,
    orig_charset: &str,
    orig_collate: &str,
    need_rewrite_collation_data: bool,
) -> Result<(), DdlPlanError> {
    tidb_ddl_build::modify_column_type::check_modify_charset_and_collation(
        to_charset,
        to_collate,
        orig_charset,
        orig_collate,
        need_rewrite_collation_data,
    )
    .map_err(|refusal| {
        DdlPlanError::from_mysql_error(refusal.into_error(|| {
            format!(
                "Unsupported converting collation of column '{column}' from '{orig_collate}' to '{to_collate}' when index is defined on it."
            )
        }))
    })
}

/// Go `checkIndexLengthWithNewCharset`: every index's key length, summed over
/// its parts with each column converted to the new charset, must still fit
/// `MaxIndexLength` -- `CONVERT TO CHARACTER SET utf8mb4` quadruples a
/// `varchar(1000) utf8` key part from 3000 to 4000 bytes.
fn check_index_length_with_new_charset(
    info: &TableInfo,
    to_charset: &str,
    to_collate: &str,
) -> Result<(), DdlPlanError> {
    let columns: Vec<tidb_model::ColumnInfo> = info
        .columns
        .iter_deref()
        .map(|column| {
            let mut column = column.read().clone_like_go();
            super::table::set_column_charset(&mut column, to_charset, to_collate);
            column
        })
        .collect();
    for index in info.indices.iter_deref() {
        let index = index.read();
        let parts = index.columns.iter_deref().map(|part| part.read().clone()).collect::<Vec<_>>();
        tidb_ddl_build::index::check_index_prefix_length(&columns, &parts, index.get_columnar_index_type())
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `isColumnWithIndex`: whether any index names this column, which is what
/// makes a collation change require rewriting the stored entries.
fn is_column_with_index(name: &str, table: &TableInfo) -> bool {
    let wanted = name.go_to_lower();
    table.indices.iter_deref().any(|index| {
        index
            .read()
            .columns
            .iter_deref()
            .any(|column| column.read().name.lowercase() == wanted)
    })
}

/// Go `IsAutoRandomColumnID`.
fn is_auto_random_column_id(info: &TableInfo, column_id: i64) -> bool {
    if info.auto_random_bits == 0 {
        return false;
    }
    if info.pk_is_handle {
        return info.get_pk_col_info().is_some_and(|column| column.read().id == column_id);
    }
    info.is_common_handle
        && info.indices.iter_deref().find(|index| index.read().primary).is_some_and(|primary| {
            let primary = primary.read();
            let offset = primary.columns.get(0).map(|part| part.read().offset);
            offset
                .and_then(|offset| info.columns.get(offset as usize))
                .is_some_and(|column| column.read().id == column_id)
        })
}

/// Go `errTableAffinityPolicyNotBalanced`: tells that PD does not balance the
/// group of a table with `AFFINITY='table'`, so its policy only decides whether
/// first-win may change its leader target while the group is degraded.
const TABLE_AFFINITY_POLICY_NOT_BALANCED: &str =
    "PD does not balance the affinity group of a table with AFFINITY='table'; \
     AFFINITY_POLICY only decides whether PD may change the leader of the group target while the group is degraded";

pub(super) fn driver_refusal(error: impl Into<tidb_terror::MysqlError>) -> DdlPlanError {
    DdlPlanError::from_mysql_error(error.into())
}

fn invalid_attributes_spec(error: tidb_ddl_label::LabelError) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_INVALID_ATTRIBUTES_SPEC,
        label_rules::err_invalid_attributes_spec(&error),
    )
}

/// Go's `*pdhttp.LabelRule` as a job persists it.
fn label_rule_json(
    rule: &tidb_ddl_label::Rule,
) -> Result<serde_json::Value, DdlPlanError> {
    serde_json::to_value(rule).map_err(|error| DdlPlanError::Encode(error.to_string()))
}

/// Go `ErrOptOnTemporaryTable` for ALTER TABLE CACHE.
pub(super) fn alter_temporary_table_cache() -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
        "`alter temporary table cache` is unsupported on temporary tables.",
    )
}

/// Go `ErrOptOnCacheTable` for a partitioned table.
pub(super) fn partition_mode_on_cache_table() -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
        "'partition mode' is unsupported on cache tables.",
    )
}

/// Go `tables.FindPartitionByName` for a partition-management statement.
fn find_partition_id(table: &TableInfo, partition: &str) -> Result<i64, DdlPlanError> {
    if table.get_partition_info().is_none() {
        return Err(driver_refusal(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        )));
    }
    tidb_table::partition_routing::find_partition_by_name(table, partition)
        .map_err(|error| driver_refusal(tidb_terror::MysqlError::from_terror(&error)))
}

/// Go's "Can't reset AUTO_INCREMENT" message.
pub(super) fn cant_reset_auto_increment(requested: i64, adjusted: i64) -> String {
    format!(
        "Can't reset AUTO_INCREMENT to {requested} without FORCE option, using {adjusted} instead"
    )
}

/// Go's `autoid.AllocatorType` for the counters a rebase moves.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum AutoIdKind {
    /// `AutoIncrementType`.
    Increment,
    /// `AutoRandomType`.
    Random,
}

impl AutoIdKind {
    fn counter_key(self, db_id: i64, info: &TableInfo) -> Vec<u8> {
        match self {
            Self::Increment => tidb_autoid::cluster_auto_id::auto_id_key_for(db_id, info),
            Self::Random => key::auto_random_table_id_kv_key(db_id, info.id),
        }
    }

    fn unsigned(self, info: &TableInfo) -> bool {
        match self {
            Self::Increment => info.is_auto_inc_col_unsigned(),
            Self::Random => info.is_auto_random_bit_col_unsigned(),
        }
    }

    /// Whether Go `NewAllocatorsFromTblInfo` gives the table an allocator
    /// that `Allocators.Get` answers for this kind.
    fn has_allocator(self, info: &TableInfo) -> bool {
        match self {
            Self::Increment => {
                (!info.sep_auto_inc() && !info.pk_is_handle && !info.is_common_handle)
                    || info.get_auto_increment_col_info().is_some()
            }
            Self::Random => info.contains_auto_random_bits(),
        }
    }
}

/// The table's auto-increment allocator when the auto-ID service owns it
/// (`AUTO_ID_CACHE 1`); otherwise the counter lives in the meta keys.
fn auto_increment_service<S: MetaSnapshot>(
    snapshot: &S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
) -> Option<tidb_autoid::cluster_auto_id::SinglePointAlloc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>> {
    if kind != AutoIdKind::Increment {
        return None;
    }
    let client = snapshot.auto_id_client().filter(|_| info.sep_auto_inc())?;
    Some(tidb_autoid::cluster_auto_id::SinglePointAlloc::new(
        client.clone(),
        if info.auto_id_schema_id == 0 {
            db_id
        } else {
            info.auto_id_schema_id
        },
        info.id,
        info.is_auto_inc_col_unsigned(),
        client.keyspace_id(),
    ))
}

/// The id the counter last handed out (an absent key reads as 0, Go's
/// `GetInt64`).
fn auto_increment_counter<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
) -> Result<i64, DdlPlanError> {
    if let Some(service) = auto_increment_service(snapshot, kind, db_id, info) {
        let call = tidb_autoid::AutoIdCall::background();
        return service
            .alloc(&call, 0, 1, 1)
            .map(|(_, end)| end)
            .map_err(|error| DdlPlanError::Encode(error.to_string()));
    }
    let key = kind.counter_key(db_id, info);
    match snapshot.get(&key)? {
        Some(value) => {
            value::parse_int_value(&value).map_err(|error| DdlPlanError::Encode(error.to_string()))
        }
        None => Ok(0),
    }
}

/// Go `adjustNewBaseToNextGlobalID`: never below the next id the counter
/// would hand out (`NextGlobalAutoID`), compared unsigned.
pub(super) fn adjust_new_base_to_next_global_id<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
    new_base: i64,
) -> Result<i64, DdlPlanError> {
    if !kind.has_allocator(info) {
        return Ok(new_base);
    }
    let next_global = (auto_increment_counter(snapshot, kind, db_id, info)? as u64).wrapping_add(1);
    Ok(u64::max(new_base as u64, next_global) as i64)
}

/// Go `onRebaseAutoID`'s `alloc.Rebase(newBase-1)` (only ever grows) or
/// `alloc.ForceRebase(newBase-1)` (sets exactly).
pub(super) fn rebase_auto_increment_counter<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
    new_base: i64,
    force: bool,
    mutations: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    if !kind.has_allocator(info) {
        return Ok(());
    }
    if force && new_base == 0 {
        return Err(DdlPlanError::from(
            tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                .gen_with_stack("Cannot force rebase the next global ID to '0'"),
        ));
    }
    let new_end = new_base.wrapping_sub(1);
    if let Some(service) = auto_increment_service(snapshot, kind, db_id, info) {
        let call = if force {
            tidb_autoid::AutoIdCall::with_timeout(std::time::Duration::from_secs(30))
        } else {
            tidb_autoid::AutoIdCall::background()
        };
        return service
            .rebase(&call, new_end, force)
            .map_err(|error| DdlPlanError::Encode(error.to_string()));
    }
    let current = auto_increment_counter(snapshot, kind, db_id, info)?;
    let grows = if kind.unsigned(info) {
        (new_end as u64) > (current as u64)
    } else {
        new_end > current
    };
    if force || grows {
        mutations.push(BufferMutation::set(
            kind.counter_key(db_id, info),
            value::encode_int_value(new_end),
        )?);
    }
    Ok(())
}

/// Go `cleanupAlterTableAffinityGroupsAfterCommit`: once an ALTER TABLE ...
/// AFFINITY job has committed as done, the old level's groups go. Best
/// effort: a failure leaves the old groups in PD.
pub(super) fn cleanup_alter_table_affinity_groups_after_commit(
    codec: &dyn tidb_ddl_label::LabelCodec,
    job: &mut tidb_model::Job,
) {
    let new_info = job
        .binlog_info
        .as_ref()
        .and_then(|binlog| binlog.read().table_info.clone())
        .map(|info| info.read().clone_like_go());
    let args = tidb_model::get_alter_table_affinity_args(job);
    let (Some(new_info), Ok(Some(args))) = (new_info, &args) else {
        let error = args.err().map(|error| error.to_string()).unwrap_or_default();
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to get alter table affinity args for post-commit affinity cleanup",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
                tidb_log::Field::new("error", tidb_log::Value::Str(error)),
            ],
        );
        return;
    };
    let Some(old_affinity) = args.read().old_affinity.clone() else {
        return;
    };
    // Groups of an unchanged level are the table's current groups.
    if new_info
        .affinity
        .as_ref()
        .is_some_and(|new| new.read().level == old_affinity.read().level)
    {
        return;
    }
    // ALTER TABLE ... AFFINITY keeps the table id and partitions.
    let old_info = TableInfo {
        id: new_info.id,
        name: new_info.name.clone(),
        affinity: Some(old_affinity),
        partition: new_info.partition.clone(),
        ..TableInfo::default()
    };
    if let Err(error) = crate::ddl_affinity::delete_table_affinity_groups_with_timeout(codec, &old_info, None) {
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to delete old affinity groups from PD",
            &[
                tidb_log::Field::new("error", tidb_log::Value::Str(error)),
                tidb_log::Field::new("tableID", tidb_log::Value::I64(old_info.id)),
            ],
        );
    }
}

/// Go `checkTiFlashReplicaCount`: with TiFlash enabled, a replica count above
/// PD's TiFlash store count (`GetTiFlashStoreCount`) is refused.
///
/// # Errors
///
/// That refusal (Go `errors.Errorf`, 1105), or the store lookup's failure.
pub fn check_tiflash_replica_count(
    replica_count: u64,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<(), DdlPlanError> {
    if !tidb_config::config_tree::config::get_global_config()
        .cse
        .is_tiflash_enabled()
    {
        return Ok(());
    }
    let store_count = tiflash_stores().map_err(DdlPlanError::plain_refusal)?;
    if replica_count > store_count {
        return Err(DdlPlanError::plain_refusal(format!(
            "the tiflash replica count: {replica_count} should be less than the total tiflash server count: {store_count}"
        )));
    }
    Ok(())
}

/// Go `checkColumnarStorageEnabled`: whether the cluster allows creating
/// TiFlash replicas. `get_global_var` is Go's `ctx.GetDomain().GetGlobalVar`.
/// Only an explicit ON is accepted; a value that cannot be read is refused.
///
/// # Errors
///
/// Go's two refusals.
pub fn check_columnar_storage_enabled(
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    const NAME: &str = tidb_vardef::tidb_vars::TIDB_COLUMNAR_STORAGE_ENABLED;
    if !tidb_config::config_tree::config::get_global_config()
        .cse
        .is_columnar_store_enabled()
    {
        return Ok(());
    }
    let keyspace = tidb_keyspace::get_keyspace_name_by_settings();
    let mut value = get_global_var(NAME);
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledCheckFail", |_| value = None);
    let Some(mut value) = value else {
        tidb_ddl_logutil::ddl_logger()
            .warn("failed to read tidb_columnar_storage_enabled for columnar storage check", &[]);
        return Err(tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_CHECK_FAILED
            .gen_with_stack_by_args(&[keyspace.into()])
            .into());
    };
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledValue", |mocked| {
        if let Some(mocked) = mocked.as_string() {
            value = mocked;
        }
    });
    if !tidb_vardef::option_values::tidb_opt_on(&value) {
        tidb_ddl_logutil::ddl_logger().warn(
            "columnar storage gate rejected tidb_columnar_storage_enabled value",
            &[
                tidb_log::Field::new("value", tidb_log::Value::Str(value.clone())),
                tidb_log::Field::new("keyspace", tidb_log::Value::Str(keyspace.clone())),
            ],
        );
        return Err(tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_NOT_ENABLED
            .gen_with_stack_by_args(&[keyspace.into(), value.into()])
            .into());
    }
    Ok(())
}

/// [`check_columnar_storage_enabled`] for a columnar index (Go
/// `wrapColumnarStorageGateForColumnarIndex`).
pub(super) fn check_columnar_storage_enabled_for_index(
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    check_columnar_storage_enabled(get_global_var).map_err(|error| {
        if error.equal(&tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_NOT_ENABLED) {
            tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                .gen_with_stack_by_args(&["Columnar Storage is not enabled".into()])
                .into()
        } else {
            error
        }
    })
}

/// Go `checkColumnarStorageEnabledForNewTable`: a table created with a
/// TiFlash replica, its own or its columnar index's.
pub(super) fn check_columnar_storage_enabled_for_new_table(
    info: &TableInfo,
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    if !info.tiflash_replica.as_ref().is_some_and(|replica| replica.read().count > 0) {
        return Ok(());
    }
    if info.indices.iter_deref().any(|index| index.read().is_columnar_index()) {
        check_columnar_storage_enabled_for_index(get_global_var)
    } else {
        check_columnar_storage_enabled(get_global_var)
    }
}
