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

//! Access-path identities from `pkg/planner/util/path.go`.
//!
//! Go decides point-get eligibility and derives `AccessPath.CountAfterAccess`
//! before physical index conversion. Both are explicit at this boundary, so a
//! generic Rust candidate cannot silently become an index scan.

use tidb_model::TableInfoHolder;
use tidb_planner_util::path::{IndexLookUpPushDownByType, AccessPath};
use tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath;
use tidb_sessionctx::{IndexLookUpPushDownPolicy, IndexLookupPushDownSession};

pub(crate) mod index_merge;
pub(crate) mod indexmerge_unfinished_path;
pub(crate) mod mv_index;
pub(crate) mod ordinary;

/// `isolation-read.engines` when the session names none.
const DEFAULT_ENGINES: &str = "tikv,tiflash,tidb";

/// The plan error of building an access path's ranges.
fn range_error(error: tidb_ranger::points::PointBuilderError) -> tidb_planner_core_base::PlanError {
    use tidb_ranger::points::PointBuilderError;
    let internal = |detail: String| {
        tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[detail.into()]).into()
    };
    match error {
        PointBuilderError::Eval(error) => error.into(),
        PointBuilderError::Value(error) => internal(error.to_string()),
        PointBuilderError::Unsupported(message) => {
            tidb_plannererrors::ERR_UNSUPPORTED_TYPE.gen_with_stack(message).into()
        }
        // Go returns `ConvertTo`'s typed error as it is.
        PointBuilderError::Terror(error) => error.into(),
        // Go's `errInvalidTimestampRange` never leaves the ranger: it becomes
        // a range fallback there.
        error @ PointBuilderError::InvalidTimestampRange => internal(error.to_string()),
    }
}

/// Which of TiKV, TiFlash and TiDB `value` names, in that order.
fn engines(value: &str) -> [bool; 3] {
    let mut named = [false; 3];
    for engine in value.split(',') {
        let engine = engine.trim();
        for (named, name) in named.iter_mut().zip(["tikv", "tiflash", "tidb"]) {
            *named |= engine.eq_ignore_ascii_case(name);
        }
    }
    named
}

/// Go `SessionVars.GetIsolationReadEngines()` with the statement state
/// `FilterPathByIsolationRead` reports.
#[derive(Clone, Debug)]
pub struct IsolationReadEngines {
    /// TiKV is among the engines.
    pub tikv: bool,
    /// TiFlash is among the engines.
    pub tiflash: bool,
    /// TiDB is among the engines.
    pub tidb: bool,
    /// The `tidb_isolation_read_engines` value.
    pub value: std::borrow::Cow<'static, str>,
    /// Go `StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`.
    pub tiflash_engine_removed_due_to_strict_sql_mode: bool,
}

impl Default for IsolationReadEngines {
    fn default() -> Self {
        Self::new("", false)
    }
}

impl IsolationReadEngines {
    /// The engines of `value`; an empty one is the config default, which
    /// the variable's validation never lets a session blank.
    #[must_use]
    pub fn new(value: &str, tiflash_engine_removed_due_to_strict_sql_mode: bool) -> Self {
        let value: std::borrow::Cow<'static, str> =
            if value.is_empty() { DEFAULT_ENGINES.into() } else { value.to_owned().into() };
        let [tikv, tiflash, tidb] = engines(&value);
        Self {
            tikv,
            tidb,
            tiflash: tiflash && !tiflash_engine_removed_due_to_strict_sql_mode,
            value,
            tiflash_engine_removed_due_to_strict_sql_mode,
        }
    }

    /// [`Self::tiflash`] of `value` alone.
    #[must_use]
    pub fn reads_tiflash(value: &str, removed_due_to_strict_sql_mode: bool) -> bool {
        let value = if value.is_empty() { DEFAULT_ENGINES } else { value };
        !removed_due_to_strict_sql_mode && engines(value)[1]
    }

    /// Whether the engines admit `path`'s store.
    /// Go `FilterPathByIsolationRead`: `kv.TiDB` (memory/virtual tables) is
    /// never filtered out by `tidb_isolation_read_engines`.
    #[must_use]
    pub fn permits(&self, path: &AccessPath) -> bool {
        if path.store_type == tidb_kv::store_type::StoreType::TiDb {
            true
        } else if path.is_tiflash_path() {
            self.tiflash
        } else {
            self.tikv
        }
    }
}

/// Go `FilterPathByIsolationRead`.
///
/// # Errors
/// `ErrInternal` when the engines admit none of the paths.
pub fn filter_path_by_isolation_read<P: std::borrow::Borrow<AccessPath>>(
    paths: &mut Vec<P>,
    table_name: &str,
    db_name: &str,
    isolation_read: &IsolationReadEngines,
    mpp_warning_sink: Option<&dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink>,
) -> Result<(), tidb_planner_core_base::PlanError> {
    // Go `metadef.IsSystemRelatedDB`.
    if ["mysql", "sys", "workload_schema"].iter().any(|system| tidb_mysql::lowercase_equal(db_name, system)) {
        return Ok(());
    }
    if !paths.iter().any(|path| isolation_read.permits(path.borrow())) {
        let available_engines = paths.iter().rev().fold(Vec::<&'static str>::new(), |mut engines, path| {
            let engine = match path.borrow().store_type {
                tidb_kv::store_type::StoreType::TiFlash => "tiflash",
                tidb_kv::store_type::StoreType::TiDb => "tidb",
                _ => "tikv",
            };
            if !engines.contains(&engine) {
                engines.push(engine);
            }
            engines
        });
        let help = if isolation_read.value.to_ascii_lowercase().contains("tiflash") {
            if isolation_read.tiflash_engine_removed_due_to_strict_sql_mode {
                ". Please check tiflash replica or check if the query is not readonly and sql mode is strict"
            } else {
                ". Please check tiflash replica"
            }
        } else {
            ""
        };
        // Go `ErrNoAvailablePath` answers as ErrInternal (1815):
        // `Internal : No access path for table ... Please check
        // tiflash replica.` -- the errno template adds the prefix.
        return Err(tidb_planner_core_base::PlanError::from(
            tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[(format!(
                "No access path for table '{table_name}' is found with 'tidb_isolation_read_engines' = '{}', valid values can be '{}'{help}.",
                isolation_read.value,
                available_engines.join(", ")
            ))
            .into()]),
        ));
    }
    paths.retain(|path| isolation_read.permits(path.borrow()));
    if let (false, Some(sink)) = (isolation_read.tiflash, mpp_warning_sink) {
        if isolation_read.tiflash_engine_removed_due_to_strict_sql_mode {
            sink.raise_mpp_warning(format_args!("MPP mode may be blocked because the query is not readonly and sql mode is strict."));
        } else {
            sink.raise_mpp_warning(format_args!(
                "MPP mode may be blocked because 'tidb_isolation_read_engines'(value: '{}') not match, need 'tiflash'.",
                isolation_read.value
            ));
        }
    }
    Ok(())
}

/// Go `statistics.PrepareCols4MVIndex` (`PrepareIdxColsAndUnwrapArrayType`
/// with its one-ARRAY-column check), which `GenerateHistCollFromColumnInfo`
/// stores as `HistColl.MVIdx2Columns`.
#[must_use]
pub fn prepare_cols4_mv_index(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
) -> Option<Vec<tidb_expr::column::Column>> {
    mv_index::prepare_idx_cols_and_unwrap_array_type(ds, index, true)
}

/// Statement inputs to logical access-path derivation, independent of physical
/// properties, plan allocation and task costing. Range fallback side effects
/// remain attached to the same statement as the expression evaluator.
pub(crate) struct AccessPathDerivationContext<'a> {
    pub opt_prefix_index_single_scan: bool,
    pub expr_pushdown_blacklist: &'a tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    pub selectivity_factor: f64,
    pub estimator_options: tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    pub range_max_size: i64,
    pub range_fallback_handler: Option<&'a tidb_context::RangeFallbackHandler>,
    pub expression_evaluator: &'a tidb_ranger::points::ExpressionEvaluator<'a>,
    /// Go `sctx.SetSkipPlanCache` from the ranger; `None` unless the
    /// statement uses the plan cache (Go's tracker ignores it otherwise).
    pub plan_cache_marker: Option<&'a dyn tidb_planner_core_base::PlanCacheMarker>,
    /// Go `recordUsedItemStatsStatus`; `None` outside the statement's
    /// statistics derivation.
    pub used_stats_recorder: Option<&'a dyn tidb_planner_core_operator_logicalop::plan_context::UsedStatsRecorder>,
    /// Go `util.GetPushDownCtx(ds.SCtx())`'s warning half.
    pub push_down_warning_sink:
        Option<&'a dyn tidb_planner_core_operator_logicalop::plan_context::PushDownWarningSink>,
}

impl AccessPathDerivationContext<'_> {
    /// Go `expression.CanExprsPushDown(util.GetPushDownCtx(ds.SCtx()), exprs, kv.TiKV)`.
    pub(crate) fn can_exprs_push_down_tikv(&self, exprs: &[tidb_expr::expression::Expression]) -> bool {
        tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
            exprs,
            tidb_kv::store_type::StoreType::TiKv,
            self.expr_pushdown_blacklist,
            &tidb_planner_core_operator_logicalop::plan_context::push_down_reporter(
                self.push_down_warning_sink,
            ),
        )
    }

    pub(crate) fn detach_index_range(
        &self,
        conditions: &[tidb_expr::expression::Expression],
        columns: &[tidb_expr::column::Column],
        lengths: &[i64],
    ) -> Result<tidb_ranger::detacher::DetachRangeResult, tidb_ranger::points::PointBuilderError>
    {
        let options = tidb_ranger::detacher::RangerOptions {
            opt_prefix_index_single_scan: self.opt_prefix_index_single_scan,
            ..self.estimator_options.ranger_options()
        };
        let detached = tidb_ranger::detacher::detach_cond_and_build_range_for_index(
            conditions,
            columns,
            lengths,
            self.range_max_size,
            self.range_fallback_handler,
            self.expression_evaluator,
            options,
        )?;
        if let (Some(marker), Some(reason)) = (
            self.plan_cache_marker,
            detached.skip_plan_cache_reason.as_deref(),
        ) {
            marker.set_skip_plan_cache(reason);
        }
        Ok(detached)
    }
}

/// Go `generateIndexMergePath` over `source.possible_access_paths`, the
/// regular paths `derivePathStatsAndTryHeuristics` kept: the index-merge
/// paths join that list (a hinted merge prunes the regular paths), and the
/// answer is Go's `maxRowCount` cap on the DataSource's rows (the largest
/// merge `CountAfterAccess`, when the merges saw more conditions than the
/// statistics did) with the warning a hinted table reports.
pub(crate) fn generate_index_merge_path(
    source: &mut tidb_planner_core_operator_logicalop::DataSource,
    context: &AccessPathDerivationContext<'_>,
    index_merge_enabled: bool,
    no_index_merge_hint: bool,
    index_merge_skip_range_scan_check: bool,
) -> Result<(Option<f64>, Option<String>), tidb_planner_core_base::PlanError> {
    let mut paths = source.possible_access_paths.clone().unwrap_or_else(|| {
        (0..source.all_possible_access_paths.len())
            .map(PossibleAccessPath::Shared)
            .collect()
    });
    let regular_path_count = paths.len();
    let mut index_merge_warning = None;
    let mut index_merge_max_count = None;
    // Go `generateIndexMergePath`: `(EnableIndexMerge || len(IndexMergeHints)
    // > 0) && !NoIndexMergeHint`.
    if !((index_merge_enabled || !source.index_merge_hints.is_empty()) && !no_index_merge_hint) {
        index_merge_warning = Some(
            "IndexMerge is inapplicable or disabled. Got no_index_merge hint or tidb_enable_index_merge is off.",
        );
    } else if source.is_local_temporary() {
        index_merge_warning =
            Some("IndexMerge is inapplicable or disabled. Cannot use IndexMerge on temporary table.");
    } else {
        let mut merges = Vec::new();
        // Go `generateOtherIndexMerge`'s `isPossibleIdxMerge`, over
        // `indexMergeConds` (= `AllConds`) and the regular paths.
        if source.all_conds.is_empty() || regular_path_count <= 1 {
            index_merge_warning = Some(
                "IndexMerge is inapplicable or disabled. No available filter or available index.",
            );
        } else {
            merges.extend(indexmerge_unfinished_path::generate_or_index_merge(source, context)?);
            merges.extend(index_merge::generate_and_index_merge_4_normal_index(
                source,
                context,
            )?.map(Into::into));
            // Go `generateOtherIndexMerge`'s `needConsiderIndexMerge`: without
            // index-merge hints, the merges just built are kept only when every
            // condition can be pushed down and, with fix control 52869 OFF, no
            // regular path after the first has access conditions.
            if source.index_merge_hints.is_empty() {
                let mut need_consider_index_merge = true;
                tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_52869, "ON");
                if !index_merge_skip_range_scan_check {
                    need_consider_index_merge = !source
                        .possible_paths_or_all()
                        .into_iter()
                        .skip(1)
                        .any(|path| !path.access_conds.is_empty());
                }
                // Go resets the statement's warnings around this
                // `PushDownExprs`, so it reports nothing.
                if need_consider_index_merge
                    && !tidb_expr::infer_pushdown::can_exprs_push_down(
                        &source.all_conds,
                        tidb_kv::store_type::StoreType::Unspecified,
                        context.expr_pushdown_blacklist,
                    )
                {
                    need_consider_index_merge = false;
                }
                if !need_consider_index_merge {
                    // Go deletes a merge in place and still advances its index,
                    // so the merge after each deleted one is never examined and
                    // survives; `containMVPath` is never reset, so every merge
                    // after the first one over an MV index survives too.
                    let mut contain_mv_path = false;
                    let mut i = 0;
                    while i < merges.len() {
                        contain_mv_path |= merges[i]
                            .partial_alternative_index_paths
                            .iter()
                            .flatten()
                            .flatten()
                            .any(|path| index_merge::is_mv_index_path(path));
                        if !contain_mv_path {
                            merges.remove(i);
                        }
                        i += 1;
                    }
                    if merges.is_empty() {
                        index_merge_warning = Some("IndexMerge is inapplicable or disabled. ");
                    }
                }
            }
        }
        // Go's second and third entry points read `AllConds`: an IndexMerge
        // over one MV index, then an intersection composing MV and ordinary
        // indexes.
        for path in mv_index::generate_and_index_merge_4_mv_index(
            source,
            context,
            &source.all_conds,
        )? {
            merges.push(path);
        }
        let composed = mv_index::generate_and_index_merge_4_composed_index(
            source,
            context,
            &source.all_conds,
            regular_path_count + merges.len(),
        )?.map(tidb_planner_util::path::SharedAccessPath::from);
        if source.all_conds.len() > source.pushed_down_conds.len() {
            index_merge_max_count = merges
                .iter()
                .chain(composed.iter())
                .map(|path| path.count_after_access().unwrap_or(0.0))
                .reduce(f64::max);
        }
        if !source.index_merge_hints.is_empty() {
            // A hinted composed path prunes every other path, merges
            // included; otherwise the merges prune the regular paths.
            if composed.is_some() {
                merges.clear();
            }
            if composed.is_some() || !merges.is_empty() {
                paths.clear();
            }
        }
        merges.extend(composed);
        if merges.is_empty() && index_merge_warning.is_none() {
            index_merge_warning = Some("IndexMerge is inapplicable");
        }
        paths.extend(merges.into_iter().map(PossibleAccessPath::IndexMerge));
        // Go `cleanAccessPathForMVIndexHint`.
        mv_index::clean_access_path_for_mv_index_hint(source, &mut paths);
    }
    let index_merge_warning = index_merge_warning
        .filter(|_| !source.index_merge_hints.is_empty())
        .map(|message| {
            source.index_merge_hints.clear();
            message.to_owned()
        });
    source.possible_access_paths = Some(paths);
    Ok((index_merge_max_count, index_merge_warning))
}

/// Go `cleanAccessPathForFTS`: a full-text search reads only the columnar
/// paths.
pub(crate) fn clean_access_path_for_fts(
    source: &mut tidb_planner_core_operator_logicalop::DataSource,
) -> Result<(), tidb_planner_core_base::PlanError> {
    if source.fts_push_down.is_none() {
        return Ok(());
    }
    let valid_paths = source
        .possible_access_paths
        .iter()
        .flatten()
        .filter(|path| {
            let path = match path {
                PossibleAccessPath::Shared(position) => &source.all_possible_access_paths[*position],
                PossibleAccessPath::IndexMerge(path) => path,
            };
            path.store_type == tidb_kv::store_type::StoreType::TiFlash
        })
        .cloned()
        .collect::<Vec<_>>();
    if valid_paths.is_empty() {
        return Err(tidb_planner_core_base::PlanError::from(tidb_plannererrors::ERR_INTERNAL.fast_gen(
            "Full text search can be only executed in a columnar storage (TiFlash), but it is not available. Possible reasons: TiFlash is not deployed; columnar replica is not set on this table; columnar replica is not available due to SQL hint /*+ read_from_storage */ or tidb_isolation_read_engines variable.",
            &[],
        )));
    }
    source.possible_access_paths = Some(valid_paths);
    Ok(())
}

/// Go `getPossibleAccessPaths` (`planbuilder.go:1320-1441`) without hints —
/// the enumeration Go performs before any hint filtering.
///
/// Reproduced, in Go's order:
/// * the table path first, with `fillContentForTablePath`'s int-vs-common
///   handle split (`planbuilder.go:1520-1532`);
/// * one path per PUBLIC index (`index.State == model.StatePublic`);
/// * an invisible index is skipped unless
///   `OptimizerUseInvisibleIndexes` (`:1378`);
/// * a common-handle table's PRIMARY index is skipped as an index path
///   (`:1382`) — it already rode in on the table path;
/// * an inverted index is skipped (`:1396-1398`), and a columnar index is a
///   TiFlash path carrying it while the TiFlash replica is available
///   (`:1399-1408`).
///
/// Named boundaries, absent rather than approximated:
/// * `kv.TiDB` for cluster tables (`:1324-1326`) — no cluster-table flag;
/// * an EXPLAIN's hypothetical TiFlash replica (`:1331-1346`) adds the
///   TiFlash path, and its hypothetical indexes (`:1419-1441`) are public
///   paths after the real ones, appended as they are; neither joins the
///   table's own metadata;
/// Hint filtering (`:1443` onward) is the separate
/// [`apply_table_index_hints`] stage, matching Go's enumeration-then-filter
/// structure. Comment-style hints must join that same stage through the
/// query-block hint owner; they are not approximated here.
#[must_use]
pub fn get_possible_access_paths(
    table: &tidb_infoschema::table_source::SourceTable,
    optimizer_use_invisible_indexes: bool,
    latest_index_schema: Option<&tidb_infoschema::table_source::LatestIndexSchema>,
    connection_id: Option<u64>,
    repeatable_read: bool,
    is_for_update_read: bool,
    hypo_indexes: &[tidb_model::GoShared<tidb_model::IndexInfo>],
    hypo_tiflash_replica: bool,
) -> Result<Vec<tidb_planner_util::path::SharedAccessPath>, tidb_planner_core_base::PlanError> {
    // Go splits ONLY on `tblInfo.IsCommonHandle` (`planbuilder.go:1521`):
    // a table with no explicit handle column is still an int-handle path,
    // through the implicit `_tidb_rowid`. `handle_is_int()` would misread
    // that case — the first version of this port did, and the test caught it.
    let is_common_handle = table.is_common_handle();
    let indices = table.table_indices();
    let mut paths = Vec::with_capacity(indices.len() + 1);
    let primary_index = indices.iter().find(|index| index.read().primary).cloned();
    // Go: `tp := kv.TiKV; if tbl.Type().IsClusterTable() { tp = kv.TiDB }`.
    let store_type = if table.is_cluster_table {
        tidb_kv::store_type::StoreType::TiDb
    } else {
        tidb_kv::store_type::StoreType::TiKv
    };
    paths.push(AccessPath::fill_content_for_table_path(store_type, is_common_handle, primary_index.clone()).into());
    if table.has_tiflash_replica() || hypo_tiflash_replica {
        // Go `genTiFlashPath`.
        paths.push(AccessPath::fill_content_for_table_path(
            tidb_kv::store_type::StoreType::TiFlash,
            is_common_handle,
            primary_index.clone(),
        ).into());
    }
    let mut check_latest_schema =
        (is_for_update_read || !repeatable_read) && connection_id.is_some_and(|id| id > 0);
    let mut latest_indexes = None;
    for index in &indices {
        if !index.read().is_public() {
            continue;
        }
        if check_latest_schema && latest_indexes.is_none() {
            let (indexes, changed) =
                tidb_planner_util_domainmisc::get_latest_index_info(latest_index_schema, table.table_id(), 0)
                    .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
            latest_indexes = indexes;
            check_latest_schema = changed;
        }
        if check_latest_schema
            && latest_indexes.as_ref().is_none_or(|indexes| {
                indexes
                    .get(&index.read().id)
                    .is_none_or(|latest| !latest.read().is_public())
            })
        {
            continue;
        }
        if !optimizer_use_invisible_indexes && index.read().invisible {
            continue;
        }
        if is_common_handle && index.read().primary {
            continue;
        }
        if index.read().inverted_info.is_some() {
            // Go records the name in `invertedIndexes` (see
            // `apply_table_index_hints`).
            continue;
        }
        if index.read().is_columnar_index() {
            // Go: the columnar indexes are used only while the TiFlash
            // replica is available; each is a TiFlash path carrying it.
            if !table.has_tiflash_replica() {
                continue;
            }
            let mut path = AccessPath::fill_content_for_table_path(
                tidb_kv::store_type::StoreType::TiFlash,
                is_common_handle,
                primary_index.clone(),
            );
            path.index = Some(index.clone());
            paths.push(path.into());
            continue;
        }
        paths.push(tidb_planner_util::path::AccessPath::index_path(index.clone()).into());
    }
    paths.extend(hypo_indexes.iter().map(|index| tidb_planner_util::path::AccessPath::index_path(index.clone()).into()));
    Ok(paths)
}


/// Core's `getPossibleAccessPaths` hint resolution, registered for the rules
/// (Go `utilfuncp.GetPossibleAccessPaths`).
#[derive(Clone, Copy, Debug, Default)]
pub struct CoreAccessPathResolver;

impl tidb_planner_core_operator_logicalop::plan_context::AccessPathResolver for CoreAccessPathResolver {
    fn apply_table_index_hints(
        &self,
        table: &tidb_infoschema::table_source::SourceTable,
        public_paths: &[tidb_planner_util::path::SharedAccessPath],
        hints: &[tidb_ast::IndexHint],
        table_hints: Option<&mut tidb_hint::PlanHints>,
        db_name: &str,
        table_name: &str,
        remove_global_indexes: bool,
        session: IndexLookupPushDownSession,
        tikv_in_isolation_read: bool,
        isolation_read_engines_value: &str,
        warnings: &mut dyn FnMut(u16, String),
    ) -> Result<Vec<tidb_planner_util::path::SharedAccessPath>, tidb_planner_core_base::PlanError> {
        apply_table_index_hints(
            table,
            public_paths,
            hints,
            table_hints,
            db_name,
            table_name,
            remove_global_indexes,
            session,
            tikv_in_isolation_read,
            isolation_read_engines_value,
            warnings,
        )
    }

    fn filter_path_by_isolation_read(
        &self,
        paths: &mut Vec<tidb_planner_util::path::SharedAccessPath>,
        table_name: &str,
        db_name: &str,
        isolation_read_engines_value: &str,
        tiflash_engine_removed_due_to_strict_sql_mode: bool,
    ) -> Result<(), tidb_planner_core_base::PlanError> {
        filter_path_by_isolation_read(
            paths,
            table_name,
            db_name,
            &IsolationReadEngines::new(isolation_read_engines_value, tiflash_engine_removed_due_to_strict_sql_mode),
            None,
        )
    }
}

/// Go `getPathByIndexName`: the position of the path `name` names -- the
/// TiKV table path for PRIMARY of a clustered table, an exact index name, or
/// the only index whose name `name` prefixes.
fn get_path_by_index_name(paths: &[tidb_planner_util::path::SharedAccessPath], name: &str, has_clustered_index: bool) -> Option<usize> {
    let mut prefix_path = None;
    let mut prefix_matches = 0;
    for (position, path) in paths.iter().enumerate() {
        // Only accept TiKV's primary key table path.
        if path.is_tikv_table_path() && tidb_mysql::lowercase_equal(name, "primary") && has_clustered_index {
            return Some(position);
        }
        // If it's not a TiKV table path and the index is nil, it could not
        // be any index path.
        let Some(index) = &path.index else {
            continue;
        };
        if tidb_mysql::lowercase_equal(index.read().name.original(), name) {
            return Some(position);
        }
        if tidb_mysql::to_lowercase(index.read().name.original()).starts_with(&tidb_mysql::to_lowercase(name)) {
            prefix_path = Some(position);
            prefix_matches += 1;
        }
    }
    // Return only unique prefix matches.
    if prefix_matches == 1 { prefix_path } else { None }
}

/// Go `getTablePath`: the first table path.
fn get_table_path(paths: &[tidb_planner_util::path::SharedAccessPath]) -> Option<usize> {
    paths.iter().position(|path| path.is_table_path())
}

/// Go `isTiKVIndexByName`: "when the PKIsHandle of table is true, the primary
/// key is not in the indices list."
fn is_tikv_index_by_name(
    name: &str,
    index: Option<&tidb_model::GoShared<tidb_model::IndexInfo>>,
    table: &tidb_infoschema::table_source::SourceTable,
) -> bool {
    tidb_mysql::lowercase_equal(name, "primary") && table.pk_is_handle()
        || index.is_some_and(|index| !index.read().is_columnar_index())
}

/// Go `checkIndexLookUpPushDownSupported`: `Err` carries the reason.
fn check_index_look_up_push_down_supported(
    table: &tidb_infoschema::table_source::SourceTable,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    session: IndexLookupPushDownSession,
) -> Result<(), &'static str> {
    let index = index.read();
    Err(if table.is_common_handle() && table.common_handle_version() < 1 {
        "common handle table with old encoding version is not supported"
    } else if index.global {
        "the global index in partition table is not supported"
    } else if table.is_temporary() {
        "temporary table is not supported"
    } else if table.is_cached() {
        "cached table is not supported"
    } else if index.mv_index {
        "multi-valued index is not supported"
    } else if !session.repeatable_read {
        "transaction isolation level is not REPEATABLE-READ"
    } else if !session.leader_read {
        "only leader read is supported"
    } else if session.staleness {
        "stale read is not supported"
    } else if session.historical_read {
        "historical read is not supported"
    } else if session.max_keys_read > 0 {
        "tidb_max_keys_read is set"
    } else {
        return Ok(());
    })
}

/// Go `checkAutoForceIndexLookUpPushDown`, asked of the table's own row
/// indexes: neither a columnar nor a hypothetical one has the pushdown.
fn check_auto_force_index_look_up_push_down(
    table: &tidb_infoschema::table_source::SourceTable,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    session: IndexLookupPushDownSession,
) -> bool {
    match session.policy {
        IndexLookUpPushDownPolicy::Force => {}
        IndexLookUpPushDownPolicy::AffinityForce if table.has_affinity() => {}
        _ => return false,
    }
    let is_own_row_index = !index.read().is_columnar_index()
        && table.table_indices().iter().any(|own| {
            let (own, index) = (own.read(), index.read());
            own.id == index.id && own.name.lowercase() == index.name.lowercase()
        });
    is_own_row_index && check_index_look_up_push_down_supported(table, index, session).is_ok()
}

/// Applies Go `getPossibleAccessPaths`' index-hint tail to an enumerated
/// public-path list, returning Go's `available` paths: the table-syntax
/// `hints`, then those of `table_hints` that name `db_name` and `table_name`,
/// the name the statement calls the table by (Go's `tblName`). The warnings Go
/// appends to the statement context go to `warnings` as (code, message), in
/// Go's order.
pub fn apply_table_index_hints(
    table: &tidb_infoschema::table_source::SourceTable,
    public_paths: &[tidb_planner_util::path::SharedAccessPath],
    hints: &[tidb_ast::IndexHint],
    table_hints: Option<&mut tidb_hint::PlanHints>,
    db_name: &str,
    table_name: &str,
    remove_global_indexes: bool,
    session: IndexLookupPushDownSession,
    tikv_in_isolation_read: bool,
    isolation_read_engines_value: &str,
    warnings: &mut dyn FnMut(u16, String),
) -> Result<Vec<tidb_planner_util::path::SharedAccessPath>, tidb_planner_core_base::PlanError> {
    use tidb_ast::{IndexHintType, IndexHintScope};

    let (index_hint_list, no_index_lookup_push_down) = match table_hints {
        Some(hints) => (hints.index_hint_list.as_mut_slice(), hints.no_index_lookup_pushdown.as_mut_slice()),
        None => (&mut [][..], &mut [][..]),
    };
    // Go `forceNoIndexLookUpPushDown`: no other hint and no policy may push
    // the lookup down.
    let force_no_index_lookup_push_down = !no_index_lookup_push_down.is_empty() && {
        let target = tidb_hint::HintedTable {
            database_name: db_name.to_owned(),
            table_name: table_name.to_string(),
            ..tidb_hint::HintedTable::default()
        };
        no_index_lookup_push_down
            .iter_mut()
            .find(|hint| hint.matches(&target))
            .map(|hint| hint.matched = true)
            .is_some()
    };

    // Go hands out pointers into `publicPaths`: a hint's flags land on the
    // shared path, and `available` lists those paths. Here `available` holds
    // positions into this working copy.
    let mut public_paths = public_paths.to_vec();
    // Go's `tablePath`: the first path `getPossibleAccessPaths` builds, of
    // whatever store (a cluster table's is `kv.TiDB`).
    let table_path = public_paths
        .iter()
        .position(|path| !path.is_tiflash_path() && (path.is_int_handle_path || path.is_common_handle_path))
        .expect("getPossibleAccessPaths always creates a table path");
    let mut has_scan_hint = false;
    let mut has_use_or_force = false;
    let mut available: Vec<usize> = Vec::new();
    let mut ignored = std::collections::BTreeSet::new();
    // Go `invertedIndexes`: "Inverted Index can not be used as access path
    // index", so a hint naming one is skipped. Go collects the public ones
    // its path loop meets; a columnar index is never invisible (Go refuses
    // INVISIBLE on one), so the loop's visibility filter drops none. Go's
    // loop also drops an index whose latest-schema state is not public
    // (its read-committed / for-update check), which this list does not
    // consult.
    let inverted_indexes: std::collections::HashSet<String> = table
        .table_indices()
        .iter()
        .filter(|index| index.read().is_public() && index.read().inverted_info.is_some())
        .map(|index| index.read().name.lowercase().to_owned())
        .collect();

    if !force_no_index_lookup_push_down {
        for path in &mut public_paths {
            if path.index_info().is_some_and(|index| check_auto_force_index_look_up_push_down(table, index, session)) {
                path.index_lookup_push_down_by = IndexLookUpPushDownByType::SysVar;
            }
        }
    }

    let table_syntax = hints
        .iter()
        .filter(|hint| hint.scope == IndexHintScope::All)
        .map(|hint| (hint.kind, hint.indexes.as_slice(), false, false));
    for hint in index_hint_list.iter_mut().filter(|hint| hint.matches(db_name, table_name)) {
        hint.matched = true;
    }
    let comment_style = index_hint_list
        .iter()
        .filter(|hint| hint.matches(db_name, table_name))
        .map(|hint| (hint.kind, hint.index_names.as_slice(), true, hint.should_push_down_index_look_up()));
    for (kind, indexes, comment_style, push_down_lookup) in table_syntax.chain(comment_style) {
        has_scan_hint = true;
        // Go checks this before the ordinary empty-list handling. With TiKV
        // disabled, `USE INDEX ()` must leave the public TiFlash paths
        // available rather than manufacture a TiKV table path that the
        // isolation filter immediately removes.
        if !tikv_in_isolation_read && indexes.is_empty() {
            continue;
        }
        if indexes.is_empty() && kind != IndexHintType::Ignore {
            if let Some(position) = get_table_path(&public_paths) {
                has_use_or_force = true;
                public_paths[position].forced = true;
                available.push(position);
            }
        }
        for name in indexes {
            if inverted_indexes.contains(&tidb_hack::go_to_lower(name)) {
                continue;
            }
            let has_clustered_index = table.pk_is_handle() || table.is_common_handle();
            let Some(position) = get_path_by_index_name(&public_paths, name, has_clustered_index) else {
                if comment_style {
                    // Go appends `ErrKeyDoesNotExist` as a warning for a
                    // comment-style hint.
                    warnings(1176, format!("Key '{name}' doesn't exist in table '{}'", table.table_name()));
                    continue;
                }
                return Err(tidb_planner_core_base::PlanError::from(
                    tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST
                        .gen_with_stack_by_args(&[name.into(), table.table_name().as_str().into()]),
                ));
            };
            let path = &mut public_paths[position];
            if kind == IndexHintType::Ignore {
                if let Some(index) = &path.index {
                    ignored.insert(index.read().name.lowercase().to_owned());
                }
                continue;
            }
            if is_tikv_index_by_name(name, path.index.as_ref(), table) && !tikv_in_isolation_read {
                let message = format!(
                    "TiDB doesn't support index '{name}' in the isolation read engines(value: '{isolation_read_engines_value}')"
                );
                if comment_style {
                    warnings(1105, message);
                    continue;
                }
                return Err(tidb_planner_core_base::PlanError::internal(message));
            }
            has_use_or_force = true;
            path.forced = true;
            if kind == IndexHintType::Order {
                path.force_keep_order = true;
            }
            if kind == IndexHintType::NoOrder {
                path.force_no_keep_order = true;
            }
            if push_down_lookup {
                if force_no_index_lookup_push_down {
                    warnings(
                        1815,
                        "hint INDEX_LOOKUP_PUSHDOWN cannot be inapplicable, NO_INDEX_LOOKUP_PUSHDOWN is specified".to_owned(),
                    );
                    continue;
                }
                // Go dereferences the nil `Index` of a clustered PRIMARY; the
                // table path has no lookup to push down.
                if let Some(index) = &path.index {
                    if let Err(reason) = check_index_look_up_push_down_supported(table, index, session) {
                        warnings(1815, format!("hint INDEX_LOOKUP_PUSHDOWN is inapplicable, {reason}"));
                        continue;
                    }
                    path.index_lookup_push_down_by = IndexLookUpPushDownByType::Hint;
                }
            }
            available.push(position);
        }
    }

    if !has_scan_hint || !has_use_or_force {
        available = (0..public_paths.len()).collect();
    }
    // Go `removeIgnoredPaths`.
    available.retain(|&position| {
        let path = &public_paths[position];
        path.is_tikv_table_path()
            || path.is_tiflash_simple_table_path()
            || !path.index.as_ref().is_some_and(|index| ignored.contains(index.read().name.lowercase()))
    });
    if remove_global_indexes {
        // Go `removeGlobalIndexPaths`.
        available.retain(|&position| {
            !public_paths[position].index.as_ref().is_some_and(|index| index.read().global)
        });
    }
    if available.is_empty() {
        available.push(table_path);
    }
    if available.iter().all(|&position| public_paths[position].is_undetermined()) {
        available.push(table_path);
    }
    Ok(available.into_iter().map(|position| public_paths[position].clone()).collect())
}

/// Pinned Go `indexIsAvailableByHints`, the deliberately smaller hint check
/// used only while trying a point/batch-point fast plan.
///
/// Unlike ordinary `getPossibleAccessPaths`, the fast check recognizes only
/// `USE_INDEX`, `FORCE_INDEX`, and `IGNORE_INDEX`, matches index names exactly
/// (not by unique prefix), and performs no warning or name validation. A
/// rejected fast candidate falls back to ordinary planning, which owns those
/// full behaviors.
pub fn index_is_available_by_hints(
    db_name: &str,
    table_alias: &str,
    index_name: Option<&str>,
    comment_hints: &[tidb_ast::Hint],
    table_hints: &[tidb_ast::IndexHint],
) -> bool {
    use tidb_ast::{HintKind, IndexHintType, IndexHintScope};

    let matches_target = |name: &str| match index_name {
        Some(index) => tidb_mysql::lowercase_equal(index, name),
        None => tidb_mysql::lowercase_equal(name, "primary"),
    };
    let mut is_ignore = false;
    // Go skips any hint whose scope is not `HintForScan` before it can mark
    // anything (`hint.HintScope != ast.HintForScan -> continue`), so a
    // `FOR JOIN`/`FOR ORDER BY`/`FOR GROUP BY` hint never makes a point read
    // fall back, exactly as if it were absent.
    let mut saw_hint = table_hints
        .iter()
        .any(|hint| hint.scope == IndexHintScope::All);
    let mut apply = |kind: IndexHintType, scope: IndexHintScope, indexes: &[String]| {
        if scope != IndexHintScope::All {
            return None;
        }
        if kind == IndexHintType::Ignore && !indexes.is_empty() {
            is_ignore = true;
            if indexes.iter().any(|name| matches_target(name)) {
                return Some(false);
            }
        }
        if matches!(kind, IndexHintType::Use | IndexHintType::Force)
            && !indexes.is_empty()
            && indexes.iter().any(|name| matches_target(name))
        {
            return Some(true);
        }
        None
    };

    for hint in table_hints {
        if let Some(available) = apply(hint.kind, hint.scope, &hint.indexes) {
            return available;
        }
    }
    for hint in comment_hints {
        let HintKind::Index { table, indexes, .. } = &hint.kind else {
            continue;
        };
        // Go switches on `h.HintName.L`.
        let kind = match hint.lower_name().as_str() {
            "use_index" => IndexHintType::Use,
            "ignore_index" => IndexHintType::Ignore,
            "force_index" => IndexHintType::Force,
            _ => continue,
        };
        // The fast path has a single table, so a hint without a database
        // name refers to it whatever its database (Go
        // `QBHintHandler.resolveHintDBName`).
        let hint_db = table.db_name.as_deref().unwrap_or_default();
        if !tidb_mysql::lowercase_equal(&table.name, table_alias)
            || !(hint_db.is_empty() || tidb_mysql::lowercase_equal(hint_db, db_name) || hint_db == "*")
        {
            continue;
        }
        saw_hint = true;
        if let Some(available) = apply(kind, IndexHintScope::All, indexes) {
            return available;
        }
    }
    if !saw_hint {
        return true;
    }
    is_ignore
}

#[cfg(test)]
mod enumeration_tests {
    use tidb_model::TableInfoHolder;
    use std::collections::BTreeMap;

    use super::{get_possible_access_paths as enumerate_possible_access_paths};

    use tidb_planner_util::path::{AccessPath};
    use tidb_infoschema::table_source::LatestIndexSchema;
    use tidb_infoschema::table_source::SourceTable;

    // All WRITTEN: Go's coverage of getPossibleAccessPaths is
    // planner-integration bound. Each expectation cites the Go line it
    // checks.

    fn index(name: &str) -> tidb_model::GoShared<tidb_model::IndexInfo> {
        tidb_model::GoShared::new(tidb_model::IndexInfo {
            id: 1,
            name: tidb_ast::CiString::new(name.to_string()),
            columns: (Vec::new()).into(),
            unique: false,
            primary: false,
            state: tidb_model::SchemaState::PUBLIC,
            mv_index: false,
            global: false,
            condition_expr_string: String::new(),
            ..tidb_model::IndexInfo::default()
        })
    }

    fn table(indexes: Vec<tidb_model::GoShared<tidb_model::IndexInfo>>) -> SourceTable {
        let mut table = SourceTable::default();
        table.set_table_indices(indexes);
        table
    }

    fn get_possible_access_paths(
        table: &SourceTable,
        optimizer_use_invisible_indexes: bool,
    ) -> Vec<tidb_planner_util::path::SharedAccessPath> {
        enumerate_possible_access_paths(
            table,
            optimizer_use_invisible_indexes,
            None,
            None,
            true,
            false,
            &[],
            false,
        )
        .unwrap()
    }

    #[test]
    fn the_table_path_comes_first_and_is_int_handle_by_default() {
        // `publicPaths[0]` is the table path (`planbuilder.go:1327-1329`),
        // int-handle when the table is not common-handle (`:1530`).
        let paths = get_possible_access_paths(&table(vec![index("i1")]), false);
        assert_eq!(
            paths[0],
            AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()
        );
        assert_eq!(paths.len(), 2);
    }

    #[test]
    fn an_invisible_index_needs_the_session_flag() {
        // `!optimizerUseInvisibleIndexes && index.Invisible` skips
        // (`planbuilder.go:1378`).
        let hidden = index("hidden");
        hidden.write().invisible = true;
        let t = table(vec![hidden]);
        assert_eq!(get_possible_access_paths(&t, false).len(), 1);
        assert_eq!(get_possible_access_paths(&t, true).len(), 2);
    }

    #[test]
    fn a_non_public_index_never_enumerates() {
        // `index.State == model.StatePublic` guards the whole arm
        // (`planbuilder.go:1376`).
        let building = index("building");
        building.write().state = tidb_model::SchemaState::WRITE_REORGANIZATION;
        assert_eq!(
            get_possible_access_paths(&table(vec![building]), true).len(),
            1
        );
    }

    #[test]
    fn a_columnar_index_needs_an_available_tiflash_replica() {
        // Go admits a columnar index only as a TiFlash path, and only while
        // the TiFlash replica is available (`planbuilder.go:1399-1408`).
        let columnar = index("v");
        columnar.write().vector_info =
            Some(tidb_model::GoShared::new(tidb_model::VectorIndexInfo::default()));
        assert_eq!(
            get_possible_access_paths(&table(vec![columnar]), false).len(),
            1
        );
    }

    #[test]
    fn read_committed_connected_session_uses_only_latest_public_indexes() {
        let mut source = table(vec![
            index("removed"),
            {
                let public = index("public");
                public.write().id = 2;
                public
            },
        ]);
        source.set_table_id(42);
        let latest = LatestIndexSchema {
            lazy: None,
            codec: Default::default(),
            resource_group_burst_limits: BTreeMap::new(),
            schema_meta_version: 8,
            table_indexes: BTreeMap::from([(
                42,
                vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 2,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                })],
            )]),
        };

        let paths =
            enumerate_possible_access_paths(&source, false, Some(&latest), Some(7), false, false, &[], false)
                .unwrap();

        assert_eq!(
            paths,
            vec![
                AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
                tidb_planner_util::path::AccessPath::index_path(source.table_indices()[1].clone()).into(),
            ]
        );
    }

    /// Go `getPossibleAccessPaths` (`planbuilder.go:1419-1441`): an
    /// EXPLAIN's hypothetical indexes follow the real ones as they are,
    /// unvetted by the latest schema, and its hypothetical TiFlash replica
    /// adds the TiFlash path.
    #[test]
    fn hypothetical_indexes_and_replica_join_only_the_paths() {
        let mut source = table(vec![index("real")]);
        source.set_table_id(42);
        let latest = LatestIndexSchema {
            lazy: None,
            codec: Default::default(),
            resource_group_burst_limits: BTreeMap::new(),
            schema_meta_version: 8,
            table_indexes: BTreeMap::from([(42, vec![source.table_indices()[0].clone()])]),
        };
        let hypo = index("hypo");
        hypo.write().id = -1;
        let paths = enumerate_possible_access_paths(
            &source,
            false,
            Some(&latest),
            Some(7),
            false,
            false,
            std::slice::from_ref(&hypo),
            true,
        )
        .unwrap();
        assert_eq!(
            paths,
            vec![
                AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
                AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiFlash, false, None).into(),
                tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone()).into(),
                tidb_planner_util::path::AccessPath::index_path(hypo).into(),
            ]
        );
        assert_eq!(source.table_indices().len(), 1);
    }

    #[test]
    fn internal_session_does_not_consult_the_latest_domain_schema() {
        let source = table(vec![index("i1")]);
        let paths =
            enumerate_possible_access_paths(&source, false, None, None, false, false, &[], false).unwrap();
        assert_eq!(paths.len(), 2);
    }

    #[test]
    fn repeatable_read_for_update_uses_the_latest_schema() {
        let mut source = table(vec![index("removed")]);
        source.set_table_id(42);
        let latest = LatestIndexSchema {
            lazy: None,
            codec: Default::default(),
            resource_group_burst_limits: BTreeMap::new(),
            schema_meta_version: 8,
            table_indexes: BTreeMap::from([(42, Vec::new())]),
        };

        let paths =
            enumerate_possible_access_paths(&source, false, Some(&latest), Some(7), true, true, &[], false)
                .unwrap();
        assert_eq!(paths.len(), 1);
    }
}

#[cfg(test)]
mod index_range_collation_tests {
    use tidb_charset::Collation;
    use tidb_datatype::Datum;
    use tidb_ranger::types::Range;

    use tidb_planner_cardinality::row_count_estimator::ordinal_of_range_cond;

    #[test]
    fn index_range_prefix_comparison_retains_ranger_collation() {
        let collation = Collation::Utf8Mb4GeneralCi;
        let range = Range {
            collators: tidb_ranger::types::Collators::from_iter([collation]),
            low_val: tidb_ranger::types::RangeBound::one(Datum::new_collation_string_datum("A", collation)),
            high_val: tidb_ranger::types::RangeBound::one(Datum::new_collation_string_datum("a", collation)),
            low_exclude: false,
            high_exclude: false,
        };
        assert_eq!(ordinal_of_range_cond(&range), 1);
        assert!(range.is_point_non_nullable());
        let mut binary_range = range.clone();
        binary_range.collators[0] = Collation::Binary;
        assert_eq!(ordinal_of_range_cond(&binary_range), 0);
        assert!(!binary_range.is_point_non_nullable());
    }

    #[test]
    fn range_prefix_and_point_checks_use_their_source_collator_positions() {
        let range = Range {
            low_val: vec![Datum::Int(1), Datum::new_string_datum("A")].into(),
            high_val: vec![Datum::Int(1), Datum::new_string_datum("a")].into(),
            collators: tidb_ranger::types::Collators::from_iter([Collation::Binary, Collation::Utf8Mb4GeneralCi]),
            low_exclude: false,
            high_exclude: false,
        };
        assert_eq!(ordinal_of_range_cond(&range), 1);
        assert!(range.is_point_non_nullable());
    }

    #[test]
    fn system_dbs_and_tidb_store_paths_ignore_tiflash_only_isolation_read() {
        use super::{AccessPath, IsolationReadEngines, filter_path_by_isolation_read};
        let tiflash_only = IsolationReadEngines::new("tiflash", false);
        for db in ["mysql", "MYSQL", "sys", "workload_schema"] {
            let mut paths = vec![AccessPath::fill_content_for_table_path(
                tidb_kv::store_type::StoreType::TiKv,
                true,
                None,
            )];
            filter_path_by_isolation_read(&mut paths, "user", db, &tiflash_only, None)
                .unwrap_or_else(|e| panic!("db {db} must bypass isolation-read filtering: {e}"));
            assert_eq!(paths.len(), 1);
        }

        let tidb_path = AccessPath::fill_content_for_table_path(
            tidb_kv::store_type::StoreType::TiDb,
            true,
            None,
        );
        let mut paths = vec![tidb_path];
        filter_path_by_isolation_read(&mut paths, "virtual_t", "test", &tiflash_only, None)
            .expect("StoreType::TiDb path must never be removed by isolation read");
        assert_eq!(paths.len(), 1);

        let mut user_paths = vec![AccessPath::fill_content_for_table_path(
            tidb_kv::store_type::StoreType::TiKv,
            true,
            None,
        )];
        let err = filter_path_by_isolation_read(&mut user_paths, "t", "test", &tiflash_only, None)
            .expect_err("user TiKV table without TiFlash path must still error under tiflash-only");
        assert!(err.to_string().contains("No access path for table 't'"));
    }
}
