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

//! Go `pkg/planner/property`: the physical property a plan is required to
//! provide (`physical_property.go`, at this root), the statistics a plan
//! carries (`stats_info`) and the task types (`task_type`).
//!
//! Full expression columns are retained for structural hashing and equality;
//! order and partition matching use their Go `UniqueID` where the source does.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod stats_info;
pub mod task_type;

/// MPP exchange partitioning requirement.
///
/// `Any` is the default: Go's `AnyType` is the iota zero value
/// (`property/physical_property.go:110`), which is what a zero
/// `MppTask.partTp` reads as.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum MppPartitionType {
    /// No special partitioning requirement.
    #[default]
    Any,
    /// Broadcast rows to every MPP worker.
    Broadcast,
    /// Hash-partition rows by exchange columns.
    Hash,
    /// Send all rows to one worker.
    SinglePartition,
    /// Unknown source integer, retained for compatibility.
    Unknown(i32),
}

/// Exchange wire classification produced by the source mapping.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ExchangeKind {
    /// Broadcast exchange.
    Broadcast,
    /// Hash exchange.
    Hash,
    /// Pass-through exchange, including `Any` and single-partition fallback.
    PassThrough,
}

impl MppPartitionType {
    /// Converts source integer values to a typed partition requirement.
    #[must_use]
    pub const fn from_raw(raw: i32) -> Self {
        match raw {
            0 => Self::Any,
            1 => Self::Broadcast,
            2 => Self::Hash,
            3 => Self::SinglePartition,
            other => Self::Unknown(other),
        }
    }

    /// Returns the source integer value.
    #[must_use]
    pub const fn raw(self) -> i32 {
        match self {
            Self::Any => 0,
            Self::Broadcast => 1,
            Self::Hash => 2,
            Self::SinglePartition => 3,
            Self::Unknown(raw) => raw,
        }
    }

    /// Returns the source `ToExchangeType` mapping.
    pub const fn exchange_kind(self) -> ExchangeKind {
        match self {
            Self::Broadcast => ExchangeKind::Broadcast,
            Self::Hash => ExchangeKind::Hash,
            Self::Any | Self::SinglePartition | Self::Unknown(_) => ExchangeKind::PassThrough,
        }
    }
}

/// Whether a physical property matched directly or needs a merge sort.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum PhysicalPropMatchResult {
    /// Required order cannot be satisfied.
    NotMatched,
    /// Required order is satisfied directly.
    Matched,
    /// Required order is satisfied after a merge sort.
    MatchedNeedMergeSort,
}

impl PhysicalPropMatchResult {
    /// Returns whether the property is considered matched by the source.
    pub const fn matched(self) -> bool {
        matches!(self, Self::Matched | Self::MatchedNeedMergeSort)
    }
}

/// The type of execution task a required property demands.
///
/// `pkg/planner/property/task_type.go` declares ONE `TaskType`, and Go uses
/// that single type both here -- as `PhysicalProperty.TaskTp` -- and in the
/// cost functions. This module used to declare a second, four-variant copy of
/// it, which meant one Go file was ported twice at two fidelities: the copy
/// could not represent Go's `String()` fallthrough for an unrecognised integer,
/// and `tidb_planner::find_best_task` had to import both and alias
/// them apart. They are now the same type, as in Go.
///
/// Two tasks of different types cannot be compared by cost directly -- a cop
/// task must still be finished, and the finishing cost is not in its number yet
/// -- so the type travels WITH the required property rather than beside it.
pub use crate::task_type::TaskType;

/// Go `property.cteProducerStatus` (`physical_property.go:240-245`): whether
/// every CTE producer under this property can run in MPP mode.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum CteProducerStatus {
    /// Go `NoCTEOrAllProducerCanMPP`, the iota zero value.
    #[default]
    NoCteOrAllProducerCanMpp,
    /// Go `SomeCTEFailedMpp`.
    SomeCteFailedMpp,
    /// Go `AllCTECanMpp`.
    AllCteCanMpp,
}

/// Go `property.SortItem` for operators that evaluate the ordering column.
#[derive(Clone, Debug)]
pub struct ColumnSortItem {
    /// Go `Col`.
    pub col: tidb_expr::column::Column,
    /// Go `Desc`.
    pub desc: bool,
}

impl ColumnSortItem {
    /// A sort item on `col`, descending when `desc`.
    #[must_use]
    pub const fn new(col: tidb_expr::column::Column, desc: bool) -> Self {
        Self { col, desc }
    }
}

/// One column of a required order, and the direction it is required in.
///
/// `property.SortItem`. Go's `Hash64`/`Equals` use the complete expression
/// column, while physical-order matching methods explicitly use column
/// `UniqueID`; retaining the complete column preserves both behaviors.
#[derive(Clone, Debug)]
pub struct SortItem {
    /// Required column.
    pub col: tidb_expr::column::Column,
    /// Whether the order is descending.
    pub desc: bool,
    /// NULLs sort as if they were greater than any other value (last when
    /// ascending, first when descending); by default NULL is the smallest.
    /// Few operators understand it: see [`PhysicalProperty::has_nulls_high`].
    pub nulls_high: bool,
}

/// Go `MPPPartitionColumn`: one hash-exchange key and its collation id.
#[derive(Clone, Debug)]
pub struct MppPartitionColumn {
    /// The expression column.
    pub col: tidb_expr::column::Column,
    /// Go `CollateID`.
    pub collate_id: i32,
}

impl MppPartitionColumn {
    /// Creates one partition column.
    #[must_use]
    pub fn new(col: i64, collate_id: i32) -> Self {
        let mut column = tidb_expr::column::Column::default();
        column.unique_id = col;
        Self {
            col: column,
            collate_id,
        }
    }

    /// Go's `&MPPPartitionColumn{Col: col, CollateID:
    /// GetCollateIDByNameForPartition(col.GetType().GetCollate())}`.
    #[must_use]
    pub fn from_column(col: tidb_expr::column::Column) -> Self {
        let collate_id =
            col.get_static_type().map_or(-1, |tp| get_collate_id_by_name_for_partition(tp.collation_name()));
        Self { col, collate_id }
    }

    /// Go `IsProjectedUnchanged` (90606ad7e57): the projection outputs this
    /// key under the same column ID and reads its value directly from the
    /// input.
    #[must_use]
    pub fn is_projected_unchanged(&self, schema: &tidb_expr::schema::Schema, exprs: &[tidb_expr::expression::Expression]) -> bool {
        usize::try_from(schema.column_index(&self.col))
            .ok()
            .and_then(|idx| exprs.get(idx))
            .is_some_and(|expr| self.col.equal_column(expr))
    }

    /// Go `MPPPartitionColumn.Equal`.
    pub fn equal(&self, other: &Self) -> bool {
        (self.collate_id >= 0 || self.collate_id == other.collate_id)
            && self.col.unique_id == other.col.unique_id
    }

    /// Go `MPPPartitionColumn.ResolveIndices`.
    pub fn resolve_indices(
        &self,
        schema: &tidb_expr::schema::Schema,
    ) -> Result<Self, &'static str> {
        let Some(column) = self.col.resolve_indices_by_virtual_expr(schema) else {
            return Err("MPP partition column not found in schema");
        };
        Ok(Self {
            col: column,
            collate_id: self.collate_id,
        })
    }

    /// Go `MPPPartitionColumn.hashCode`.
    pub fn hash_code(&self) -> Vec<u8> {
        let mut code = Vec::new();
        encode_column_id(&mut code, self.col.unique_id);
        tidb_codec::encode_int(
            &mut code,
            if self.collate_id < 0 {
                i64::from(self.collate_id)
            } else {
                1
            },
        );
        code
    }

    /// Source-shaped owned memory accounting.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>() + self.col.orig_name.len()
    }
}

/// Select partition columns at the source-provided match offsets.
pub fn choose_partition_keys(
    keys: &[MppPartitionColumn],
    matches: &[usize],
) -> Vec<MppPartitionColumn> {
    matches.iter().map(|&index| keys[index].clone()).collect()
}

/// Go `GetCollateIDByNameForPartition`.
pub fn get_collate_id_by_name_for_partition(name: &str) -> i32 {
    tidb_datatype::rewrite_new_collation_id_if_needed(tidb_datatype::collation_name_to_id(name))
}

/// Go `GetCollateNameByIDForPartition`.
pub fn get_collate_name_by_id_for_partition(id: i32) -> String {
    tidb_datatype::collation_id_to_name(tidb_datatype::restore_collation_id_if_needed(id))
}

/// Go `IndexJoinRuntimeProp`: the lookup facts carried from an index-join
/// candidate to the inner data source while `findBestTask` plans that child.
#[derive(Clone, Debug)]
pub struct IndexJoinRuntimeProp {
    /// Conditions that may complete the final lookup-range column.
    pub other_conditions: Vec<tidb_expr::expression::Expression>,
    /// The driving join keys on the outer child.
    pub outer_join_keys: Vec<tidb_expr::column::Column>,
    /// The lookup keys on the inner child.
    pub inner_join_keys: Vec<tidb_expr::column::Column>,
    /// Estimated inner rows returned for one outer row.
    pub avg_inner_row_count: f64,
    /// Whether this candidate probes the clustered/table handle rather than
    /// a secondary index.
    pub table_range_scan: bool,
}

impl IndexJoinRuntimeProp {
    /// Creates the lookup requirement for an index-join candidate.
    #[must_use]
    pub fn new(
        other_conditions: Vec<tidb_expr::expression::Expression>,
        outer_join_keys: Vec<tidb_expr::column::Column>,
        inner_join_keys: Vec<tidb_expr::column::Column>,
        avg_inner_row_count: f64,
        table_range_scan: bool,
    ) -> Self {
        Self {
            other_conditions,
            outer_join_keys,
            inner_join_keys,
            avg_inner_row_count,
            table_range_scan,
        }
    }
    /// Go `IndexJoinRuntimeProp.OtherConditions`.
    pub fn other_conditions(&self) -> &[tidb_expr::expression::Expression] {
        &self.other_conditions
    }
    /// Go `IndexJoinRuntimeProp.OuterJoinKeys`.
    pub fn outer_join_keys(&self) -> &[tidb_expr::column::Column] {
        &self.outer_join_keys
    }
    /// Go `IndexJoinRuntimeProp.InnerJoinKeys`.
    pub fn inner_join_keys(&self) -> &[tidb_expr::column::Column] {
        &self.inner_join_keys
    }
    /// Go `IndexJoinRuntimeProp.AvgInnerRowCnt`.
    pub fn avg_inner_row_count(&self) -> f64 {
        self.avg_inner_row_count
    }
    /// Go `IndexJoinRuntimeProp.TableRangeScan`.
    pub fn table_range_scan(&self) -> bool {
        self.table_range_scan
    }

    /// The index-join suffix of Go PhysicalProperty.HashCode.
    pub fn hash_code(&self) -> Vec<u8> {
        let mut code = Vec::new();
        self.write_hash_code(&mut code);
        code
    }

    /// [`Self::hash_code`] appended to `code`.
    pub fn write_hash_code(&self, code: &mut Vec<u8>) {
        for expression in &self.other_conditions {
            expression.write_hash_code(code);
        }
        for column in self.outer_join_keys.iter().chain(&self.inner_join_keys) {
            encode_column_id(code, column.unique_id);
        }
        tidb_codec::encode_float(code, self.avg_inner_row_count);
        encode_bool(code, self.table_range_scan);
    }
    /// Go `IndexJoinRuntimeProp.CloneEssentialFields`.
    pub fn clone_essential_fields(&self) -> Self {
        self.clone()
    }
}

/// Go `SkipScanInfo` (5d9691285f3), immutable once the property is built:
/// the request for an ordered, predicate-free TiKV skip scan whose grouping
/// key is the property's `sort_items`. With an index on `(a, b, c)`,
/// `SELECT a, b, MIN(c) FROM t GROUP BY a, b` sorts by `(a, b)` with `c` as
/// the target column.
#[derive(Clone, Debug)]
pub struct SkipScanInfo {
    /// When present, the index column right after the grouping key.
    pub target_col: Option<tidb_expr::column::Column>,
}

impl PartialEq for SkipScanInfo {
    fn eq(&self, other: &Self) -> bool {
        match (&self.target_col, &other.target_col) {
            (None, None) => true,
            (Some(a), Some(b)) => a.equals(b),
            _ => false,
        }
    }
}

/// Go `PartialOrderInfo`: ORDER BY items eligible for prefix-index ordering.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PartialOrderInfo {
    /// The TopN ORDER BY items.
    pub sort_items: Vec<SortItem>,
}

impl PartialOrderInfo {
    /// Go `PartialOrderInfo.AllSameOrder`.
    pub fn all_same_order(&self) -> (bool, bool) {
        all_same_order(&self.sort_items)
    }

    /// Source-shaped owned memory accounting.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>() + self.sort_items.capacity() * std::mem::size_of::<SortItem>()
    }
}

/// Go `PartialOrderMatchResult`.
#[derive(Clone, Debug, Default)]
pub struct PartialOrderMatchResult {
    /// Whether an access path supplies the requested partial order.
    pub matched: bool,
    /// Unique ID of the final prefix-index column, when present.
    pub prefix_col: Option<tidb_expr::column::Column>,
    /// Prefix length in bytes.
    pub prefix_len: usize,
}

impl PartialOrderMatchResult {
    /// Source-shaped owned memory accounting.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .prefix_col
                .as_ref()
                .map_or(0, |column| column.orig_name.len())
    }
}

impl PartialEq for PartialOrderMatchResult {
    fn eq(&self, other: &Self) -> bool {
        self.matched == other.matched
            && self.prefix_len == other.prefix_len
            && match (&self.prefix_col, &other.prefix_col) {
                (Some(left), Some(right)) => left.equals(right),
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for PartialOrderMatchResult {}

/// Go `expression.VSInfo`, retained by `PhysicalProperty.VectorProp`.
#[derive(Clone, Debug, Default)]
pub struct VSInfo {
    /// Distance function name.
    pub distance_fn_name: String,
    /// Pushdown function signature code.
    pub fn_pb_code: i32,
    /// Query vector constant. Go deliberately excludes it from property hash.
    pub vector: tidb_datatype::VectorFloat32,
    /// Vector column.
    pub column: tidb_expr::column::Column,
}

impl PartialEq for VSInfo {
    fn eq(&self, other: &Self) -> bool {
        self.distance_fn_name == other.distance_fn_name
            && self.fn_pb_code == other.fn_pb_code
            && self.vector == other.vector
            && self.column.equals(&other.column)
    }
}

/// Go `expression.InterpretVectorSearchExpr`: a vector distance function
/// (`vec_l1_distance`, `vec_l2_distance`, `vec_cosine_distance`,
/// `vec_negative_inner_product`) over exactly one vector column and one
/// vector constant, as the vector search it asks for.
#[must_use]
pub fn interpret_vector_search_expr(expr: &tidb_expr::expression::Expression) -> Option<VSInfo> {
    use tidb_expr::expression::Expression;
    let Expression::ScalarFunction(function) = expr else {
        return None;
    };
    let name = function.func_name.lowercase();
    if !["vec_l1_distance", "vec_l2_distance", "vec_cosine_distance", "vec_negative_inner_product"].contains(&name) {
        return None;
    }
    let is_vector = |ret_type: Option<&tidb_datatype::FieldType>| {
        ret_type.is_some_and(|tp| tp.code() == tidb_datatype::FieldTypeCode::VectorFloat32)
    };
    // One arg must be a vector column ref, and one arg must be a vector constant.
    let (mut column, mut constant) = (None, None);
    let (mut columns, mut constants) = (0, 0);
    for arg in function.get_args() {
        match arg {
            Expression::Column(value) => {
                if !is_vector(value.ret_type.as_deref()) {
                    return None;
                }
                column = Some(value);
                columns += 1;
            }
            Expression::Constant(value) => {
                if !is_vector(value.ret_type.as_deref()) {
                    return None;
                }
                constant = Some(value);
                constants += 1;
            }
            _ => {}
        }
    }
    if columns != 1 || constants != 1 {
        return None;
    }
    let tidb_datatype::Datum::VectorFloat32(vector) = &constant?.value else {
        return None;
    };
    Some(VSInfo {
        distance_fn_name: function.func_name.original().to_owned(),
        fn_pb_code: function.pb_code() as i32,
        vector: vector.clone(),
        column: column?.clone(),
    })
}

/// Go's anonymous `PhysicalProperty.VectorProp` field.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct VectorProperty {
    /// Vector-search requirement, when present.
    pub search_info: Option<Box<VSInfo>>,
    /// Requested TopK count. Go does not include this in property hashing.
    pub top_k: u32,
}

impl PartialEq for IndexJoinRuntimeProp {
    fn eq(&self, other: &Self) -> bool {
        self.table_range_scan == other.table_range_scan
            && self.avg_inner_row_count == other.avg_inner_row_count
            && self.other_conditions.len() == other.other_conditions.len()
            && self
                .other_conditions
                .iter()
                .zip(&other.other_conditions)
                .all(|(left, right)| left.equal(right))
            && self
                .outer_join_keys
                .iter()
                .map(|column| column.unique_id)
                .eq(other.outer_join_keys.iter().map(|column| column.unique_id))
            && self
                .inner_join_keys
                .iter()
                .map(|column| column.unique_id)
                .eq(other.inner_join_keys.iter().map(|column| column.unique_id))
    }
}

impl PartialEq for SortItem {
    fn eq(&self, other: &Self) -> bool {
        self.col.equals(&other.col) && self.desc == other.desc && self.nulls_high == other.nulls_high
    }
}

impl Eq for SortItem {}

impl std::hash::Hash for SortItem {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_u64(self.col.hash64());
        state.write_u8(u8::from(self.desc));
        state.write_u8(u8::from(self.nulls_high));
    }
}

impl PartialEq for MppPartitionColumn {
    fn eq(&self, other: &Self) -> bool {
        self.col.equals(&other.col) && self.collate_id == other.collate_id
    }
}

impl Eq for MppPartitionColumn {}

impl SortItem {
    /// Go `SortItem{Col: col, Desc: desc}`: a required order on `col`,
    /// ascending when `desc` is false.
    #[must_use]
    pub const fn new(col: tidb_expr::column::Column, desc: bool) -> Self {
        Self { col, desc, nulls_high: false }
    }

    /// A sort item naming its column by `UniqueID` alone, for the merge-join
    /// enumeration, which keeps its join keys as UniqueIDs (Go's are the
    /// key columns).
    #[must_use]
    pub fn from_unique_id(col: i64, desc: bool) -> Self {
        let mut column = tidb_expr::column::Column::default();
        column.unique_id = col;
        Self { col: column, desc, nulls_high: false }
    }

    /// Source-shaped owned memory accounting.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>() + self.col.orig_name.len()
    }

    /// Go `SortItem.Hash64`'s structural identity.
    pub fn hash64(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }

    /// Go `SortItem.Equals`.
    pub fn equals(&self, other: &Self) -> bool {
        self == other
    }
}

impl std::fmt::Display for SortItem {
    /// `SortItem.String()`: `{col asc}` or `{col desc}`, with ` nulls high`
    /// after the direction of such an order.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let direction = if self.desc { "desc" } else { "asc" };
        let nulls = if self.nulls_high { " nulls high" } else { "" };
        write!(f, "{{{} {direction}{nulls}}}", column_string(&self.col))
    }
}

fn column_string(column: &tidb_expr::column::Column) -> String {
    if column.orig_name.is_empty() {
        format!("Column#{}", column.unique_id)
    } else {
        column.orig_name.to_string()
    }
}

/// Go `ExplainPartitionBy` with the source normalized-column behavior.
pub fn explain_partition_by(partition_by: &[SortItem], normalized: bool) -> String {
    if partition_by.is_empty() {
        return String::new();
    }
    let columns = partition_by
        .iter()
        .map(|item| {
            if normalized {
                tidb_expr::expr_util::column_explain_info_normalized(&item.col)
            } else {
                column_string(&item.col)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("partition by {columns}")
}

/// Go `ExplainColumnList`.
pub fn explain_column_list(ctx: &dyn tidb_exprctx::Columns, columns: &[MppPartitionColumn]) -> Vec<u8> {
    columns
        .iter()
        .map(|column| {
            let collate = if tidb_datatype::new_collation_enabled() {
                get_collate_name_by_id_for_partition(column.collate_id)
            } else {
                "N/A".to_owned()
            };
            // Go `col.Col.ExplainInfo(ctx)`.
            let name = tidb_expr::explain::physical_expression_text_with_columns(
                ctx,
                &tidb_expr::expression::Expression::Column(column.col.clone()),
                &[],
                tidb_expr::explain::ExpressionTextStyle::Explain,
            )
            .unwrap_or_default();
            format!("[name: {name}, collate: {collate}]")
        })
        .collect::<Vec<_>>()
        .join(", ")
        .into_bytes()
}

/// The physical property a parent requires of a child.
///
/// `property.PhysicalProperty`. This port carries the fields that decide a
/// plan's shape -- including Go's root-only aggregation gate -- and the
/// additional fields consumed by the wired planner.
#[derive(Clone, Debug, PartialEq)]
pub struct PhysicalProperty {
    /// The required sort attributes, outermost first.
    pub sort_items: Vec<SortItem>,
    /// The task type the parent requires.
    pub task_tp: TaskType,
    /// The parent may close this operator after this many rows.
    pub expected_cnt: f64,
    /// Whether a sort enforcer may be added to satisfy this property.
    pub can_add_enforcer: bool,
    /// Hash-partition columns required from an MPP child.
    pub mpp_partition_cols: Vec<MppPartitionColumn>,
    /// Required MPP partitioning kind.
    pub mpp_partition_tp: MppPartitionType,
    /// Go `SortItemsForPartition`: "these sort only need to sort the data of
    /// one partition, instead of global" — the MPP window paths fill it;
    /// everywhere else it stays empty, which is exactly Go's zero value.
    pub sort_items_for_partition: Vec<SortItem>,
    /// Go `CTEProducerStatus`: threaded through every child property a CTE
    /// consumer builds, so a producer that cannot run MPP poisons the whole
    /// sequence's MPP choice.
    pub cte_producer_status: CteProducerStatus,
    /// Vector-search requirement carried only by an MPP property.
    pub vector_prop: VectorProperty,
    /// Go `NoCopPushDown`: force aggregation to stay at the root. This is an
    /// essential property and must survive every child-property clone.
    pub no_cop_push_down: bool,
    /// Go `AdvisorySortItems`: order preferred by a DataSource for TopN over
    /// IndexMerge, but not required for property satisfaction.
    pub advisory_sort_items: Vec<SortItem>,
    /// Go `IndexJoinProp`; present only while planning an index join's inner
    /// child and the pass-through operators admitted by Go.
    pub index_join_prop: Option<std::sync::Arc<IndexJoinRuntimeProp>>,
    /// Prefix-index partial-order request.
    pub partial_order_info: Option<PartialOrderInfo>,
    /// Go `SkipScanInfo`: the request for an ordered, predicate-free TiKV
    /// skip scan; its consumer builds a separate property without it for
    /// the fallback. Not an essential field: callers copy it explicitly.
    pub skip_scan_info: Option<Box<SkipScanInfo>>,
}

impl Default for PhysicalProperty {
    /// The empty root property: no order, no cap.
    ///
    /// Go spells this `&property.PhysicalProperty{ExpectedCnt: math.MaxFloat64}`
    /// at every entry point, so the cap defaults to "no cap" rather than zero.
    fn default() -> Self {
        Self {
            sort_items: Vec::new(),
            task_tp: TaskType::Root,
            expected_cnt: f64::MAX,
            can_add_enforcer: false,
            mpp_partition_cols: Vec::new(),
            mpp_partition_tp: MppPartitionType::default(),
            sort_items_for_partition: Vec::new(),
            cte_producer_status: CteProducerStatus::default(),
            vector_prop: VectorProperty::default(),
            no_cop_push_down: false,
            advisory_sort_items: Vec::new(),
            index_join_prop: None,
            partial_order_info: None,
            skip_scan_info: None,
        }
    }
}

/// Columns carrying only `unique_ids`, for a test that names a property's
/// columns by their unique ids.
#[must_use]
pub fn columns_with_unique_ids(unique_ids: &[i64]) -> Vec<tidb_expr::column::Column> {
    unique_ids
        .iter()
        .map(|&unique_id| {
            let mut column = tidb_expr::column::Column::default();
            column.unique_id = unique_id;
            column
        })
        .collect()
}

impl PhysicalProperty {
    /// `property.NewPhysicalProperty`: a required order over `cols`, all in
    /// the same direction.
    pub fn new(
        task_tp: TaskType,
        cols: &[tidb_expr::column::Column],
        desc: bool,
        expected_cnt: f64,
        enforced: bool,
    ) -> Self {
        Self {
            sort_items: cols.iter().map(|col| SortItem::new(col.clone(), desc)).collect(),
            task_tp,
            expected_cnt,
            can_add_enforcer: enforced,
            mpp_partition_cols: Vec::new(),
            mpp_partition_tp: MppPartitionType::default(),
            sort_items_for_partition: Vec::new(),
            cte_producer_status: CteProducerStatus::default(),
            vector_prop: VectorProperty::default(),
            no_cop_push_down: false,
            advisory_sort_items: Vec::new(),
            index_join_prop: None,
            partial_order_info: None,
            skip_scan_info: None,
        }
    }

    /// Go `NewPhysicalProperty`, retaining complete column values.
    pub fn new_physical_property(
        task_tp: TaskType,
        cols: &[tidb_expr::column::Column],
        desc: bool,
        expected_cnt: f64,
        enforced: bool,
    ) -> Self {
        Self {
            sort_items: sort_items_from_cols(cols, desc),
            task_tp,
            expected_cnt,
            can_add_enforcer: enforced,
            ..Self::default()
        }
    }

    /// `CloneEssentialFields` (`physical_property.go:713`), over the ported
    /// field set. Two absences are Go's own: `CanAddEnforcer` is NOT copied
    /// (the clone defaults to false — an enforcer admission never rides
    /// down to a child property), and `indexJoinProp` is "default not to
    /// clone".
    #[must_use]
    pub fn clone_essential_fields(&self) -> Self {
        Self {
            sort_items: self.sort_items.clone(),
            sort_items_for_partition: self.sort_items_for_partition.clone(),
            task_tp: self.task_tp,
            expected_cnt: self.expected_cnt,
            can_add_enforcer: false,
            mpp_partition_cols: self.mpp_partition_cols.clone(),
            mpp_partition_tp: self.mpp_partition_tp,
            cte_producer_status: self.cte_producer_status,
            // Go intentionally does not clone VectorProp.
            vector_prop: VectorProperty::default(),
            no_cop_push_down: self.no_cop_push_down,
            advisory_sort_items: self.advisory_sort_items.clone(),
            index_join_prop: None,
            partial_order_info: self.partial_order_info.clone(),
            // Go: callers opt in to copying SkipScanInfo.
            skip_scan_info: None,
        }
    }

    /// [`Self::clone_essential_fields`] for the child of an operator an index
    /// join's inner side may run through: the index join's request goes down too.
    #[must_use]
    pub fn clone_admitting_index_join(&self) -> Self {
        Self { index_join_prop: self.index_join_prop.clone(), ..self.clone_essential_fields() }
    }

    /// Go `NeedMPPExchangeByEquivalence`: whether a child hash key lies
    /// outside every equivalence closure of the required partition keys.
    pub fn need_mpp_exchange_by_equivalence(
        &self,
        current_partition_columns: &[MppPartitionColumn],
        fd: &tidb_funcdep::FdSet,
    ) -> bool {
        let required: Vec<_> = self
            .mpp_partition_cols
            .iter()
            .map(|column| {
                let closure =
                    fd.closure_of_equivalence(&tidb_intset::FastIntSet::new(&[column.col.unique_id]));
                (column, closure)
            })
            .collect();

        current_partition_columns.iter().any(|key| {
            !required.iter().any(|(required, closure)| {
                closure.has(key.col.unique_id)
                    && (key.collate_id >= 0 || key.collate_id == required.collate_id)
            })
        })
    }

    /// Go `IsSubsetOf`: return source-key offsets matching every required
    /// partition column, or `None` when any requirement is absent.
    pub fn is_subset_of(&self, keys: &[MppPartitionColumn]) -> Option<Vec<usize>> {
        if self.mpp_partition_cols.len() > keys.len() {
            return None;
        }
        self.mpp_partition_cols
            .iter()
            .map(|required| keys.iter().position(|key| required.equal(key)))
            .collect()
    }

    /// Go `AllColsFromSchema`.
    pub fn all_cols_from_schema(&self, schema: &tidb_expr::schema::Schema) -> bool {
        self.sort_items.iter().all(|item| {
            schema
                .columns
                .iter()
                .any(|column| column.unique_id == item.col.unique_id)
        })
    }

    /// Go `IsFlashProp`.
    pub const fn is_flash_prop(&self) -> bool {
        matches!(self.task_tp, TaskType::Mpp)
    }

    /// Go `GetAllPossibleChildTaskTypes`.
    pub fn get_all_possible_child_task_types(&self) -> Vec<TaskType> {
        if self.task_tp == TaskType::Root {
            vec![
                TaskType::CopSingleRead,
                TaskType::CopMultiRead,
                TaskType::Root,
            ]
        } else {
            vec![self.task_tp]
        }
    }

    /// `IsSortItemEmpty`: whether the order property is empty.
    pub fn is_sort_item_empty(&self) -> bool {
        self.sort_items.is_empty()
    }

    /// `IsSortItemAllForPartition` (`physical_property.go:565`): whether
    /// `SortItems` is the same list as `SortItemsForPartition`, item by item
    /// — same column (`EqualColumn` is `UniqueID` equality) and same
    /// direction. Both empty answers true, which is why the empty-sort check
    /// must run FIRST wherever Go runs it first.
    pub fn is_sort_item_all_for_partition(&self) -> bool {
        self.sort_items_for_partition.len() == self.sort_items.len()
            && self
                .sort_items_for_partition
                .iter()
                .zip(&self.sort_items)
                .all(|(partition, order)| {
                    partition.col.unique_id == order.col.unique_id
                        && partition.desc == order.desc
                        && partition.nulls_high == order.nulls_high
                })
    }

    /// `NeedKeepOrder`: whether the property requires maintaining order.
    ///
    pub fn need_keep_order(&self) -> bool {
        !self.is_sort_item_empty() || self.partial_order_info.is_some()
    }

    /// `AllSameOrder`: whether every item runs the same direction, and which.
    ///
    /// An EMPTY property answers `(true, false)`, which is what makes an
    /// unordered parent demand an ASCENDING child order rather than no answer.
    pub fn all_same_order(&self) -> (bool, bool) {
        all_same_order(&self.sort_items)
    }

    /// `IsPrefix`: whether this order is a prefix of `other`'s.
    pub fn is_prefix(&self, other: &Self) -> bool {
        if self.sort_items.len() > other.sort_items.len() {
            return false;
        }
        self.sort_items
            .iter()
            .zip(&other.sort_items)
            .all(|(mine, theirs)| {
                mine.col.unique_id == theirs.col.unique_id
                    && mine.desc == theirs.desc
                    && mine.nulls_high == theirs.nulls_high
            })
    }

    /// Go `HasNullsHigh`: whether any sort item requires NULLs to sort high.
    #[must_use]
    pub fn has_nulls_high(&self) -> bool {
        self.sort_items.iter().any(|item| item.nulls_high)
    }

    /// `GetSortDescForKeepOrder`: the direction a keep-order scan must run.
    pub fn sort_desc_for_keep_order(&self) -> bool {
        self.partial_order_info
            .as_ref()
            .filter(|partial| !partial.sort_items.is_empty())
            .map_or_else(
                || self.all_same_order().1,
                |partial| partial.all_same_order().1,
            )
    }

    /// Go `GetSortItemsForKeepOrder`, prioritizing partial order.
    pub fn get_sort_items_for_keep_order(&self) -> Vec<SortItem> {
        self.partial_order_info
            .as_ref()
            .filter(|partial| !partial.sort_items.is_empty())
            .map_or_else(
                || self.sort_items.clone(),
                |partial| partial.sort_items.clone(),
            )
    }

    /// Go `HashCode`, with every source field included in the same order.
    pub fn hash_code(&self) -> Vec<u8> {
        let mut code = Vec::new();
        self.write_hash_code(&mut code);
        code
    }

    /// [`Self::hash_code`] appended to `code` (a caller's reused buffer).
    pub fn write_hash_code(&self, code: &mut Vec<u8>) {
        let code = code;
        encode_bool(code, self.can_add_enforcer);
        tidb_codec::encode_int(code, i64::from(self.task_tp.raw()));
        tidb_codec::encode_float(code, self.expected_cnt);
        encode_sort_items(code, &self.sort_items);
        if self.task_tp == TaskType::Mpp {
            tidb_codec::encode_int(code, i64::from(self.mpp_partition_tp.raw()));
            for column in &self.mpp_partition_cols {
                encode_column_id(code, column.col.unique_id);
                tidb_codec::encode_int(
                    code,
                    if column.collate_id < 0 {
                        i64::from(column.collate_id)
                    } else {
                        1
                    },
                );
            }
            if let Some(vector) = &self.vector_prop.search_info {
                encode_column_id(code, vector.column.unique_id);
                tidb_codec::encode_int(code, i64::from(vector.fn_pb_code));
            }
        }
        tidb_codec::encode_int(code, self.cte_producer_status as i64);
        if let Some(index_join) = &self.index_join_prop {
            index_join.write_hash_code(code);
        }
        encode_bool(code, self.no_cop_push_down);
        if let Some(partial) = &self.partial_order_info {
            tidb_codec::encode_int(code, 1);
            encode_sort_items(code, &partial.sort_items);
        } else {
            tidb_codec::encode_int(code, 0);
        }
        encode_sort_items(code, &self.advisory_sort_items);
        if let Some(skip) = &self.skip_scan_info {
            tidb_codec::encode_int(code, 1);
            tidb_codec::encode_int(code, self.sort_items.len() as i64);
            match &skip.target_col {
                None => tidb_codec::encode_int(code, 0),
                Some(target) => {
                    tidb_codec::encode_int(code, 1);
                    encode_column_id(code, target.unique_id);
                }
            }
        } else {
            tidb_codec::encode_int(code, 0);
        }
    }

    /// Go `PhysicalProperty.MemoryUsage` (`physical_property.go:747`): the
    /// struct, the cached hash code, and every sort item, partition column
    /// and advisory item it owns. The struct's size is Go's
    /// `emptyPhysicalPropertySize`; its `hashcode` is filled the first time
    /// the property keys a task map, which every property attached to a plan
    /// has been.
    #[must_use]
    pub fn go_memory_usage(&self) -> i64 {
        const EMPTY_PHYSICAL_PROPERTY_SIZE: i64 = 208;
        let items = |items: &[SortItem]| {
            items
                .iter()
                .map(|item| tidb_size::SIZE_OF_BOOL + item.col.memory_usage())
                .sum::<i64>()
        };
        EMPTY_PHYSICAL_PROPERTY_SIZE
            + self.hash_code().len() as i64
            + items(&self.sort_items)
            + items(&self.sort_items_for_partition)
            + self
                .mpp_partition_cols
                .iter()
                .map(|col| tidb_size::SIZE_OF_INT32 + col.col.memory_usage())
                .sum::<i64>()
            + items(&self.advisory_sort_items)
            + self.partial_order_info.as_ref().map_or(0, |info| {
                const EMPTY_PARTIAL_ORDER_INFO_SIZE: i64 = 24;
                EMPTY_PARTIAL_ORDER_INFO_SIZE
                    + info.sort_items.len() as i64 * tidb_size::SIZE_OF_POINTER
                    + items(&info.sort_items)
            })
            + self.skip_scan_info.as_ref().map_or(0, |skip| {
                // Go `unsafe.Sizeof(SkipScanInfo{})`: one pointer.
                tidb_size::SIZE_OF_POINTER
                    + skip.target_col.as_ref().map_or(0, tidb_expr::column::Column::memory_usage)
            })
    }

    /// Source-shaped owned memory accounting for the package fields.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.sort_items.capacity() * std::mem::size_of::<SortItem>()
            + self.sort_items_for_partition.capacity() * std::mem::size_of::<SortItem>()
            + self.mpp_partition_cols.capacity() * std::mem::size_of::<MppPartitionColumn>()
            + self.advisory_sort_items.capacity() * std::mem::size_of::<SortItem>()
            + self
                .partial_order_info
                .as_ref()
                .map_or(0, PartialOrderInfo::memory_usage)
    }
}

/// Go `SortItemsFromCols`.
pub fn sort_items_from_cols(columns: &[tidb_expr::column::Column], desc: bool) -> Vec<SortItem> {
    columns
        .iter()
        .cloned()
        .map(|column| SortItem::new(column, desc))
        .collect()
}

fn all_same_order(items: &[SortItem]) -> (bool, bool) {
    let Some(first) = items.first() else {
        return (true, false);
    };
    if items.iter().any(|item| item.desc != first.desc) {
        return (false, false);
    }
    (true, first.desc)
}

fn encode_bool(code: &mut Vec<u8>, value: bool) {
    tidb_codec::encode_int(code, i64::from(value));
}

fn encode_column_id(code: &mut Vec<u8>, unique_id: i64) {
    // Go `Column.HashCode`: column flag followed by mem-comparable UniqueID.
    code.push(1);
    tidb_codec::encode_int(code, unique_id);
}

fn encode_sort_items(code: &mut Vec<u8>, items: &[SortItem]) {
    for item in items {
        encode_column_id(code, item.col.unique_id);
        tidb_codec::encode_int(code, i64::from(item.desc) | i64::from(item.nulls_high) << 1);
    }
}

/// Go `funcdep.FDSet`, which [`need_enforce_exchanger`] reads.
pub use tidb_funcdep::FdSet;

/// Go `NeedEnforceExchanger`.
pub fn need_enforce_exchanger(
    current_type: MppPartitionType,
    current_hash_cols: &[MppPartitionColumn],
    required: &PhysicalProperty,
    fd: Option<&tidb_funcdep::FdSet>,
) -> bool {
    match required.mpp_partition_tp {
        MppPartitionType::Any => false,
        MppPartitionType::Broadcast => true,
        MppPartitionType::SinglePartition => current_type != MppPartitionType::SinglePartition,
        MppPartitionType::Hash | MppPartitionType::Unknown(_) => {
            if current_type != MppPartitionType::Hash {
                return true;
            }
            if let Some(fd) = fd.filter(|_| !current_hash_cols.is_empty()) {
                return required.need_mpp_exchange_by_equivalence(current_hash_cols, fd);
            }
            required.mpp_partition_cols.len() != current_hash_cols.len()
                || required
                    .mpp_partition_cols
                    .iter()
                    .zip(current_hash_cols)
                    .any(|(left, right)| !left.equal(right))
        }
    }
}

impl std::fmt::Display for PhysicalProperty {
    /// `PhysicalProperty.String()`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let items: Vec<String> = self.sort_items.iter().map(ToString::to_string).collect();
        write!(
            f,
            "Prop{{cols: [{}], TaskTp: {}, expectedCount: {}}}",
            items.join(" "),
            self.task_tp.as_str(),
            self.expected_cnt
        )
    }
}

#[cfg(test)]
mod required_property_tests {
    use super::need_enforce_exchanger;
    use super::CteProducerStatus;
    use super::MppPartitionColumn;
    use super::MppPartitionType;
    use super::PartialOrderInfo;
    use super::PhysicalProperty;
    use super::SortItem;
    use super::TaskType;
    use tidb_funcdep::FdSet;
    use tidb_intset::FastIntSet;

    fn cols(values: &[i64]) -> FastIntSet {
        FastIntSet::new(values)
    }

    fn partition_cols(values: &[i64]) -> Vec<MppPartitionColumn> {
        values
            .iter()
            .map(|value| MppPartitionColumn::new(*value, 0))
            .collect()
    }

    fn tpch_q3_fd() -> FdSet {
        let mut fd = FdSet::new();
        fd.add_equivalence(cols(&[1, 10]), cols(&[1, 10]));
        fd.add_strict_functional_dependency(cols(&[1]), cols(&[2, 3, 4, 5, 6, 8]));
        fd.add_strict_functional_dependency(cols(&[]), cols(&[7]));
        fd.add_strict_functional_dependency(cols(&[9]), cols(&[10, 11, 12, 13, 14, 15, 16, 17]));
        fd.add_strict_functional_dependency(
            cols(&[10, 21]),
            cols(&[19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33]),
        );
        fd.add_equivalence(cols(&[9]), cols(&[18]));
        fd.add_equivalence(cols(&[1]), cols(&[10]));
        fd
    }

    fn fd_2_3_equivalent_to_4() -> FdSet {
        let mut fd = FdSet::new();
        fd.add_equivalence(cols(&[2]), cols(&[4]));
        fd.add_equivalence(cols(&[3]), cols(&[4]));
        fd
    }

    fn fd_2_equivalent_to_4_5() -> FdSet {
        let mut fd = FdSet::new();
        fd.add_equivalence(cols(&[2]), cols(&[4]));
        fd.add_equivalence(cols(&[2]), cols(&[5]));
        fd
    }

    /// Pinned Go `TestNeedEnforceExchangerWithHashByEquivalence`, all six rows.
    #[test]
    fn need_mpp_exchange_by_equivalence_six_case_fd_table() {
        let cases = [
            (tpch_q3_fd(), &[18, 13, 16][..], &[9][..], false),
            (tpch_q3_fd(), &[18, 13, 16][..], &[9, 13][..], false),
            (tpch_q3_fd(), &[18, 13, 16][..], &[9, 17][..], true),
            (tpch_q3_fd(), &[18, 13, 16][..], &[1, 17][..], true),
            (
                fd_2_3_equivalent_to_4(),
                &[1, 2, 3][..],
                &[1, 2, 4, 5][..],
                true,
            ),
            (fd_2_equivalent_to_4_5(), &[1, 2][..], &[1, 2, 5][..], false),
        ];

        for (fd, required, current, expected) in cases {
            let property = PhysicalProperty {
                mpp_partition_cols: partition_cols(required),
                ..PhysicalProperty::default()
            };
            assert_eq!(
                property.need_mpp_exchange_by_equivalence(&partition_cols(current), &fd),
                expected,
                "required={required:?} current={current:?}"
            );
        }
    }

    #[test]
    fn mpp_exchange_equivalence_obeys_collation_id_rule() {
        let property = PhysicalProperty {
            mpp_partition_cols: vec![MppPartitionColumn::new(1, -45)],
            ..PhysicalProperty::default()
        };
        let fd = FdSet::new();
        assert!(
            !property.need_mpp_exchange_by_equivalence(&[MppPartitionColumn::new(1, -45)], &fd,)
        );
        assert!(property.need_mpp_exchange_by_equivalence(&[MppPartitionColumn::new(1, -46)], &fd,));
        assert!(!property.need_mpp_exchange_by_equivalence(&[MppPartitionColumn::new(1, 45)], &fd,));
    }

    /// `AllSameOrder` answers `(true, false)` for the EMPTY property, which is
    /// what lets a parent with no order of its own still demand an ascending
    /// child order from a merge join.  Go: `if len(p.SortItems) == 0 { return
    /// true, false }`.
    #[test]
    fn an_empty_property_is_same_order_and_ascending() {
        let prop = PhysicalProperty::default();
        assert!(prop.is_sort_item_empty());
        assert!(!prop.need_keep_order());
        assert_eq!(prop.all_same_order(), (true, false));
        assert!(!prop.sort_desc_for_keep_order());
    }

    /// A mixed-direction property is NOT all-same-order, and the second
    /// answer is then meaningless -- Go returns the zero value for it.
    #[test]
    fn mixed_directions_are_not_all_same_order() {
        let prop = PhysicalProperty {
            sort_items: vec![SortItem::from_unique_id(1, false), SortItem::from_unique_id(2, true)],
            ..PhysicalProperty::default()
        };
        assert_eq!(prop.all_same_order(), (false, false));
        let desc = PhysicalProperty::new(TaskType::Root, &super::columns_with_unique_ids(&[1, 2]), true, f64::MAX, false);
        assert_eq!(desc.all_same_order(), (true, true));
        assert!(desc.sort_desc_for_keep_order());
    }

    /// `IsPrefix` compares column AND direction pairwise, and a longer
    /// property is never a prefix of a shorter one.
    #[test]
    fn is_prefix_compares_column_and_direction() {
        let short = PhysicalProperty::new(TaskType::Root, &super::columns_with_unique_ids(&[1]), false, f64::MAX, false);
        let long = PhysicalProperty::new(TaskType::Root, &super::columns_with_unique_ids(&[1, 2]), false, f64::MAX, false);
        assert!(short.is_prefix(&long));
        assert!(!long.is_prefix(&short));
        let flipped = PhysicalProperty::new(TaskType::Root, &super::columns_with_unique_ids(&[1, 2]), true, f64::MAX, false);
        assert!(!short.is_prefix(&flipped));
    }

    /// The printed form is Go's, so a property in a trace reads the same on
    /// both sides.
    #[test]
    fn printed_form_is_gos() {
        let prop = PhysicalProperty::new(TaskType::CopSingleRead, &super::columns_with_unique_ids(&[7]), true, 10.0, false);
        assert_eq!(
            prop.to_string(),
            "Prop{cols: [{Column#7 desc}], TaskTp: copSingleReadTask, expectedCount: 10}"
        );
    }

    #[test]
    fn essential_clone_preserves_cte_and_no_cop_but_not_enforcer_or_index_join() {
        let prop = PhysicalProperty {
            can_add_enforcer: true,
            mpp_partition_cols: vec![MppPartitionColumn::new(8, -45)],
            mpp_partition_tp: super::MppPartitionType::Hash,
            cte_producer_status: CteProducerStatus::AllCteCanMpp,
            no_cop_push_down: true,
            ..PhysicalProperty::default()
        };
        let cloned = prop.clone_essential_fields();
        assert_eq!(cloned.cte_producer_status, CteProducerStatus::AllCteCanMpp);
        assert!(cloned.no_cop_push_down);
        assert!(!cloned.can_add_enforcer);
        assert!(cloned.index_join_prop.is_none());
        assert_eq!(cloned.mpp_partition_cols, prop.mpp_partition_cols);
        assert_eq!(cloned.mpp_partition_tp, prop.mpp_partition_tp);
    }

    #[test]
    fn partial_order_is_prioritized_for_keep_order() {
        let prop = PhysicalProperty {
            sort_items: vec![SortItem::from_unique_id(1, false)],
            partial_order_info: Some(PartialOrderInfo {
                sort_items: vec![SortItem::from_unique_id(2, true)],
            }),
            ..PhysicalProperty::default()
        };
        assert!(prop.need_keep_order());
        assert!(prop.sort_desc_for_keep_order());
        assert_eq!(prop.get_sort_items_for_keep_order()[0].col.unique_id, 2);
        assert!(prop.clone_essential_fields().partial_order_info.is_some());
    }

    #[test]
    fn exchanger_enforcement_matches_source_switch() {
        let hash = MppPartitionColumn::new(1, 0);
        let mut required = PhysicalProperty::default();
        assert!(!need_enforce_exchanger(
            MppPartitionType::Any,
            &[],
            &required,
            None
        ));
        required.mpp_partition_tp = MppPartitionType::Broadcast;
        assert!(need_enforce_exchanger(
            MppPartitionType::Broadcast,
            &[],
            &required,
            None
        ));
        required.mpp_partition_tp = MppPartitionType::SinglePartition;
        assert!(!need_enforce_exchanger(
            MppPartitionType::SinglePartition,
            &[],
            &required,
            None
        ));
        required.mpp_partition_tp = MppPartitionType::Hash;
        required.mpp_partition_cols = vec![hash.clone()];
        assert!(!need_enforce_exchanger(
            MppPartitionType::Hash,
            &[hash],
            &required,
            None
        ));
        assert!(need_enforce_exchanger(
            MppPartitionType::Broadcast,
            &[],
            &required,
            None
        ));
    }

    #[test]
    fn hash_identity_includes_source_hashed_fields() {
        let base = PhysicalProperty::default();
        let base_hash = base.hash_code();
        for changed in [
            PhysicalProperty {
                can_add_enforcer: true,
                ..base.clone()
            },
            PhysicalProperty {
                no_cop_push_down: true,
                ..base.clone()
            },
            PhysicalProperty {
                advisory_sort_items: vec![SortItem::from_unique_id(1, false)],
                ..base.clone()
            },
            PhysicalProperty {
                partial_order_info: Some(PartialOrderInfo::default()),
                ..base.clone()
            },
        ] {
            assert_ne!(changed.hash_code(), base_hash);
        }
    }
}

#[cfg(test)]
mod skip_scan_info_tests {
    use super::*;

    fn column(unique_id: i64) -> tidb_expr::column::Column {
        let mut column = tidb_expr::column::Column::default();
        column.unique_id = unique_id;
        column
    }

    /// Go `TestSkipScanCandidateProperties`' property half (5d9691285f3):
    /// `CloneEssentialFields` drops the request, and the hash code tells
    /// requests apart by grouping key, its order and direction, and target.
    #[test]
    fn skip_scan_info_is_opt_in_and_keys_the_property() {
        let normal = PhysicalProperty {
            task_tp: TaskType::CopSingleRead,
            sort_items: vec![SortItem::new(column(1), false)],
            ..PhysicalProperty::default()
        };
        let mut strict = normal.clone_essential_fields();
        strict.skip_scan_info = Some(Box::new(SkipScanInfo { target_col: None }));
        let ordinary_clone = strict.clone_essential_fields();
        assert!(ordinary_clone.skip_scan_info.is_none());
        assert_eq!(normal.hash_code(), ordinary_clone.hash_code());
        assert_ne!(strict.hash_code(), normal.hash_code());
        let mut other_group = strict.clone();
        other_group.sort_items = vec![SortItem::new(column(2), false)];
        assert_ne!(strict.hash_code(), other_group.hash_code());
        let mut two_column_prefix = strict.clone();
        two_column_prefix.sort_items = vec![SortItem::new(column(1), false), SortItem::new(column(2), false)];
        two_column_prefix.skip_scan_info = Some(Box::new(SkipScanInfo { target_col: Some(column(3)) }));
        let mut reversed_prefix = two_column_prefix.clone();
        reversed_prefix.sort_items.reverse();
        assert_ne!(two_column_prefix.hash_code(), reversed_prefix.hash_code());
        let mut with_target = strict.clone();
        with_target.skip_scan_info = Some(Box::new(SkipScanInfo { target_col: Some(column(2)) }));
        let mut other_target = strict.clone();
        other_target.skip_scan_info = Some(Box::new(SkipScanInfo { target_col: Some(column(3)) }));
        assert_ne!(strict.hash_code(), with_target.hash_code());
        assert_ne!(with_target.hash_code(), other_target.hash_code());
        let mut descending_target = with_target.clone();
        descending_target.sort_items = vec![SortItem::new(column(1), true)];
        assert_ne!(with_target.hash_code(), descending_target.hash_code());
    }
}
