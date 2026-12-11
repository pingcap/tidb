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

//! `pkg/meta/model/index.go`: persisted index metadata and its lookup,
//! prefix-coverage, partial-index, and columnar-index rules.

use std::sync::atomic::{AtomicBool, Ordering};

use serde::de::DeserializeSeed;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tidb_ast::{CiString, Expr, IndexType, IsTarget};
use tidb_datatype::{FieldType, FieldTypeCode};

use crate::column::{removing_origin_name, REMOVING_OBJ_PREFIX};
use crate::go_runtime::{GoNullClonePolicy, GoPointerAny, GoShared, GoSharedPointerSlice};
use crate::reorg::BackfillState;
use crate::schema_state::SchemaState;
use crate::serde_helpers::{
    go_json_field_matches, ignore_unknown, impl_go_json_deserialize, impl_go_json_merge_object,
    FatalSeed, NullNoopSeed, OptionBoxMergeSeed, OptionObjectSliceSeed, OptionSharedMergeSeed,
    SharedPointerSliceSeed, SharedStringSliceSeed, ValueMergeSeed,
};
use crate::table_info::TableInfo;
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_planner_cascades_base::Hasher;

/// Distance-metric values for a vector index (Go `DistanceMetric`, a string).
pub mod distance_metric {
    /// L2 (Euclidean) distance.
    pub const L2: &str = "L2";
    /// Cosine distance.
    pub const COSINE: &str = "COSINE";
    /// Inner-product distance.
    pub const INNER_PRODUCT: &str = "INNER_PRODUCT";
}

/// Go `ast.VecCosineDistance`, used by the bidirectional indexable-function
/// maps in `index.go`.
pub const VEC_COSINE_DISTANCE_FN: &str = "vec_cosine_distance";
/// Go `ast.VecL2Distance`, used by the bidirectional indexable-function maps
/// in `index.go`.
pub const VEC_L2_DISTANCE_FN: &str = "vec_l2_distance";

/// Go `IndexableFnNameToDistanceMetric`.
pub fn indexable_fn_name_to_distance_metric(name: &str) -> Option<&'static str> {
    match name {
        VEC_COSINE_DISTANCE_FN => Some(distance_metric::COSINE),
        VEC_L2_DISTANCE_FN => Some(distance_metric::L2),
        _ => None,
    }
}

/// Go `IndexableDistanceMetricToFnName`.
pub fn indexable_distance_metric_to_fn_name(metric: &str) -> Option<&'static str> {
    match metric {
        distance_metric::COSINE => Some(VEC_COSINE_DISTANCE_FN),
        distance_metric::L2 => Some(VEC_L2_DISTANCE_FN),
        _ => None,
    }
}

/// Go `changingIndexPrefix`: prefixes the temporary name of an index being
/// modified (mirrors the column changing prefix).
pub const CHANGING_INDEX_PREFIX: &str = "_Idx$_";

/// Go `GlobalIndexVersionLegacy`.
pub const GLOBAL_INDEX_VERSION_LEGACY: u8 = 0;
/// Go `GlobalIndexVersionV1`.
pub const GLOBAL_INDEX_VERSION_V1: u8 = 1;
/// Go `GlobalIndexVersionV2`.
pub const GLOBAL_INDEX_VERSION_V2: u8 = 2;

/// Go `globalIndexV1Supported`. Go's `init` sets it on the NextGen kernel,
/// which has no older TiDB to stay compatible with; classic TiDB detects it
/// when DDL starts.
static GLOBAL_INDEX_V1_SUPPORTED: AtomicBool =
    AtomicBool::new(tidb_config_kerneltype::is_next_gen());

/// Go `SetGlobalIndexV1Supported`.
pub fn set_global_index_v_1_supported(supported: bool) {
    GLOBAL_INDEX_V1_SUPPORTED.store(supported, Ordering::SeqCst);
}

/// Go `GetGlobalIndexV1Supported`.
pub fn get_global_index_v_1_supported() -> bool {
    GLOBAL_INDEX_V1_SUPPORTED.load(Ordering::SeqCst)
}

/// Go `GenUniqueChangingIndexName`: generates the first unused temporary
/// changing-index name, comparing the candidate case-insensitively.
pub fn gen_unique_changing_index_name(table: &TableInfo, index: &IndexInfo) -> String {
    crate::column::unique_changing_name(CHANGING_INDEX_PREFIX, &index.name, &table.indices, |idx| {
        &idx.name
    })
}

/// Full-text-parser-type values (Go `ast.FullTextParserType`, a string;
/// `FullTextAnalyzerType` is its alias).
pub mod full_text_parser_type {
    /// An invalid/unknown parser type.
    pub const INVALID: &str = "INVALID";
    /// The standard v1 parser, for English texts.
    pub const STANDARD_V1: &str = "STANDARD_V1";
    /// The multilingual v1 parser.
    pub const MULTILINGUAL_V1: &str = "MULTILINGUAL_V1";
    /// Go `FullTextParserTypeNgramV1` (dcce6845eaa).
    pub const NGRAM_V1: &str = "NGRAM_V1";
    /// Go `FullTextParserTypeExactV1`: the whole input as one exact token.
    pub const EXACT_VALUE_V1: &str = "EXACT_VALUE_V1";
    /// Go `FullTextParserTypePathHierarchyV1`: delimiter-separated path
    /// prefixes.
    pub const PATH_HIERARCHY_V1: &str = "PATH_HIERARCHY_V1";
}

/// Go `DefaultFullTextNgramMinGram`.
pub const DEFAULT_FULL_TEXT_NGRAM_MIN_GRAM: u64 = 3;
/// Go `DefaultFullTextNgramMaxGram`.
pub const DEFAULT_FULL_TEXT_NGRAM_MAX_GRAM: u64 = 3;
/// Go `DefaultFullTextNgramLowerCase`.
pub const DEFAULT_FULL_TEXT_NGRAM_LOWER_CASE: bool = true;
/// Go `DefaultFullTextPathHierarchyDelimiter`.
pub const DEFAULT_FULL_TEXT_PATH_HIERARCHY_DELIMITER: &str = "/";

/// Go `FullTextNgramGranularity` values.
pub mod full_text_ngram_granularity {
    /// Go `FullTextNgramGranularityWord`: tokenizes by word before
    /// generating ngrams.
    pub const WORD: &str = "WORD";
    /// Go `FullTextNgramGranularityChar`: ngrams on character windows.
    pub const CHAR: &str = "CHAR";
}

/// Go `DefaultFullTextNgramGranularity`.
pub const DEFAULT_FULL_TEXT_NGRAM_GRANULARITY: &str = full_text_ngram_granularity::WORD;

/// Go `GetFullTextNgramGranularityBySQLName`.
pub fn get_full_text_ngram_granularity_by_sql_name(name: &str) -> Option<&'static str> {
    match tidb_mysql::to_uppercase(name).as_str() {
        full_text_ngram_granularity::WORD => Some(full_text_ngram_granularity::WORD),
        full_text_ngram_granularity::CHAR => Some(full_text_ngram_granularity::CHAR),
        _ => None,
    }
}

/// Go `FullTextParserType.SQLName`: the SQL keyword for a parser type,
/// without any version or internal suffix.
pub fn full_text_parser_sql_name(parser_type: &str) -> &'static str {
    match parser_type {
        full_text_parser_type::STANDARD_V1 => "STANDARD",
        full_text_parser_type::MULTILINGUAL_V1 => "MULTILINGUAL",
        full_text_parser_type::NGRAM_V1 => "NGRAM",
        full_text_parser_type::EXACT_VALUE_V1 => "EXACT",
        full_text_parser_type::PATH_HIERARCHY_V1 => "PATH_HIERARCHY",
        _ => "INVALID",
    }
}

/// Go `GetFullTextParserTypeBySQLName`: the parser type for a SQL keyword
/// (case-insensitive; unknown -> `INVALID`).
pub fn get_full_text_parser_type_by_sql_name(name: &str) -> &'static str {
    match tidb_mysql::to_uppercase(name).as_str() {
        "STANDARD" => full_text_parser_type::STANDARD_V1,
        "MULTILINGUAL" => full_text_parser_type::MULTILINGUAL_V1,
        "NGRAM" => full_text_parser_type::NGRAM_V1,
        "EXACT" => full_text_parser_type::EXACT_VALUE_V1,
        "PATH_HIERARCHY" => full_text_parser_type::PATH_HIERARCHY_V1,
        _ => full_text_parser_type::INVALID,
    }
}

/// Go `GetFullTextParserTypeByName`: a SQL keyword, or a stored parser type
/// name (case-insensitive).
pub fn get_full_text_parser_type_by_name(name: &str) -> &'static str {
    let parser_type = get_full_text_parser_type_by_sql_name(name);
    if parser_type != full_text_parser_type::INVALID {
        return parser_type;
    }
    match tidb_mysql::to_uppercase(name).as_str() {
        full_text_parser_type::STANDARD_V1 => full_text_parser_type::STANDARD_V1,
        full_text_parser_type::MULTILINGUAL_V1 => full_text_parser_type::MULTILINGUAL_V1,
        full_text_parser_type::NGRAM_V1 => full_text_parser_type::NGRAM_V1,
        full_text_parser_type::EXACT_VALUE_V1 => full_text_parser_type::EXACT_VALUE_V1,
        full_text_parser_type::PATH_HIERARCHY_V1 => full_text_parser_type::PATH_HIERARCHY_V1,
        _ => full_text_parser_type::INVALID,
    }
}

/// Go `n == 0` for the `omitempty` check on a `uint8` field.
fn is_zero_u8(value: &u8) -> bool {
    *value == 0
}

/// Go `ast.IndexType` is an `int`, so `encoding/json` writes it as a number and
/// accepts any number back. `IndexType` lives in `tidb-ast` without serde
/// impls, so the conversion is applied per field. It carries the raw integer
/// through: Go's declaration warns the value "may come from a previous version
/// persisted in TableInfo", and folding an unnamed value to `INVALID` would
/// rewrite another version's index type to 0 on the first write here.
fn serialize_index_type<S: Serializer>(tp: &IndexType, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_i64(tp.0)
}

struct IndexTypeSeed<'a>(&'a mut IndexType);

impl<'de> DeserializeSeed<'de> for IndexTypeSeed<'_> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        if let Some(value) = Option::<i64>::deserialize(deserializer)? {
            *self.0 = IndexType(value);
        }
        Ok(())
    }
}

/// Go `BackfillState` is a `byte`, so `encoding/json` writes it as a number.
fn serialize_backfill_state<S: Serializer>(
    state: &BackfillState,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u8(state.0)
}

/// Go `ColumnarIndexType` (a `uint8`): the kind of columnar index.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ColumnarIndexType(pub u8);

impl ColumnarIndexType {
    /// Not a columnar index (Go `ColumnarIndexTypeNA`, the zero value).
    pub const NA: ColumnarIndexType = ColumnarIndexType(0);
    /// An inverted index (Go `ColumnarIndexTypeInverted`).
    pub const INVERTED: ColumnarIndexType = ColumnarIndexType(1);
    /// A vector index (Go `ColumnarIndexTypeVector`).
    pub const VECTOR: ColumnarIndexType = ColumnarIndexType(2);
    /// A full-text index (Go `ColumnarIndexTypeFulltext`).
    pub const FULLTEXT: ColumnarIndexType = ColumnarIndexType(3);

    /// Go `ColumnarIndexType.SQLName`.
    pub fn sql_name(self) -> &'static str {
        match self {
            ColumnarIndexType::VECTOR => "vector index",
            ColumnarIndexType::INVERTED => "inverted index",
            ColumnarIndexType::FULLTEXT => "fulltext index",
            _ => "columnar index",
        }
    }
}

/// Go `RegionSplitPolicy`: a table's region-split policy (defined in
/// `index.go`, referenced by `TableInfo.TableSplitPolicy`).
#[derive(Clone, Debug, Default, Serialize)]
pub struct RegionSplitPolicy {
    /// The lower-bound split points.
    #[serde(rename = "lower", default)]
    pub lower: GoSharedSlice<String>,
    /// The upper-bound split points.
    #[serde(rename = "upper", default)]
    pub upper: GoSharedSlice<String>,
    /// The number of regions.
    #[serde(rename = "regions", default)]
    pub regions: i64,
    /// Go `TimeZone` (fa3d56e6c65): the session time zone that defined this
    /// policy, in which temporal bounds are interpreted when it is applied;
    /// empty for a policy stored before the zone was persisted.
    #[serde(
        rename = "time_zone",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub time_zone: String,
}

impl_go_json_merge_object!(RegionSplitPolicy, destination, map, key, {
    if go_json_field_matches(&key, "lower") {
        map.next_value_seed(SharedStringSliceSeed(&mut destination.lower))?;
    } else if go_json_field_matches(&key, "upper") {
        map.next_value_seed(SharedStringSliceSeed(&mut destination.upper))?;
    } else if go_json_field_matches(&key, "regions") {
        map.next_value_seed(NullNoopSeed(&mut destination.regions))?;
    } else if go_json_field_matches(&key, "time_zone") {
        map.next_value_seed(NullNoopSeed(&mut destination.time_zone))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(RegionSplitPolicy);

impl RegionSplitPolicy {
    /// Go's named `(*RegionSplitPolicy).Clone` method. Ordinary Rust `Clone`
    /// above is the shallow Go struct/header copy used by containers/codecs.
    #[must_use]
    pub fn clone_like_go(&self) -> Self {
        fn clone_bound(values: &GoSharedSlice<String>) -> GoSharedSlice<String> {
            if values.is_empty() {
                return values.clone();
            }
            // Go source uses make(len)+copy, so cap is exactly len.
            GoSharedSlice::from_vec_with_capacity(values.snapshot(), values.len())
        }

        Self {
            lower: clone_bound(&self.lower),
            upper: clone_bound(&self.upper),
            regions: self.regions,
            time_zone: self.time_zone.clone(),
        }
    }

    /// Nil-receiver-capable Go `(*RegionSplitPolicy).Clone` boundary. Unlike
    /// the table and partition clone methods, this source method returns nil
    /// when its receiver is nil.
    #[must_use]
    pub fn clone_pointer(policy: Option<&Self>) -> Option<GoShared<Self>> {
        policy.map(|value| GoShared::new(value.clone_like_go()))
    }
}

/// Go `IndexColumn`: one column referenced by an index.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct IndexColumn {
    /// The index column name.
    #[serde(rename = "name", default)]
    pub name: CiString,
    /// The column's offset in `TableInfo.Columns`.
    #[serde(rename = "offset", default)]
    pub offset: i64,
    /// The prefix length (`UnspecifiedLength` when not a prefix index).
    #[serde(rename = "length", default)]
    pub length: i64,
    /// Whether the column uses the changing type.
    #[serde(
        rename = "using_changing_type",
        default,
        skip_serializing_if = "crate::serde_helpers::is_false"
    )]
    pub use_changing_type: bool,
}

impl_go_json_merge_object!(IndexColumn, destination, map, key, {
    if go_json_field_matches(&key, "name") {
        map.next_value_seed(FatalSeed(ValueMergeSeed(&mut destination.name)))?;
    } else if go_json_field_matches(&key, "offset") {
        map.next_value_seed(NullNoopSeed(&mut destination.offset))?;
    } else if go_json_field_matches(&key, "length") {
        map.next_value_seed(NullNoopSeed(&mut destination.length))?;
    } else if go_json_field_matches(&key, "using_changing_type") {
        map.next_value_seed(NullNoopSeed(&mut destination.use_changing_type))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(IndexColumn);

/// Go `VectorIndexKindHNSW`.
pub const VECTOR_INDEX_KIND_HNSW: &str = "HNSW";

/// Go `VectorIndexInfo`: a vector index's parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct VectorIndexInfo {
    /// Go `Kind`: the kind of vector index; only [`VECTOR_INDEX_KIND_HNSW`]
    /// is supported.
    #[serde(rename = "kind", default)]
    pub kind: String,
    /// The vector dimension.
    #[serde(rename = "dimension", default)]
    pub dimension: u64,
    /// The distance metric (see [`distance_metric`]).
    #[serde(rename = "distance_metric", default)]
    pub distance_metric: String,
}

impl_go_json_merge_object!(VectorIndexInfo, destination, map, key, {
    if go_json_field_matches(&key, "kind") {
        map.next_value_seed(NullNoopSeed(&mut destination.kind))?;
    } else if go_json_field_matches(&key, "dimension") {
        map.next_value_seed(NullNoopSeed(&mut destination.dimension))?;
    } else if go_json_field_matches(&key, "distance_metric") {
        map.next_value_seed(NullNoopSeed(&mut destination.distance_metric))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(VectorIndexInfo);

/// Go `InvertedIndexInfo`: an inverted index's parameters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct InvertedIndexInfo {
    /// The indexed column ID.
    #[serde(rename = "column_id", default)]
    pub column_id: i64,
    /// Whether the column is signed.
    #[serde(rename = "is_signed", default)]
    pub is_signed: bool,
    /// The column's byte size.
    #[serde(rename = "type_size", default)]
    pub type_size: u8,
}

impl_go_json_merge_object!(InvertedIndexInfo, destination, map, key, {
    if go_json_field_matches(&key, "column_id") {
        map.next_value_seed(NullNoopSeed(&mut destination.column_id))?;
    } else if go_json_field_matches(&key, "is_signed") {
        map.next_value_seed(NullNoopSeed(&mut destination.is_signed))?;
    } else if go_json_field_matches(&key, "type_size") {
        map.next_value_seed(NullNoopSeed(&mut destination.type_size))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(InvertedIndexInfo);

/// Go `FieldTypeToInvertedIndexInfo`: returns the fixed-width physical
/// representation used by an inverted index, or `None` for unsupported
/// source types.
pub fn field_type_to_inverted_index_info(
    field_type: &FieldType,
    column_id: i64,
) -> Option<InvertedIndexInfo> {
    let (type_size, is_signed) = match field_type.code() {
        FieldTypeCode::Tiny => (1, !field_type.is_unsigned()),
        FieldTypeCode::Short => (2, !field_type.is_unsigned()),
        FieldTypeCode::Int24 | FieldTypeCode::Long => (4, !field_type.is_unsigned()),
        FieldTypeCode::LongLong => (8, !field_type.is_unsigned()),
        FieldTypeCode::Year | FieldTypeCode::Enum => (2, false),
        FieldTypeCode::Set
        | FieldTypeCode::Datetime
        | FieldTypeCode::Date
        | FieldTypeCode::Timestamp => (8, false),
        FieldTypeCode::Duration => (8, true),
        _ => return None,
    };
    Some(InvertedIndexInfo {
        column_id,
        is_signed,
        type_size,
    })
}

/// Go `ast.FullTextIndexInfo` (dcce6845eaa): a full-text index's analyzer
/// metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FullTextIndexInfo {
    /// Go `ParserType`: the legacy parser metadata for indexes that have one
    /// parser shared by all indexed columns (see [`full_text_parser_type`]).
    #[serde(
        rename = "parser_type",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub parser_type: String,
    /// Go `IndexFields`: the canonical analyzer metadata. Entries preserve
    /// the SQL column declaration order and, within each column, the parser
    /// declaration order. Each array position is a Tantivy field ID.
    #[serde(
        rename = "index_fields",
        default,
        skip_serializing_if = "option_vec_is_empty"
    )]
    pub index_fields: Option<Vec<FullTextIndexFieldInfo>>,
}

fn option_vec_is_empty<T>(value: &Option<Vec<T>>) -> bool {
    value.as_ref().is_none_or(Vec::is_empty)
}

impl_go_json_merge_object!(FullTextIndexInfo, destination, map, key, {
    if go_json_field_matches(&key, "parser_type") {
        map.next_value_seed(NullNoopSeed(&mut destination.parser_type))?;
    } else if go_json_field_matches(&key, "index_fields") {
        map.next_value_seed(OptionObjectSliceSeed(&mut destination.index_fields))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(FullTextIndexInfo);

/// Go `ast.FullTextIndexFieldInfo`: one analyzer field of a column.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FullTextIndexFieldInfo {
    /// Go `ColumnID`.
    #[serde(rename = "column_id", default)]
    pub column_id: i64,
    /// Go `IndexFieldOption`.
    #[serde(rename = "index_field_option", default)]
    pub index_field_option: FullTextIndexFieldOption,
}

impl_go_json_merge_object!(FullTextIndexFieldInfo, destination, map, key, {
    if go_json_field_matches(&key, "column_id") {
        map.next_value_seed(NullNoopSeed(&mut destination.column_id))?;
    } else if go_json_field_matches(&key, "index_field_option") {
        map.next_value_seed(ValueMergeSeed(&mut destination.index_field_option))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(FullTextIndexFieldInfo);

/// Go `ast.FullTextIndexFieldOption`: how one full-text index field is built.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FullTextIndexFieldOption {
    /// Go `AnalyzerType` (see [`full_text_parser_type`]).
    #[serde(rename = "analyzer_type", default)]
    pub analyzer_type: String,
    /// Go `EnableBM25`.
    #[serde(rename = "enable_bm25", default)]
    pub enable_bm25: bool,
    /// Go `Ngram`.
    #[serde(rename = "ngram", default, skip_serializing_if = "Option::is_none")]
    pub ngram: Option<Box<FullTextNgramOption>>,
    /// Go `PathHierarchy`.
    #[serde(
        rename = "path_hierarchy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub path_hierarchy: Option<Box<FullTextPathHierarchyOption>>,
}

impl_go_json_merge_object!(FullTextIndexFieldOption, destination, map, key, {
    if go_json_field_matches(&key, "analyzer_type") {
        map.next_value_seed(NullNoopSeed(&mut destination.analyzer_type))?;
    } else if go_json_field_matches(&key, "enable_bm25") {
        map.next_value_seed(NullNoopSeed(&mut destination.enable_bm25))?;
    } else if go_json_field_matches(&key, "ngram") {
        map.next_value_seed(OptionBoxMergeSeed(&mut destination.ngram))?;
    } else if go_json_field_matches(&key, "path_hierarchy") {
        map.next_value_seed(OptionBoxMergeSeed(&mut destination.path_hierarchy))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(FullTextIndexFieldOption);

/// Go `ast.FullTextNgramOption`: the typed parameter set for an NGRAM
/// analyzer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FullTextNgramOption {
    /// Go `MinGram`.
    #[serde(rename = "min_gram", default)]
    pub min_gram: u64,
    /// Go `MaxGram`.
    #[serde(rename = "max_gram", default)]
    pub max_gram: u64,
    /// Go `Granularity` (see [`full_text_ngram_granularity`]).
    #[serde(rename = "granularity", default)]
    pub granularity: String,
    /// Go `LowerCase`.
    #[serde(rename = "lower_case", default)]
    pub lower_case: bool,
}

impl_go_json_merge_object!(FullTextNgramOption, destination, map, key, {
    if go_json_field_matches(&key, "min_gram") {
        map.next_value_seed(NullNoopSeed(&mut destination.min_gram))?;
    } else if go_json_field_matches(&key, "max_gram") {
        map.next_value_seed(NullNoopSeed(&mut destination.max_gram))?;
    } else if go_json_field_matches(&key, "granularity") {
        map.next_value_seed(NullNoopSeed(&mut destination.granularity))?;
    } else if go_json_field_matches(&key, "lower_case") {
        map.next_value_seed(NullNoopSeed(&mut destination.lower_case))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(FullTextNgramOption);

/// Go `ast.FullTextPathHierarchyOption`: the parameter set for a
/// path-hierarchy analyzer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FullTextPathHierarchyOption {
    /// Go `Delimiter`.
    #[serde(rename = "delimiter", default)]
    pub delimiter: String,
}

impl_go_json_merge_object!(FullTextPathHierarchyOption, destination, map, key, {
    if go_json_field_matches(&key, "delimiter") {
        map.next_value_seed(NullNoopSeed(&mut destination.delimiter))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(FullTextPathHierarchyOption);

impl FullTextIndexInfo {
    /// Go `PrimaryIndexFieldForColumn`: the first index field for a column.
    /// Legacy metadata synthesizes one from the shared parser.
    #[must_use]
    pub fn primary_index_field_for_column(&self, column_id: i64) -> Option<FullTextIndexFieldInfo> {
        if let Some(fields) = self
            .index_fields
            .as_ref()
            .filter(|fields| !fields.is_empty())
        {
            return fields
                .iter()
                .find(|field| field.column_id == column_id)
                .cloned();
        }
        if self.parser_type.is_empty() || self.parser_type == full_text_parser_type::INVALID {
            return None;
        }
        Some(FullTextIndexFieldInfo {
            column_id,
            index_field_option: FullTextIndexFieldOption {
                analyzer_type: self.parser_type.clone(),
                enable_bm25: true,
                ..FullTextIndexFieldOption::default()
            },
        })
    }

    /// Go `IndexFieldsForColumn`: all index fields for a column in analyzer
    /// order. Legacy metadata is expanded into one synthetic field.
    #[must_use]
    pub fn index_fields_for_column(&self, column_id: i64) -> Vec<FullTextIndexFieldInfo> {
        match self
            .index_fields
            .as_ref()
            .filter(|fields| !fields.is_empty())
        {
            None => self
                .primary_index_field_for_column(column_id)
                .into_iter()
                .collect(),
            Some(fields) => fields
                .iter()
                .filter(|field| field.column_id == column_id)
                .cloned()
                .collect(),
        }
    }

    /// Go `HasAnalyzerTypeForColumn`.
    #[must_use]
    pub fn has_analyzer_type_for_column(&self, column_id: i64, analyzer: &str) -> bool {
        self.index_fields_for_column(column_id)
            .iter()
            .any(|field| field.index_field_option.analyzer_type == analyzer)
    }

    /// Go `AnalyzerTypeForColumn`: the primary analyzer type for a column.
    #[must_use]
    pub fn analyzer_type_for_column(&self, column_id: i64) -> String {
        self.primary_index_field_for_column(column_id).map_or_else(
            || full_text_parser_type::INVALID.to_owned(),
            |field| field.index_field_option.analyzer_type,
        )
    }
}

/// Go `IndexInfo`: metadata describing a table index.
#[derive(Clone, Debug, Default, Serialize)]
pub struct IndexInfo {
    /// The index ID.
    #[serde(rename = "id", default)]
    pub id: i64,
    /// The index name.
    #[serde(rename = "idx_name", default)]
    pub name: CiString,
    /// The table name.
    #[serde(rename = "tbl_name", default)]
    pub table: CiString,
    /// The index columns.
    #[serde(rename = "idx_cols", default)]
    pub columns: GoSharedPointerSlice<IndexColumn>,
    /// The online-DDL state.
    #[serde(rename = "state", default)]
    pub state: SchemaState,
    /// The backfill-merge state.
    #[serde(
        rename = "backfill_state",
        default,
        serialize_with = "serialize_backfill_state"
    )]
    pub backfill_state: BackfillState,
    /// The index comment.
    #[serde(rename = "comment", default)]
    pub comment: String,
    /// The index type (Btree/Hash/...).
    #[serde(
        rename = "index_type",
        default,
        serialize_with = "serialize_index_type"
    )]
    pub tp: IndexType,
    /// Whether the index is unique.
    #[serde(rename = "is_unique", default)]
    pub unique: bool,
    /// Whether the index is the primary key.
    #[serde(rename = "is_primary", default)]
    pub primary: bool,
    /// Whether the index is invisible.
    #[serde(rename = "is_invisible", default)]
    pub invisible: bool,
    /// Whether the index is global.
    #[serde(rename = "is_global", default)]
    pub global: bool,
    /// Whether the index is multi-valued.
    #[serde(rename = "mv_index", default)]
    pub mv_index: bool,
    /// Vector-index parameters, if any.
    #[serde(rename = "vector_index", default)]
    pub vector_info: Option<GoShared<VectorIndexInfo>>,
    /// Inverted-index parameters, if any.
    #[serde(rename = "inverted_index", default)]
    pub inverted_info: Option<GoShared<InvertedIndexInfo>>,
    /// Full-text-index parameters, if any.
    #[serde(rename = "full_text_index", default)]
    pub full_text_info: Option<GoShared<FullTextIndexInfo>>,
    /// The partial-index condition expression string.
    #[serde(rename = "condition_expr_string", default)]
    pub condition_expr_string: String,
    /// The columns the index affects.
    #[serde(
        rename = "affect_column",
        default,
        skip_serializing_if = "GoSharedPointerSlice::is_empty"
    )]
    pub affect_column: GoSharedPointerSlice<IndexColumn>,
    /// The global-index version.
    #[serde(
        rename = "global_index_version",
        default,
        skip_serializing_if = "is_zero_u8"
    )]
    pub global_index_version: u8,
    /// The persistent region-split policy.
    #[serde(
        rename = "region_split_policy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub region_split_policy: Option<GoShared<RegionSplitPolicy>>,
}

impl IndexInfo {
    /// Go `IndexInfo.Clone`: the column pointer slices and region policy are
    /// copied deeply, while vector/inverted/full-text pointers remain shared.
    /// A nil Columns header becomes an allocated-empty slice; AffectColumn
    /// remains nil when the source header is nil. Nil elements panic when the
    /// source invokes `IndexColumn.Clone`.
    #[must_use]
    pub fn clone_like_go(&self) -> Self {
        let columns = self
            .columns
            .map_clone_with(GoNullClonePolicy::Panic, Clone::clone);
        let affect_column = if self.affect_column.is_allocated() {
            self.affect_column
                .map_clone_with(GoNullClonePolicy::Panic, Clone::clone)
        } else {
            GoSharedPointerSlice::default()
        };
        Self {
            id: self.id,
            name: self.name.clone(),
            table: self.table.clone(),
            columns,
            state: self.state,
            backfill_state: self.backfill_state,
            comment: self.comment.clone(),
            tp: self.tp,
            unique: self.unique,
            primary: self.primary,
            invisible: self.invisible,
            global: self.global,
            mv_index: self.mv_index,
            vector_info: self.vector_info.clone(),
            inverted_info: self.inverted_info.clone(),
            full_text_info: self.full_text_info.clone(),
            condition_expr_string: self.condition_expr_string.clone(),
            affect_column,
            global_index_version: self.global_index_version,
            region_split_policy: self.region_split_policy.as_ref().map(|policy| {
                let policy = policy.read();
                RegionSplitPolicy::clone_pointer(Some(&policy))
                    .expect("nonnull region split policy clone")
            }),
        }
    }
}

impl_go_json_merge_object!(IndexInfo, destination, map, key, {
    if go_json_field_matches(&key, "id") {
        map.next_value_seed(NullNoopSeed(&mut destination.id))?;
    } else if go_json_field_matches(&key, "idx_name") {
        map.next_value_seed(FatalSeed(ValueMergeSeed(&mut destination.name)))?;
    } else if go_json_field_matches(&key, "tbl_name") {
        map.next_value_seed(FatalSeed(ValueMergeSeed(&mut destination.table)))?;
    } else if go_json_field_matches(&key, "idx_cols") {
        map.next_value_seed(SharedPointerSliceSeed(&mut destination.columns))?;
    } else if go_json_field_matches(&key, "state") {
        map.next_value_seed(NullNoopSeed(&mut destination.state))?;
    } else if go_json_field_matches(&key, "backfill_state") {
        map.next_value_seed(NullNoopSeed(&mut destination.backfill_state))?;
    } else if go_json_field_matches(&key, "comment") {
        map.next_value_seed(NullNoopSeed(&mut destination.comment))?;
    } else if go_json_field_matches(&key, "index_type") {
        map.next_value_seed(IndexTypeSeed(&mut destination.tp))?;
    } else if go_json_field_matches(&key, "is_unique") {
        map.next_value_seed(NullNoopSeed(&mut destination.unique))?;
    } else if go_json_field_matches(&key, "is_primary") {
        map.next_value_seed(NullNoopSeed(&mut destination.primary))?;
    } else if go_json_field_matches(&key, "is_invisible") {
        map.next_value_seed(NullNoopSeed(&mut destination.invisible))?;
    } else if go_json_field_matches(&key, "is_global") {
        map.next_value_seed(NullNoopSeed(&mut destination.global))?;
    } else if go_json_field_matches(&key, "mv_index") {
        map.next_value_seed(NullNoopSeed(&mut destination.mv_index))?;
    } else if go_json_field_matches(&key, "vector_index") {
        map.next_value_seed(OptionSharedMergeSeed(&mut destination.vector_info))?;
    } else if go_json_field_matches(&key, "inverted_index") {
        map.next_value_seed(OptionSharedMergeSeed(&mut destination.inverted_info))?;
    } else if go_json_field_matches(&key, "full_text_index") {
        map.next_value_seed(OptionSharedMergeSeed(&mut destination.full_text_info))?;
    } else if go_json_field_matches(&key, "condition_expr_string") {
        map.next_value_seed(NullNoopSeed(&mut destination.condition_expr_string))?;
    } else if go_json_field_matches(&key, "affect_column") {
        map.next_value_seed(SharedPointerSliceSeed(&mut destination.affect_column))?;
    } else if go_json_field_matches(&key, "global_index_version") {
        map.next_value_seed(NullNoopSeed(&mut destination.global_index_version))?;
    } else if go_json_field_matches(&key, "region_split_policy") {
        map.next_value_seed(OptionSharedMergeSeed(&mut destination.region_split_policy))?;
    } else {
        ignore_unknown(&mut map)?;
    }
});

impl_go_json_deserialize!(IndexInfo);

impl IndexInfo {
    /// Nil-receiver-capable Go `IndexInfo.Clone` boundary.
    #[must_use]
    pub fn clone_pointer(index: Option<&Self>) -> Option<GoShared<Self>> {
        index.map(|value| GoShared::new(value.clone_like_go()))
    }

    /// Go `Hash64`/`Equals` use only the persisted index ID. Rust's standard
    /// equality follows that exact identity contract.
    #[must_use]
    pub fn equals_id(&self, other: &Self) -> bool {
        self.id == other.id
    }

    /// Exact Go `Equals(any)`, including wrong dynamic types and typed-nil
    /// pointer interfaces. `receiver` represents Go's possibly nil method
    /// receiver.
    #[must_use]
    pub fn equals(receiver: Option<&Self>, other: GoPointerAny<'_, Self>) -> bool {
        let GoPointerAny::Typed(other) = other else {
            return false;
        };
        match (receiver, other) {
            (None, None) => true,
            (Some(left), Some(right)) => left.id == right.id,
            _ => false,
        }
    }

    /// Go `Hash64`: hash the persisted index ID as one whole cascades
    /// `HashInt64` step.
    pub fn hash64<H: Hasher + ?Sized>(&self, state: &mut H) {
        state.hash_int64(self.id);
    }

    /// Nil-receiver-capable Go `Hash64` call boundary. A nil `*IndexInfo`
    /// panics when Go evaluates `index.ID`.
    pub fn hash64_pointer<H: Hasher + ?Sized>(index: Option<&Self>, state: &mut H) {
        index.expect("nil *IndexInfo").hash64(state);
    }

    /// Go `IsChanging`: whether this is a modify-index temporary index.
    pub fn is_changing(&self) -> bool {
        self.name.original().starts_with(CHANGING_INDEX_PREFIX)
    }

    /// Go `IsRemoving`: whether this is a removing (tombstone) index.
    pub fn is_removing(&self) -> bool {
        self.name.original().starts_with(REMOVING_OBJ_PREFIX)
    }

    /// Go `GetRemovingOriginName`: the original name of a removing index.
    pub fn get_removing_origin_name(&self) -> String {
        removing_origin_name(self.name.original())
    }

    /// Go `GetChangingOriginName`: the original name of a changing index
    /// (strips the index changing prefix and the trailing `_<n>`).
    pub fn get_changing_origin_name(&self) -> String {
        let idx_name = self
            .name
            .original()
            .strip_prefix(CHANGING_INDEX_PREFIX)
            .unwrap_or(self.name.original());
        match idx_name.rfind('_') {
            None => idx_name.to_owned(),
            Some(pos) => idx_name[..pos].to_owned(),
        }
    }

    /// Go `HasPrefixIndex`: whether any column uses a prefix length.
    pub fn has_prefix_index(&self) -> bool {
        // Go compares against types.UnspecifiedLength (-1).
        self.columns
            .iter_deref()
            .any(|column| column.read().length != -1)
    }

    /// Go `HasColumnInIndexColumns`: whether an index column resolves to the
    /// requested table-column ID. As in Go, an invalid offset is a metadata
    /// invariant violation and indexes the table slice directly.
    pub fn has_column_in_index_columns(&self, table: &TableInfo, column_id: i64) -> bool {
        self.columns.iter_deref().any(|column| {
            let offset = column.read().offset;
            table
                .columns
                .get(offset as usize)
                .expect("nil *ColumnInfo in TableInfo.Columns")
                .read()
                .id
                == column_id
        })
    }

    /// Go `FindColumnByName`: the index column named `name_l` (lower-cased).
    pub fn find_column_by_name(&self, name_l: &str) -> Option<GoShared<IndexColumn>> {
        self.columns
            .iter_deref()
            .find(|column| column.read().name.lowercase() == name_l)
    }

    /// Go `IsPublic`: whether the index is in the public state.
    pub fn is_public(&self) -> bool {
        self.state == SchemaState::PUBLIC
    }

    /// Go `IsColumnarIndex`: whether this is a vector/inverted/full-text index.
    pub fn is_columnar_index(&self) -> bool {
        self.vector_info.is_some() || self.inverted_info.is_some() || self.full_text_info.is_some()
    }

    /// Go `GetColumnarIndexType`: the columnar-index kind (or `NA`).
    pub fn get_columnar_index_type(&self) -> ColumnarIndexType {
        if self.vector_info.is_some() {
            ColumnarIndexType::VECTOR
        } else if self.inverted_info.is_some() {
            ColumnarIndexType::INVERTED
        } else if self.full_text_info.is_some() {
            ColumnarIndexType::FULLTEXT
        } else {
            ColumnarIndexType::NA
        }
    }

    /// Go `HasCondition`.
    pub fn has_condition(&self) -> bool {
        !self.condition_expr_string.is_empty()
    }

    /// Go `ConditionExpr`: parses the stored predicate as the sole field in a
    /// synthetic SELECT and returns that field expression.
    pub fn condition_expr(&self) -> Result<Expr, tidb_parser::ParseError> {
        crate::generated_expr::parse_expression(&self.condition_expr_string)
    }
}

/// Go `FindIndexByColumns`: first index whose leading columns cover `columns`.
pub fn find_index_by_columns(
    table: &TableInfo,
    indices: &GoSharedPointerSlice<IndexInfo>,
    columns: &[CiString],
) -> Option<GoShared<IndexInfo>> {
    indices
        .iter_deref()
        .find(|index| is_index_prefix_covered(table, &index.read(), columns))
}

/// Go `IsIndexPrefixCovered`.
pub fn is_index_prefix_covered(table: &TableInfo, index: &IndexInfo, columns: &[CiString]) -> bool {
    if index.columns.len() < columns.len() {
        return false;
    }
    columns.iter().enumerate().all(|(position, column)| {
        let index_column = index
            .columns
            .get(position)
            .expect("nil *IndexColumn in IndexInfo.Columns");
        let index_column = index_column.read();
        if column.lowercase() != index_column.name.lowercase()
            || index_column.offset >= table.columns.len() as i64
        {
            return false;
        }
        let table_column = table.columns.get(index_column.offset as usize);
        index_column.length == -1
            || index_column.length
                >= table_column
                    .expect("nil *ColumnInfo in TableInfo.Columns")
                    .read()
                    .get_flen()
    })
}

/// Go `FindIndexByColumnsForForeignKey`.
pub fn find_index_by_columns_for_foreign_key(
    table: &TableInfo,
    indices: &GoSharedPointerSlice<IndexInfo>,
    columns: &[CiString],
) -> Option<GoShared<IndexInfo>> {
    indices
        .iter_deref()
        .find(|index| is_index_prefix_covered_for_foreign_key(table, &index.read(), columns))
}

/// Go `IsIndexPrefixCoveredForForeignKey`.
pub fn is_index_prefix_covered_for_foreign_key(
    table: &TableInfo,
    index: &IndexInfo,
    columns: &[CiString],
) -> bool {
    is_index_prefix_covered(table, index, columns)
        && is_index_condition_covered_by_foreign_key_columns(index, columns)
}

fn is_index_condition_covered_by_foreign_key_columns(
    index: &IndexInfo,
    columns: &[CiString],
) -> bool {
    if !index.has_condition() {
        return true;
    }
    let Ok(Expr::Is { expr, target, not }) = index.condition_expr() else {
        return false;
    };
    if target != IsTarget::Null || !not {
        return false;
    }
    let Expr::Column(path) = *expr else {
        return false;
    };
    let Some(name) = path.last() else {
        return false;
    };
    columns
        .iter()
        .any(|column| tidb_mysql::to_lowercase(name) == column.lowercase())
}

/// Go `FindIndexInfoByID`.
pub fn find_index_info_by_id(
    indices: &GoSharedPointerSlice<IndexInfo>,
    id: i64,
) -> Option<GoShared<IndexInfo>> {
    indices.iter_deref().find(|index| index.read().id == id)
}

/// Go `FindIndexColumnByName`: the position and column matching `name_l`
/// (already lower-cased), or `None`.
pub fn find_index_column_by_name(
    index_cols: &GoSharedPointerSlice<IndexColumn>,
    name_l: &str,
) -> Option<(usize, GoShared<IndexColumn>)> {
    index_cols
        .iter_deref()
        .enumerate()
        .find(|(_, column)| column.read().name.lowercase() == name_l)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go's `ast.IndexType` is a plain `int`, and its declaration warns that a
    // value "may come from a previous version persisted in TableInfo. So you
    // must keep it compatible when modifying it." An `index_type` this build
    // has no constant for must therefore survive a decode/encode cycle byte
    // for byte, not become 0.
    #[test]
    fn unknown_index_type_survives_round_trip() {
        let go =
            r#"{"id":1,"idx_name":{"O":"i","L":"i"},"tbl_name":{"O":"t","L":"t"},"index_type":9}"#;
        let idx: IndexInfo = serde_json::from_str(go).unwrap();
        assert_eq!(idx.tp, IndexType(9));
        // Go `IndexType.String` returns "" for an unnamed value, so
        // SHOW CREATE TABLE omits the USING clause rather than inventing one.
        assert_eq!(idx.tp.sql(), "");

        let encoded = serde_json::to_string(&idx).unwrap();
        assert!(
            encoded.contains(r#""index_type":9"#),
            "index_type collapsed: {encoded}"
        );
        // Byte-identical on every further cycle: nothing about the value is
        // normalized away.
        let again: IndexInfo = serde_json::from_str(&encoded).unwrap();
        assert_eq!(serde_json::to_string(&again).unwrap(), encoded);
    }

    #[test]
    fn index_json_preserves_pointer_slice_and_merge_states() {
        assert!(RegionSplitPolicy::clone_pointer(None).is_none());
        use crate::serde_helpers::GoJsonMerge;

        let nil: IndexInfo = serde_json::from_str(r#"{"idx_cols":null}"#).unwrap();
        let empty: IndexInfo = serde_json::from_str(r#"{"idx_cols":[]}"#).unwrap();
        assert!(!nil.columns.is_allocated());
        assert!(empty.columns.is_allocated());
        assert_eq!(
            serde_json::to_value(nil).unwrap()["idx_cols"],
            serde_json::Value::Null
        );
        assert_eq!(
            serde_json::to_value(empty).unwrap()["idx_cols"],
            serde_json::json!([])
        );

        let nullable: IndexInfo =
            serde_json::from_str(r#"{"idx_cols":[null,{"offset":2}]}"#).unwrap();
        assert!(nullable.columns.get(0).is_none());
        assert_eq!(nullable.columns.get(1).unwrap().read().offset, 2);
        assert!(std::panic::catch_unwind(|| nullable.columns.iter_deref().next()).is_err());

        let mut index = IndexInfo {
            id: 7,
            tp: IndexType(9),
            vector_info: Some(GoShared::new(VectorIndexInfo {
                dimension: 3,
                distance_metric: "old".to_owned(),
                ..VectorIndexInfo::default()
            })),
            ..Default::default()
        };
        let mut decoder = serde_json::Deserializer::from_str(
            r#"{
                "id":null,
                "index_type":"bad",
                "VECTOR_INDEX":{"distance_metric":"later"},
                "COMMENT":"after-error",
                "idx_cols":[null]
            }"#,
        );
        assert!(index.go_json_merge(&mut decoder).is_err());
        assert_eq!(index.id, 7);
        assert_eq!(index.tp, IndexType(9));
        assert_eq!(index.vector_info.as_ref().unwrap().read().dimension, 3);
        assert_eq!(
            index.vector_info.as_ref().unwrap().read().distance_metric,
            "later"
        );
        assert_eq!(index.comment, "after-error");
        assert!(index.columns.get(0).is_none());

        let mut decoder = serde_json::Deserializer::from_str(
            r#"{"idx_cols":[],"IDX_COLS":null,"affect_column":[]}"#,
        );
        index.go_json_merge(&mut decoder).unwrap();
        assert!(!index.columns.is_allocated());
        assert!(index.affect_column.is_allocated());
        // `omitempty` suppresses both nil and allocated-empty pointer slices.
        assert!(serde_json::to_value(&index)
            .unwrap()
            .get("affect_column")
            .is_none());

        let region: RegionSplitPolicy =
            serde_json::from_str(r#"{"lower":null,"upper":[]}"#).unwrap();
        assert!(!region.lower.is_allocated());
        assert!(region.upper.is_allocated());
        // Go `TimeZone string `json:"time_zone,omitempty"`` (fa3d56e6c65):
        // decoded, cloned, and written only when set.
        assert!(serde_json::to_value(&region)
            .unwrap()
            .get("time_zone")
            .is_none());
        let zoned: RegionSplitPolicy =
            serde_json::from_str(r#"{"regions":4,"time_zone":"+08:00"}"#).unwrap();
        assert_eq!(zoned.clone_like_go().time_zone, "+08:00");
        assert_eq!(serde_json::to_value(&zoned).unwrap()["time_zone"], "+08:00");

        let allocated_empty = GoSharedSlice::<String>::from_vec_with_capacity(Vec::new(), 4);
        let empty_region = RegionSplitPolicy {
            lower: allocated_empty.clone(),
            ..Default::default()
        };
        let empty_clone = empty_region.clone_like_go();
        assert!(empty_clone.lower.backing_ptr_eq(&allocated_empty));
        assert_eq!(empty_clone.lower.capacity(), 4);

        let bound = GoSharedSlice::from_vec_with_capacity(vec!["a".to_owned()], 4);
        let bounded_region = RegionSplitPolicy {
            lower: bound.clone(),
            ..Default::default()
        };
        let bounded_clone = bounded_region.clone_like_go();
        assert!(!bounded_clone.lower.backing_ptr_eq(&bound));
        assert_eq!(bounded_clone.lower.capacity(), 1);
        bounded_clone.lower.set(0, "clone".to_owned());
        assert_eq!(bound.get(0), "a");

        let mut receiving = RegionSplitPolicy {
            lower: GoSharedSlice::from_vec_with_capacity(
                vec!["old".to_owned(), "tail".to_owned()],
                3,
            ),
            ..Default::default()
        };
        let receiving_alias = receiving.lower.clone();
        let mut decoder =
            serde_json::Deserializer::from_str(r#"{"lower":[null,7,"later"],"regions":4}"#);
        assert!(receiving.go_json_merge(&mut decoder).is_err());
        assert!(receiving.lower.backing_ptr_eq(&receiving_alias));
        assert_eq!(receiving.lower.len(), 3);
        assert_eq!(receiving.lower.get(0), "old");
        assert_eq!(receiving.lower.get(1), "tail");
        assert_eq!(receiving.lower.get(2), "later");
        assert_eq!(receiving.regions, 4);

        let mut decoder = serde_json::Deserializer::from_str(r#"{"lower":null}"#);
        receiving.go_json_merge(&mut decoder).unwrap();
        assert!(!receiving.lower.is_allocated());
        assert!(receiving_alias.is_allocated());

        index.name = CiString::new("OldIndex");
        index.table = CiString::new("OldTable");
        let mut decoder = serde_json::Deserializer::from_str(
            r#"{
                "idx_name":{"O":"First"},
                "IDX_NAME":{"L":"folded"},
                "tbl_name":{"L":"table-lower"}
            }"#,
        );
        index.go_json_merge(&mut decoder).unwrap();
        assert_eq!(index.name.original(), "First");
        assert_eq!(index.name.lowercase(), "folded");
        assert_eq!(index.table.original(), "OldTable");
        assert_eq!(index.table.lowercase(), "table-lower");

        let mut decoder = serde_json::Deserializer::from_str(
            r#"{"idx_name":"SingleIndex","tbl_name":"SingleTable","comment":"after"}"#,
        );
        index.go_json_merge(&mut decoder).unwrap();
        assert_eq!(index.name.original(), "SingleIndex");
        assert_eq!(index.name.lowercase(), "singleindex");
        assert_eq!(index.table.original(), "SingleTable");
        assert_eq!(index.table.lowercase(), "singletable");
        assert_eq!(index.comment, "after");

        index.name = serde_json::from_str(r#"{"O":"First","L":"folded"}"#).unwrap();
        let mut decoder = serde_json::Deserializer::from_str(
            r#"{"idx_name":{"O":1,"L":"partial"},"comment":"unreached"}"#,
        );
        assert!(index.go_json_merge(&mut decoder).is_err());
        assert_eq!(index.name.original(), "First");
        assert_eq!(index.name.lowercase(), "partial");
        assert_eq!(index.comment, "after");

        let mut index_column = IndexColumn {
            name: CiString::new("OldColumn"),
            ..Default::default()
        };
        let mut decoder = serde_json::Deserializer::from_str(
            r#"{"name":{"O":"NewColumn"},"NAME":{"L":"new-column"}}"#,
        );
        index_column.go_json_merge(&mut decoder).unwrap();
        assert_eq!(index_column.name.original(), "NewColumn");
        assert_eq!(index_column.name.lowercase(), "new-column");
    }

    #[test]
    fn index_clone_preserves_source_pointer_policies() {
        assert!(IndexInfo::clone_pointer(None).is_none());
        let serialized_pointer = serde_json::to_value(GoShared::new(IndexInfo::default())).unwrap();
        assert_eq!(serialized_pointer["idx_cols"], serde_json::Value::Null);

        let vector = GoShared::new(VectorIndexInfo {
            dimension: 3,
            distance_metric: distance_metric::L2.to_owned(),
            ..VectorIndexInfo::default()
        });
        let inverted = GoShared::new(InvertedIndexInfo {
            column_id: 7,
            is_signed: true,
            type_size: 8,
        });
        let full_text = GoShared::new(FullTextIndexInfo {
            parser_type: "standard".to_owned(),
            index_fields: None,
        });
        let region = GoShared::new(RegionSplitPolicy {
            lower: GoSharedSlice::from_vec(vec!["a".to_owned()]),
            upper: GoSharedSlice::from_vec(Vec::new()),
            regions: 2,
            time_zone: String::new(),
        });
        let column = GoShared::new(IndexColumn {
            name: CiString::new("a"),
            offset: 1,
            length: -1,
            ..Default::default()
        });
        let affected = GoShared::new(IndexColumn {
            name: CiString::new("b"),
            ..Default::default()
        });
        let source = IndexInfo {
            columns: GoSharedPointerSlice::from_handles(vec![Some(column.clone())]),
            affect_column: GoSharedPointerSlice::from_handles(vec![Some(affected.clone())]),
            vector_info: Some(vector.clone()),
            inverted_info: Some(inverted.clone()),
            full_text_info: Some(full_text.clone()),
            region_split_policy: Some(region.clone()),
            ..Default::default()
        };
        let structural = source.clone();
        assert!(structural.columns.backing_ptr_eq(&source.columns));
        assert!(structural
            .affect_column
            .backing_ptr_eq(&source.affect_column));
        assert!(structural.vector_info.as_ref().unwrap().ptr_eq(&vector));
        assert!(structural
            .region_split_policy
            .as_ref()
            .unwrap()
            .ptr_eq(&region));
        let cloned = source.clone_like_go();

        assert!(cloned.columns.is_allocated());
        assert_eq!(cloned.columns.capacity(), source.columns.len());
        assert!(!cloned.columns.backing_ptr_eq(&source.columns));
        assert!(!cloned.columns.get(0).unwrap().ptr_eq(&column));
        cloned.columns.get(0).unwrap().write().offset = 9;
        assert_eq!(column.read().offset, 1);

        assert!(cloned.affect_column.is_allocated());
        assert_eq!(cloned.affect_column.capacity(), source.affect_column.len());
        assert!(!cloned.affect_column.backing_ptr_eq(&source.affect_column));
        assert!(!cloned.affect_column.get(0).unwrap().ptr_eq(&affected));

        assert!(cloned.vector_info.as_ref().unwrap().ptr_eq(&vector));
        assert!(cloned.inverted_info.as_ref().unwrap().ptr_eq(&inverted));
        assert!(cloned.full_text_info.as_ref().unwrap().ptr_eq(&full_text));
        let cloned_region = cloned.region_split_policy.as_ref().unwrap();
        assert!(!cloned_region.ptr_eq(&region));
        cloned_region.write().regions = 8;
        assert_eq!(region.read().regions, 2);

        let nil_columns = IndexInfo::default().clone_like_go();
        assert!(nil_columns.columns.is_allocated());
        assert!(!nil_columns.affect_column.is_allocated());

        let empty_affect = IndexInfo {
            affect_column: GoSharedPointerSlice::from_nullable(Vec::new()),
            ..Default::default()
        };
        let empty_affect_clone = empty_affect.clone_like_go();
        assert!(empty_affect_clone.affect_column.is_allocated());
        assert!(!empty_affect_clone
            .affect_column
            .backing_ptr_eq(&empty_affect.affect_column));

        let null_column = IndexInfo {
            columns: GoSharedPointerSlice::from_nullable(vec![None]),
            ..Default::default()
        };
        assert!(std::panic::catch_unwind(|| null_column.clone_like_go()).is_err());
        let null_affect = IndexInfo {
            affect_column: GoSharedPointerSlice::from_nullable(vec![None]),
            ..Default::default()
        };
        assert!(std::panic::catch_unwind(|| null_affect.clone_like_go()).is_err());
    }

    #[test]
    fn global_index_v1_flag() {
        let prev = get_global_index_v_1_supported();
        set_global_index_v_1_supported(true);
        assert!(get_global_index_v_1_supported());
        set_global_index_v_1_supported(false);
        assert!(!get_global_index_v_1_supported());
        set_global_index_v_1_supported(prev);
    }

    #[test]
    fn full_text_parser_names() {
        assert_eq!(
            full_text_parser_sql_name(full_text_parser_type::STANDARD_V1),
            "STANDARD"
        );
        assert_eq!(
            full_text_parser_sql_name(full_text_parser_type::MULTILINGUAL_V1),
            "MULTILINGUAL"
        );
        assert_eq!(full_text_parser_sql_name("bogus"), "INVALID");

        // Reverse, case-insensitive.
        assert_eq!(
            get_full_text_parser_type_by_sql_name("standard"),
            full_text_parser_type::STANDARD_V1
        );
        assert_eq!(
            get_full_text_parser_type_by_sql_name("MULTILINGUAL"),
            full_text_parser_type::MULTILINGUAL_V1
        );
        assert_eq!(
            get_full_text_parser_type_by_sql_name("x"),
            full_text_parser_type::INVALID
        );
        assert_eq!(
            get_full_text_parser_type_by_sql_name("\u{fb06}andard"),
            full_text_parser_type::INVALID
        );
    }

    #[test]
    fn columnar_index_sql_name() {
        assert_eq!(ColumnarIndexType::VECTOR.sql_name(), "vector index");
        assert_eq!(ColumnarIndexType::INVERTED.sql_name(), "inverted index");
        assert_eq!(ColumnarIndexType::FULLTEXT.sql_name(), "fulltext index");
        assert_eq!(ColumnarIndexType::NA.sql_name(), "columnar index");
        assert_eq!(ColumnarIndexType::default(), ColumnarIndexType::NA);
    }

    #[test]
    fn index_info_methods() {
        let mut idx = IndexInfo {
            name: CiString::new("_Idx$_myidx_0"),
            columns: vec![
                IndexColumn {
                    name: CiString::new("a"),
                    length: -1,
                    ..Default::default()
                },
                IndexColumn {
                    name: CiString::new("B"),
                    length: 10,
                    ..Default::default()
                },
            ]
            .into(),
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        assert!(idx.is_changing());
        assert_eq!(idx.get_changing_origin_name(), "myidx");
        assert!(idx.has_prefix_index()); // column B has length 10
        assert!(idx.is_public());
        assert!(idx.find_column_by_name("b").is_some());
        assert!(idx.find_column_by_name("z").is_none());

        // Removing name.
        idx.name = CiString::new("_Tombstone$_orig");
        assert!(idx.is_removing());
        assert_eq!(idx.get_removing_origin_name(), "orig");

        // Columnar-index type detection.
        assert!(!idx.is_columnar_index());
        assert_eq!(idx.get_columnar_index_type(), ColumnarIndexType::NA);
        idx.vector_info = Some(GoShared::new(VectorIndexInfo {
            dimension: 128,
            distance_metric: distance_metric::COSINE.to_owned(),
            ..VectorIndexInfo::default()
        }));
        assert!(idx.is_columnar_index());
        assert_eq!(idx.get_columnar_index_type(), ColumnarIndexType::VECTOR);
    }

    #[test]
    fn inverted_index_field_type_boundaries() {
        let signed = FieldType::new(FieldTypeCode::Long);
        assert_eq!(
            field_type_to_inverted_index_info(&signed, 7),
            Some(InvertedIndexInfo {
                column_id: 7,
                is_signed: true,
                type_size: 4,
            })
        );
        let unsigned = FieldType::new(FieldTypeCode::Long).with_unsigned(true);
        assert!(
            !field_type_to_inverted_index_info(&unsigned, 7)
                .unwrap()
                .is_signed
        );
        assert_eq!(
            field_type_to_inverted_index_info(&FieldType::new(FieldTypeCode::Year), 1)
                .unwrap()
                .type_size,
            2
        );
        assert!(
            field_type_to_inverted_index_info(&FieldType::new(FieldTypeCode::Varchar), 1).is_none()
        );
    }

    #[test]
    fn index_identity_hash_and_equality_use_only_id() {
        let left = IndexInfo {
            id: 9,
            name: CiString::new("left"),
            ..Default::default()
        };
        let right = IndexInfo {
            id: 9,
            name: CiString::new("right"),
            ..Default::default()
        };
        let other = IndexInfo {
            id: 10,
            name: CiString::new("left"),
            ..Default::default()
        };
        assert!(left.equals_id(&right));
        assert!(!left.equals_id(&other));
        assert!(IndexInfo::equals(
            Some(&left),
            GoPointerAny::typed(Some(&right))
        ));
        assert!(!IndexInfo::equals(Some(&left), GoPointerAny::Other));
        assert!(!IndexInfo::equals(Some(&left), GoPointerAny::typed(None)));
        assert!(IndexInfo::equals(None, GoPointerAny::typed(None)));
        assert!(!IndexInfo::equals(None, GoPointerAny::typed(Some(&right))));
        let hash = |index: &IndexInfo| {
            let mut state = tidb_planner_cascades_base::new_hash_equaler();
            index.hash64(&mut state);
            state.sum64()
        };
        assert_eq!(hash(&left), hash(&right));
        assert!(std::panic::catch_unwind(|| {
            let mut state = tidb_planner_cascades_base::new_hash_equaler();
            IndexInfo::hash64_pointer(None, &mut state);
        })
        .is_err());
        for (id, expected) in [
            (0, 12_638_153_115_695_167_455),
            (-1, 5_808_589_858_502_755_950),
            (i64::MIN, 3_414_781_078_840_391_647),
            (i64::MAX, 15_031_961_895_357_531_758),
        ] {
            let index = IndexInfo {
                id,
                ..Default::default()
            };
            assert_eq!(hash(&index), expected);
        }
    }

    #[test]
    fn indexable_distance_function_maps_are_exact_and_bidirectional() {
        assert_eq!(
            indexable_fn_name_to_distance_metric(VEC_COSINE_DISTANCE_FN),
            Some(distance_metric::COSINE)
        );
        assert_eq!(
            indexable_fn_name_to_distance_metric(VEC_L2_DISTANCE_FN),
            Some(distance_metric::L2)
        );
        assert_eq!(
            indexable_distance_metric_to_fn_name(distance_metric::COSINE),
            Some(VEC_COSINE_DISTANCE_FN)
        );
        assert_eq!(
            indexable_distance_metric_to_fn_name(distance_metric::L2),
            Some(VEC_L2_DISTANCE_FN)
        );
        assert_eq!(
            indexable_fn_name_to_distance_metric("VEC_L2_DISTANCE"),
            None
        );
        assert_eq!(
            indexable_distance_metric_to_fn_name(distance_metric::INNER_PRODUCT),
            None
        );
    }

    #[test]
    fn unique_changing_name_and_prefix_coverage_boundaries() {
        let mut table = TableInfo {
            columns: vec![
                crate::column::ColumnInfo {
                    id: 10,
                    name: CiString::new("a"),
                    offset: 0,
                    field_type: FieldType::new(FieldTypeCode::Varchar).with_flen(8),
                    ..Default::default()
                },
                crate::column::ColumnInfo {
                    id: 11,
                    name: CiString::new("b"),
                    offset: 1,
                    ..Default::default()
                },
            ]
            .into(),
            indices: vec![IndexInfo {
                name: CiString::new("_idx$_Key_0"),
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        let source = IndexInfo {
            name: CiString::new("Key"),
            columns: vec![IndexColumn {
                name: CiString::new("a"),
                offset: 0,
                length: 8,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        assert_eq!(
            gen_unique_changing_index_name(&table, &source),
            "_Idx$_Key_1"
        );
        table.indices = vec![IndexInfo {
            name: CiString::new("_Idx$_i_0"),
            ..Default::default()
        }]
        .into();
        let unicode_source = IndexInfo {
            name: CiString::new("\u{130}"),
            ..Default::default()
        };
        assert_eq!(
            gen_unique_changing_index_name(&table, &unicode_source),
            "_Idx$_\u{130}_1"
        );
        assert!(is_index_prefix_covered(
            &table,
            &source,
            &[CiString::new("A")]
        ));
        let short = source.clone_like_go();
        short.columns.get(0).unwrap().write().length = 7;
        assert!(!is_index_prefix_covered(
            &table,
            &short,
            &[CiString::new("a")]
        ));
        assert!(source.has_column_in_index_columns(&table, 10));
        assert!(!source.has_column_in_index_columns(&table, 11));

        let out_of_range = source.clone_like_go();
        out_of_range.columns.get(0).unwrap().write().offset = table.columns.len() as i64;
        assert!(!is_index_prefix_covered(
            &table,
            &out_of_range,
            &[CiString::new("a")]
        ));
        out_of_range.columns.get(0).unwrap().write().offset = -1;
        assert!(std::panic::catch_unwind(|| {
            is_index_prefix_covered(&table, &out_of_range, &[CiString::new("a")])
        })
        .is_err());

        let nil_column_table = TableInfo {
            columns: GoSharedPointerSlice::from_nullable(vec![None]),
            ..Default::default()
        };
        let nil_column_index = IndexInfo {
            columns: vec![IndexColumn {
                name: CiString::new("a"),
                offset: 0,
                length: -1,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        assert!(is_index_prefix_covered(
            &nil_column_table,
            &nil_column_index,
            &[CiString::new("a")]
        ));
        nil_column_index.columns.get(0).unwrap().write().length = 0;
        assert!(std::panic::catch_unwind(|| {
            is_index_prefix_covered(&nil_column_table, &nil_column_index, &[CiString::new("a")])
        })
        .is_err());
    }

    #[test]
    fn foreign_key_partial_index_condition_boundaries() {
        let table = TableInfo {
            columns: vec![crate::column::ColumnInfo {
                name: CiString::new("a"),
                offset: 0,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        let base = IndexInfo {
            columns: vec![IndexColumn {
                name: CiString::new("a"),
                offset: 0,
                length: -1,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        assert!(is_index_prefix_covered_for_foreign_key(
            &table,
            &base,
            &[CiString::new("a")]
        ));
        let mut safe = base.clone();
        safe.condition_expr_string = "a is not null".to_owned();
        assert!(is_index_prefix_covered_for_foreign_key(
            &table,
            &safe,
            &[CiString::new("a")]
        ));
        safe.condition_expr_string = "a is null".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &table,
            &safe,
            &[CiString::new("a")]
        ));
        safe.condition_expr_string = "b is not null".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &table,
            &safe,
            &[CiString::new("a")]
        ));
        safe.condition_expr_string = "a > 0".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &table,
            &safe,
            &[CiString::new("a")]
        ));
        safe.condition_expr_string = "a is not null; select 1".to_owned();
        assert!(is_index_prefix_covered_for_foreign_key(
            &table,
            &safe,
            &[CiString::new("a")]
        ));
    }

    #[test]
    fn pointer_slice_index_finders_return_source_handles_and_panic_on_nil() {
        let table = TableInfo {
            columns: vec![crate::column::ColumnInfo {
                id: 1,
                name: CiString::new("a"),
                offset: 0,
                field_type: FieldType::new(FieldTypeCode::Varchar).with_flen(8),
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        let indices: GoSharedPointerSlice<IndexInfo> = vec![IndexInfo {
            id: 9,
            columns: vec![IndexColumn {
                name: CiString::new("a"),
                offset: 0,
                length: -1,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        }]
        .into();

        let by_columns = find_index_by_columns(&table, &indices, &[CiString::new("a")]).unwrap();
        let by_id = find_index_info_by_id(&indices, 9).unwrap();
        assert!(by_columns.ptr_eq(&indices.get(0).unwrap()));
        assert!(by_id.ptr_eq(&indices.get(0).unwrap()));

        let nullable = GoSharedPointerSlice::from_nullable(vec![
            None,
            Some(IndexInfo {
                id: 9,
                ..Default::default()
            }),
        ]);
        assert!(std::panic::catch_unwind(|| {
            find_index_by_columns(&table, &nullable, &[CiString::new("a")])
        })
        .is_err());
        assert!(std::panic::catch_unwind(|| find_index_info_by_id(&nullable, 9)).is_err());
    }

    #[test]
    fn find_index_column() {
        let cols: GoSharedPointerSlice<_> = vec![
            IndexColumn {
                name: CiString::new("Foo"),
                ..Default::default()
            },
            IndexColumn {
                name: CiString::new("Bar"),
                ..Default::default()
            },
        ]
        .into();
        let (i, ic) = find_index_column_by_name(&cols, "bar").unwrap();
        assert_eq!(i, 1);
        assert_eq!(ic.read().name.original(), "Bar");
        assert!(find_index_column_by_name(&cols, "baz").is_none());
    }

    /// Go `encoding/json` output for `model.IndexInfo` at each
    /// `GlobalIndexVersion`, captured from a program that marshals the real Go
    /// struct against this worktree's `pkg/meta/model`.
    ///
    /// The version is what tells a reader whether the partition id is part of
    /// the index KEY (`GenIndexKey`'s `GlobalIndexVersionV1+` arm). Dropping it
    /// on read makes a V1 global index read back as legacy and produce keys
    /// that collide across partitions, so the round trip is pinned here.
    const GO_INDEX_INFO_JSON: [(u8, &str); 3] = [
        (
            0,
            r#"{"id":3,"idx_name":{"O":"g","L":"g"},"tbl_name":{"O":"t","L":"t"},"idx_cols":null,"state":0,"backfill_state":0,"comment":"","index_type":0,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"inverted_index":null,"full_text_index":null,"condition_expr_string":""}"#,
        ),
        (
            1,
            r#"{"id":3,"idx_name":{"O":"g","L":"g"},"tbl_name":{"O":"t","L":"t"},"idx_cols":null,"state":0,"backfill_state":0,"comment":"","index_type":0,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":true,"mv_index":false,"vector_index":null,"inverted_index":null,"full_text_index":null,"condition_expr_string":"","global_index_version":1}"#,
        ),
        (
            2,
            r#"{"id":3,"idx_name":{"O":"g","L":"g"},"tbl_name":{"O":"t","L":"t"},"idx_cols":null,"state":0,"backfill_state":0,"comment":"","index_type":0,"is_unique":true,"is_primary":false,"is_invisible":false,"is_global":true,"mv_index":false,"vector_index":null,"inverted_index":null,"full_text_index":null,"condition_expr_string":"","global_index_version":2}"#,
        ),
    ];

    #[test]
    fn go_global_index_version_survives_the_round_trip() {
        for (version, json) in GO_INDEX_INFO_JSON {
            let index: IndexInfo = serde_json::from_str(json).unwrap();
            assert_eq!(index.global_index_version, version);
            assert_eq!(index.global, version != 0);
            assert!(!index.mv_index);
            // Go's tag is `global_index_version,omitempty`, so version 0 must
            // not appear in the re-encoded form and any other version must.
            let encoded = serde_json::to_string(&index).unwrap();
            assert_eq!(
                encoded.contains("global_index_version"),
                version != 0,
                "omitempty parity for version {version}"
            );
            let reparsed: IndexInfo = serde_json::from_str(&encoded).unwrap();
            assert_eq!(reparsed.global_index_version, version);
        }
    }

    // Go TestIsIndexPrefixCovered, including FK partial-index and identity cases.
    #[test]
    fn index_is_index_prefix_covered() {
        use crate::column::ColumnInfo;
        fn new_column_for_test(id: i64, offset: i64) -> ColumnInfo {
            ColumnInfo {
                id,
                name: CiString::new(format!("c_{id}")),
                offset,
                ..Default::default()
            }
        }

        fn new_index_for_test(id: i64, cols: &[ColumnInfo]) -> IndexInfo {
            let idx_cols: Vec<IndexColumn> = cols
                .iter()
                .map(|c| IndexColumn {
                    name: c.name.clone(),
                    offset: c.offset,
                    ..Default::default()
                })
                .collect();
            IndexInfo {
                id,
                name: CiString::new(format!("i_{id}")),
                columns: idx_cols.into(),
                ..Default::default()
            }
        }

        let c0 = new_column_for_test(0, 0);
        let c1 = new_column_for_test(1, 1);
        let c2 = new_column_for_test(2, 2);
        let c3 = new_column_for_test(3, 3);
        let c4 = new_column_for_test(4, 4);

        let i0 = new_index_for_test(0, &[c0.clone(), c1.clone(), c2.clone()]);
        let i1 = new_index_for_test(1, &[c4.clone(), c2.clone()]);

        let tbl = TableInfo {
            id: 1,
            name: CiString::new("t"),
            columns: vec![c0, c1, c2, c3, c4].into(),
            indices: vec![i0, i1].into(),
            ..Default::default()
        };
        let index = |id: i64| {
            tbl.indices
                .iter_deref()
                .find(|i| i.read().id == id)
                .unwrap()
        };

        fn names(values: &[&str]) -> Vec<CiString> {
            values.iter().map(|v| CiString::new(*v)).collect()
        }

        let i0h = index(0);
        assert!(is_index_prefix_covered(&tbl, &i0h.read(), &names(&["c_0"])));
        assert!(is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_0", "c_1", "c_2"])
        ));
        assert!(!is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_1"])
        ));
        assert!(!is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_2"])
        ));
        assert!(!is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_1", "c_2"])
        ));
        assert!(!is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_0", "c_2"])
        ));

        let i1h = index(1);
        assert!(is_index_prefix_covered(&tbl, &i1h.read(), &names(&["c_4"])));
        assert!(is_index_prefix_covered(
            &tbl,
            &i1h.read(),
            &names(&["c_4", "c_2"])
        ));
        assert!(!is_index_prefix_covered(
            &tbl,
            &i0h.read(),
            &names(&["c_2"])
        ));

        let mut safe_partial =
            new_index_for_test(2, &[new_column_for_test(0, 0), new_column_for_test(1, 1)]);
        safe_partial.condition_expr_string = "`c_1` is not null".to_owned();
        assert!(is_index_prefix_covered_for_foreign_key(
            &tbl,
            &safe_partial,
            &names(&["c_0", "c_1"])
        ));

        let mut safe_partial_on_first_fk_col =
            new_index_for_test(3, &[new_column_for_test(0, 0), new_column_for_test(1, 1)]);
        safe_partial_on_first_fk_col.condition_expr_string = "`c_0` is not null".to_owned();
        assert!(is_index_prefix_covered_for_foreign_key(
            &tbl,
            &safe_partial_on_first_fk_col,
            &names(&["c_0", "c_1"])
        ));

        let mut unsafe_partial_on_non_fk_col =
            new_index_for_test(4, &[new_column_for_test(0, 0), new_column_for_test(1, 1)]);
        unsafe_partial_on_non_fk_col.condition_expr_string = "`c_2` is not null".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &tbl,
            &unsafe_partial_on_non_fk_col,
            &names(&["c_0", "c_1"])
        ));

        let mut unsafe_partial_is_null = new_index_for_test(5, &[new_column_for_test(0, 0)]);
        unsafe_partial_is_null.condition_expr_string = "`c_0` is null".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &tbl,
            &unsafe_partial_is_null,
            &names(&["c_0"])
        ));

        let mut unsafe_partial_binary_condition =
            new_index_for_test(6, &[new_column_for_test(0, 0)]);
        unsafe_partial_binary_condition.condition_expr_string = "`c_0` > 0".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &tbl,
            &unsafe_partial_binary_condition,
            &names(&["c_0"])
        ));

        let mut bad_condition = new_index_for_test(7, &[new_column_for_test(0, 0)]);
        bad_condition.condition_expr_string = "`c_0` is".to_owned();
        assert!(!is_index_prefix_covered_for_foreign_key(
            &tbl,
            &bad_condition,
            &names(&["c_0"])
        ));

        // require.Same: FindIndexByColumnsForForeignKey returns the very index
        // handle for the safe partial index.
        let indices: GoSharedPointerSlice<IndexInfo> = GoSharedPointerSlice::from_handles(vec![
            Some(GoShared::new(unsafe_partial_on_non_fk_col)),
            Some(GoShared::new(safe_partial)),
        ]);
        let safe_handle = indices.get(1).unwrap();
        let found = find_index_by_columns_for_foreign_key(&tbl, &indices, &names(&["c_0", "c_1"]))
            .expect("the safe partial index must be found");
        assert!(found.ptr_eq(&safe_handle));
    }
}

/// Go `pkg/parser/ast/model_test.go`'s full-text index metadata tests
/// (dcce6845eaa).
#[cfg(test)]
mod full_text_index_info_tests {
    use super::*;

    fn field(column_id: i64, analyzer_type: &str, enable_bm25: bool) -> FullTextIndexFieldInfo {
        FullTextIndexFieldInfo {
            column_id,
            index_field_option: FullTextIndexFieldOption {
                analyzer_type: analyzer_type.to_owned(),
                enable_bm25,
                ..FullTextIndexFieldOption::default()
            },
        }
    }

    /// Go `TestFullTextIndexInfoFlattenedJSON`.
    #[test]
    fn test_full_text_index_info_flattened_json() {
        let expected_json = r#"{"parser_type":"NGRAM_V1","index_fields":[{"column_id":1,"index_field_option":{"analyzer_type":"NGRAM_V1","enable_bm25":true,"ngram":{"min_gram":2,"max_gram":3,"granularity":"CHAR","lower_case":false}}}]}"#;
        let info = FullTextIndexInfo {
            parser_type: full_text_parser_type::NGRAM_V1.to_owned(),
            index_fields: Some(vec![FullTextIndexFieldInfo {
                column_id: 1,
                index_field_option: FullTextIndexFieldOption {
                    analyzer_type: full_text_parser_type::NGRAM_V1.to_owned(),
                    enable_bm25: true,
                    ngram: Some(Box::new(FullTextNgramOption {
                        min_gram: 2,
                        max_gram: 3,
                        granularity: full_text_ngram_granularity::CHAR.to_owned(),
                        lower_case: false,
                    })),
                    path_hierarchy: None,
                },
            }]),
        };
        assert_eq!(
            crate::serde_helpers::to_go_json(&info).unwrap(),
            expected_json.as_bytes()
        );
        let decoded: FullTextIndexInfo = serde_json::from_str(expected_json).unwrap();
        assert_eq!(decoded, info);
        let primary = decoded.primary_index_field_for_column(1).unwrap();
        assert_eq!(
            primary.index_field_option.analyzer_type,
            full_text_parser_type::NGRAM_V1
        );
        // Go `omitempty`: neither an empty parser type nor empty fields are
        // written.
        assert_eq!(
            crate::serde_helpers::to_go_json(&FullTextIndexInfo::default()).unwrap(),
            b"{}"
        );
    }

    /// Go `TestFullTextIndexInfoLegacyParserFallback`.
    #[test]
    fn test_full_text_index_info_legacy_parser_fallback() {
        let info = FullTextIndexInfo {
            parser_type: full_text_parser_type::STANDARD_V1.to_owned(),
            index_fields: None,
        };
        let field = info.primary_index_field_for_column(42).unwrap();
        assert_eq!(field.column_id, 42);
        assert_eq!(
            field.index_field_option.analyzer_type,
            full_text_parser_type::STANDARD_V1
        );
        assert!(field.index_field_option.enable_bm25);
        // An empty or invalid legacy parser has no field.
        for parser_type in ["", full_text_parser_type::INVALID] {
            let info = FullTextIndexInfo {
                parser_type: parser_type.to_owned(),
                index_fields: None,
            };
            assert!(info.primary_index_field_for_column(42).is_none());
            assert_eq!(
                info.analyzer_type_for_column(42),
                full_text_parser_type::INVALID
            );
        }
    }

    /// Go `TestFullTextIndexInfoPrimaryFieldPreservesOrder`.
    #[test]
    fn test_full_text_index_info_primary_field_preserves_order() {
        let info = FullTextIndexInfo {
            parser_type: String::new(),
            index_fields: Some(vec![
                field(1, full_text_parser_type::MULTILINGUAL_V1, false),
                field(1, full_text_parser_type::STANDARD_V1, false),
            ]),
        };
        let primary = info.primary_index_field_for_column(1).unwrap();
        assert_eq!(primary, info.index_fields.as_ref().unwrap()[0]);
        assert_eq!(
            primary.index_field_option.analyzer_type,
            full_text_parser_type::MULTILINGUAL_V1
        );
        assert!(info.primary_index_field_for_column(2).is_none());
    }

    /// Go `TestFullTextParserSQLNames`.
    #[test]
    fn test_full_text_parser_sql_names() {
        for (parser_type, sql_name) in [
            (full_text_parser_type::STANDARD_V1, "STANDARD"),
            (full_text_parser_type::MULTILINGUAL_V1, "MULTILINGUAL"),
            (full_text_parser_type::NGRAM_V1, "NGRAM"),
            (full_text_parser_type::EXACT_VALUE_V1, "EXACT"),
            (full_text_parser_type::PATH_HIERARCHY_V1, "PATH_HIERARCHY"),
        ] {
            assert_eq!(full_text_parser_sql_name(parser_type), sql_name);
            assert_eq!(get_full_text_parser_type_by_sql_name(sql_name), parser_type);
            assert_eq!(
                get_full_text_parser_type_by_sql_name(&sql_name.to_lowercase()),
                parser_type
            );
            // Go `GetFullTextParserTypeByName` also takes the stored name.
            assert_eq!(
                get_full_text_parser_type_by_name(&parser_type.to_lowercase()),
                parser_type
            );
        }
        assert_eq!(
            get_full_text_parser_type_by_sql_name("unknown"),
            full_text_parser_type::INVALID
        );
        assert_eq!(
            get_full_text_parser_type_by_sql_name("PREFIX"),
            full_text_parser_type::INVALID
        );
        assert_eq!(
            get_full_text_parser_type_by_sql_name("NGRAM_V1"),
            full_text_parser_type::INVALID
        );
        assert_eq!(
            get_full_text_ngram_granularity_by_sql_name("char"),
            Some(full_text_ngram_granularity::CHAR)
        );
        assert_eq!(get_full_text_ngram_granularity_by_sql_name("line"), None);
    }

    /// Go `TestFullTextIndexInfoMultipleFieldsForColumn`.
    #[test]
    fn test_full_text_index_info_multiple_fields_for_column() {
        let mut path = field(1, full_text_parser_type::PATH_HIERARCHY_V1, true);
        path.index_field_option.path_hierarchy = Some(Box::new(FullTextPathHierarchyOption {
            delimiter: "/".to_owned(),
        }));
        let info = FullTextIndexInfo {
            parser_type: String::new(),
            index_fields: Some(vec![
                field(1, full_text_parser_type::EXACT_VALUE_V1, true),
                path,
                field(2, full_text_parser_type::STANDARD_V1, false),
            ]),
        };
        let data = crate::serde_helpers::to_go_json(&info).unwrap();
        let decoded: FullTextIndexInfo = serde_json::from_slice(&data).unwrap();
        assert_eq!(decoded, info);
        let fields = decoded.index_fields_for_column(1);
        assert_eq!(fields.len(), 2);
        assert_eq!(
            fields[0].index_field_option.analyzer_type,
            full_text_parser_type::EXACT_VALUE_V1
        );
        assert_eq!(
            fields[1].index_field_option.analyzer_type,
            full_text_parser_type::PATH_HIERARCHY_V1
        );
        assert_eq!(
            fields[1]
                .index_field_option
                .path_hierarchy
                .as_ref()
                .unwrap()
                .delimiter,
            "/"
        );
        assert!(decoded.has_analyzer_type_for_column(1, full_text_parser_type::EXACT_VALUE_V1));
        assert!(!decoded.has_analyzer_type_for_column(2, full_text_parser_type::EXACT_VALUE_V1));
    }

    /// A Go node's per-column index survives a Rust decode and re-encode of
    /// the table's index metadata.
    #[test]
    fn go_index_fields_survive_a_rust_round_trip() {
        let go_json = r#"{"id":3,"idx_name":{"O":"ft","L":"ft"},"tbl_name":{"O":"","L":""},"idx_cols":[{"name":{"O":"body","L":"body"},"offset":1,"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":7,"is_unique":false,"is_primary":false,"is_invisible":false,"is_global":false,"mv_index":false,"full_text_index":{"index_fields":[{"column_id":2,"index_field_option":{"analyzer_type":"PATH_HIERARCHY_V1","enable_bm25":true,"path_hierarchy":{"delimiter":"."}}}]}}"#;
        let index: IndexInfo = serde_json::from_str(go_json).unwrap();
        let full_text = index.full_text_info.as_ref().unwrap().read().clone();
        assert!(full_text.parser_type.is_empty());
        assert_eq!(
            full_text.analyzer_type_for_column(2),
            full_text_parser_type::PATH_HIERARCHY_V1
        );
        let reencoded =
            String::from_utf8(crate::serde_helpers::to_go_json(&index).unwrap()).unwrap();
        assert!(
            reencoded.contains(r#""full_text_index":{"index_fields":[{"column_id":2,"index_field_option":{"analyzer_type":"PATH_HIERARCHY_V1","enable_bm25":true,"path_hierarchy":{"delimiter":"."}}}]}"#),
            "{reencoded}"
        );
    }
}

/// Go `HypoIndexInfo` (c09f6278deb): a session-local hypothetical index with
/// the hidden columns its expression key parts name. Go embeds `IndexInfo`,
/// so the JSON is an index object with an optional `hidden_columns` array.
#[derive(Clone, Debug, Default)]
pub struct HypoIndexInfo {
    /// The embedded index.
    pub index: IndexInfo,
    /// `HiddenColumns`: the expression columns, empty for a column index.
    pub hidden_columns: Vec<crate::ColumnInfo>,
}

impl Serialize for HypoIndexInfo {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Embedded<'a> {
            #[serde(flatten)]
            index: &'a IndexInfo,
            #[serde(skip_serializing_if = "<[_]>::is_empty")]
            hidden_columns: &'a [crate::ColumnInfo],
        }
        Embedded {
            index: &self.index,
            hidden_columns: &self.hidden_columns,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for HypoIndexInfo {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        // The model decoders read raw JSON text, so each part is decoded
        // from its own text.
        let mut object =
            std::collections::BTreeMap::<String, Box<serde_json::value::RawValue>>::deserialize(
                deserializer,
            )?;
        let hidden_columns = match object.remove("hidden_columns") {
            None => Vec::new(),
            Some(raw) if raw.get() == "null" => Vec::new(),
            Some(raw) => serde_json::from_str::<Vec<crate::ColumnInfo>>(raw.get())
                .map_err(D::Error::custom)?,
        };
        let text = serde_json::to_string(&object).map_err(D::Error::custom)?;
        let index = serde_json::from_str::<IndexInfo>(&text).map_err(D::Error::custom)?;
        Ok(Self {
            index,
            hidden_columns,
        })
    }
}
