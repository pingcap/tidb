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

//! Encoding and display of TiDB's textual and protobuf execution plans.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::borrow::Cow;
use std::collections::HashMap;
use std::error::Error;
use std::fmt::{self, Write as _};
use std::num::IntErrorKind;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::LazyLock;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use prost::Message;
use snap::raw::{Decoder as SnappyDecoder, Encoder as SnappyEncoder};
use tidb_proto::tipb::access_object::AccessObject as AccessObjectKind;
use tidb_proto::tipb::{
    AccessObject, DynamicPartitionAccessObject, ExplainData, ExplainOperator, OperatorLabel,
    StoreType, TaskType,
};

use tidb_memory::format_bytes;
use tidb_texttree::{
    indent_4_child, pretty_identifier, TREE_BODY, TREE_LAST_NODE, TREE_MIDDLE_NODE,
    TREE_NODE_IDENTIFIER,
};

/// Encoded sentinel used when a textual plan exceeded TiDB's size limit.
pub const PLAN_DISCARDED_ENCODED: &str = "[discard]";
const PLAN_DISCARDED_DECODED: &str = "(plan discarded because too long)";

/// Protobuf/Snappy/base64 form of a discarded binary plan.
pub static BINARY_PLAN_DISCARDED_ENCODED: LazyLock<String> = LazyLock::new(|| {
    let data = ExplainData {
        discarded_due_to_too_long: true,
        ..Default::default()
    };
    compress(&data.encode_to_vec())
});

/// A malformed encoded plan.
#[derive(Debug)]
pub enum PlanCodecError {
    /// Invalid base64 text.
    Base64(base64::DecodeError),
    /// Invalid Snappy block data.
    Snappy(snap::Error),
    /// Invalid ExplainData protobuf data.
    Protobuf(prost::DecodeError),
    /// A textual plan field was malformed.
    InvalidPlan(String),
    /// Textual plan decoding panicked.
    Panicked,
}

impl fmt::Display for PlanCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Base64(base64::DecodeError::InvalidByte(offset, _))
            | Self::Base64(base64::DecodeError::InvalidLastSymbol(offset, _)) => {
                write!(f, "illegal base64 data at input byte {offset}")
            }
            Self::Base64(base64::DecodeError::InvalidLength(length)) => {
                write!(f, "illegal base64 data at input byte {length}")
            }
            Self::Base64(base64::DecodeError::InvalidPadding) => {
                f.write_str("illegal base64 data at input byte 0")
            }
            Self::Snappy(_) => f.write_str("snappy: corrupt input"),
            Self::Protobuf(error) => write!(f, "{}", format_protobuf_error(error)),
            Self::InvalidPlan(error) => f.write_str(error),
            Self::Panicked => f.write_str("DecodePlan panicked"),
        }
    }
}

impl Error for PlanCodecError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Base64(error) => Some(error),
            Self::Snappy(error) => Some(error),
            Self::Protobuf(error) => Some(error),
            Self::InvalidPlan(_) | Self::Panicked => None,
        }
    }
}

impl From<base64::DecodeError> for PlanCodecError {
    fn from(error: base64::DecodeError) -> Self {
        Self::Base64(error)
    }
}

impl From<snap::Error> for PlanCodecError {
    fn from(error: snap::Error) -> Self {
        Self::Snappy(error)
    }
}

impl From<prost::DecodeError> for PlanCodecError {
    fn from(error: prost::DecodeError) -> Self {
        Self::Protobuf(error)
    }
}

macro_rules! plan_types {
    ($(($constant:ident, $name:literal)),+ $(,)?) => {
        $(
            #[doc = concat!("Stable encoded plan type `", $name, "`.")]
            pub const $constant: &str = $name;
        )+

        /// Converts a plan type string to its stable physical ID, or zero if unknown.
        pub fn type_string_to_physical_id(plan_type: &str) -> isize {
            // Both directions derive their numbering from the same ordered list.
            #[allow(non_camel_case_types)]
            enum Index { $($constant),+ }
            match plan_type {
                $($name => Index::$constant as isize + 1,)+
                _ => 0,
            }
        }

        const PLAN_TYPES: [&str; 64] = [$($constant),+];
    };
}

plan_types!(
    (TYPE_SELECTION, "Selection"),
    (TYPE_SET, "Set"),
    (TYPE_PROJECTION, "Projection"),
    (TYPE_AGGREGATION, "Aggregation"),
    (TYPE_STREAM_AGG, "StreamAgg"),
    (TYPE_HASH_AGG, "HashAgg"),
    (TYPE_SHOW, "Show"),
    (TYPE_JOIN, "Join"),
    (TYPE_UNION, "Union"),
    (TYPE_TABLE_SCAN, "TableScan"),
    (TYPE_MEM_TABLE_SCAN, "MemTableScan"),
    (TYPE_UNION_SCAN, "UnionScan"),
    (TYPE_INDEX_SCAN, "IndexScan"),
    (TYPE_SORT, "Sort"),
    (TYPE_TOP_N, "TopN"),
    (TYPE_LIMIT, "Limit"),
    (TYPE_HASH_JOIN, "HashJoin"),
    (TYPE_MERGE_JOIN, "MergeJoin"),
    (TYPE_INDEX_JOIN, "IndexJoin"),
    (TYPE_INDEX_MERGE_JOIN, "IndexMergeJoin"),
    (TYPE_INDEX_HASH_JOIN, "IndexHashJoin"),
    (TYPE_APPLY, "Apply"),
    (TYPE_MAX_ONE_ROW, "MaxOneRow"),
    (TYPE_EXISTS, "Exists"),
    (TYPE_TABLE_DUAL, "TableDual"),
    (TYPE_SELECT_LOCK, "SelectLock"),
    (TYPE_INSERT, "Insert"),
    (TYPE_UPDATE, "Update"),
    (TYPE_DELETE, "Delete"),
    (TYPE_INDEX_LOOK_UP, "IndexLookUp"),
    (TYPE_TABLE_READER, "TableReader"),
    (TYPE_INDEX_READER, "IndexReader"),
    (TYPE_WINDOW, "Window"),
    (TYPE_TIKV_SINGLE_GATHER, "TiKVSingleGather"),
    (TYPE_INDEX_MERGE, "IndexMerge"),
    (TYPE_POINT_GET, "Point_Get"),
    (TYPE_SHOW_DDL_JOBS, "ShowDDLJobs"),
    (TYPE_BATCH_POINT_GET, "Batch_Point_Get"),
    (TYPE_CLUSTER_MEM_TABLE_READER, "ClusterMemTableReader"),
    (TYPE_DATA_SOURCE, "DataSource"),
    (TYPE_LOAD_DATA, "LoadData"),
    (TYPE_TABLE_SAMPLE, "TableSample"),
    (TYPE_TABLE_FULL_SCAN, "TableFullScan"),
    (TYPE_TABLE_RANGE_SCAN, "TableRangeScan"),
    (TYPE_TABLE_ROW_ID_SCAN, "TableRowIDScan"),
    (TYPE_INDEX_FULL_SCAN, "IndexFullScan"),
    (TYPE_INDEX_RANGE_SCAN, "IndexRangeScan"),
    (TYPE_EXCHANGE_RECEIVER, "ExchangeReceiver"),
    (TYPE_EXCHANGE_SENDER, "ExchangeSender"),
    (TYPE_CTE_FULL_SCAN, "CTEFullScan"),
    (TYPE_CTE, "CTE"),
    (TYPE_CTE_TABLE, "CTETable"),
    (TYPE_PARTITION_UNION, "PartitionUnion"),
    (TYPE_SHUFFLE, "Shuffle"),
    (TYPE_SHUFFLE_RECEIVER, "ShuffleReceiver"),
    (TYPE_FOREIGN_KEY_CHECK, "Foreign_Key_Check"),
    (TYPE_FOREIGN_KEY_CASCADE, "Foreign_Key_Cascade"),
    (TYPE_EXPAND, "Expand"),
    (TYPE_IMPORT_INTO, "ImportInto"),
    (TYPE_SCALAR_SUBQUERY, "ScalarSubQuery"),
    (TYPE_LOCAL_INDEX_LOOK_UP, "LocalIndexLookUp"),
    (TYPE_PHYSICAL_CTE_SINK, "PhysicalCTESink"),
    (TYPE_PHYSICAL_CTE_SOURCE, "PhysicalCTESource"),
    // Go master appends Analyze to preserve all existing physical IDs.
    (TYPE_ANALYZE, "Analyze"),
);

/// A plan type which intentionally has no stable physical ID.
pub const TYPE_SEQUENCE: &str = "Sequence";
/// Stable physical ID of [`TYPE_SCALAR_SUBQUERY`].
pub const TYPE_SCALAR_SUBQUERY_ID: isize = 60;

/// Converts a physical ID to its plan type string.
pub fn physical_id_to_type_string(id: isize) -> String {
    physical_id_to_type_name(id).into_owned()
}

fn physical_id_to_type_name(id: isize) -> Cow<'static, str> {
    id.checked_sub(1)
        .and_then(|index| usize::try_from(index).ok())
        .and_then(|index| PLAN_TYPES.get(index))
        .map_or_else(
            || Cow::Owned(format!("UnknownPlanID{id}")),
            |value| Cow::Borrowed(*value),
        )
}

const fn cop_task_type(code: isize) -> &'static [u8] {
    match code as u8 {
        0 => b"cop[tikv]",
        1 => b"cop[tiflash]",
        2 => b"cop[tidb]",
        _ => b"cop[unspecified]",
    }
}

/// Encodes root/cop task ownership.
pub fn encode_task_type(is_root: bool, store_type: u8) -> String {
    if is_root {
        "0".to_owned()
    } else {
        format!("1_{store_type}")
    }
}

/// Encodes task ownership for normalized plans, omitting TiKV's default engine.
pub fn encode_task_type_for_normalize(is_root: bool, store_type: u8) -> String {
    if is_root {
        "0".to_owned()
    } else if store_type == 0 {
        "1".to_owned()
    } else {
        format!("1_{store_type}")
    }
}

/// Snappy-compresses and standard-base64 encodes bytes.
pub fn compress(input: &[u8]) -> String {
    let compressed = SnappyEncoder::new()
        .compress_vec(input)
        .expect("a byte slice always fits a Snappy block");
    STANDARD.encode(compressed)
}

/// Standard-base64 decodes and Snappy-decompresses a block.
pub fn decompress(input: &[u8]) -> std::result::Result<Vec<u8>, PlanCodecError> {
    let compressed = STANDARD.decode(input)?;
    Ok(SnappyDecoder::new().decompress_vec(&compressed)?)
}

/// Decodes a compressed textual plan into its aligned tree display.
///
/// The result is bytes because Go strings, including plan fields, are not
/// required to be UTF-8.
pub fn decode_plan(plan: impl AsRef<[u8]>) -> std::result::Result<Vec<u8>, PlanCodecError> {
    let plan = plan.as_ref();
    match catch_unwind(AssertUnwindSafe(|| decode_plan_inner(plan))) {
        Ok(result) => result,
        Err(_) => Err(PlanCodecError::Panicked),
    }
}

fn decode_plan_inner(plan: &[u8]) -> std::result::Result<Vec<u8>, PlanCodecError> {
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    let raw = match decompress(plan) {
        Ok(raw) => raw,
        Err(_) if plan == PLAN_DISCARDED_ENCODED.as_bytes() => {
            return Ok(PLAN_DISCARDED_DECODED.as_bytes().to_vec());
        }
        Err(error) => return Err(error),
    };
    build_plan_tree(&raw, true)
}

/// Decodes an uncompressed normalized-plan stream into its aligned tree display.
pub fn decode_normalized_plan(
    plan: impl AsRef<[u8]>,
) -> std::result::Result<Vec<u8>, PlanCodecError> {
    let plan = plan.as_ref();
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    build_plan_tree(plan, false)
}

#[derive(Debug)]
struct PlanInfo<'a> {
    depth: isize,
    fields: Vec<Cow<'a, [u8]>>,
}

fn build_plan_tree(plan: &[u8], add_header: bool) -> std::result::Result<Vec<u8>, PlanCodecError> {
    let mut infos = Vec::new();
    for node in plan.split(|byte| *byte == b'\n') {
        if let Some(info) = decode_plan_info(node)? {
            infos.push(info);
        }
    }
    if add_header && !infos.is_empty() {
        let mut fields = vec![
            "id",
            "task",
            "estRows",
            "operator info",
            "actRows",
            "execution info",
            "memory",
            "disk",
        ];
        fields.truncate(fields.len().min(infos[0].fields.len()));
        infos.insert(
            0,
            PlanInfo {
                depth: 0,
                fields: fields
                    .into_iter()
                    .map(|field| Cow::Borrowed(field.as_bytes()))
                    .collect(),
            },
        );
    }

    let depths: Vec<isize> = infos.iter().map(|info| info.depth).collect();
    let mut indents = Vec::with_capacity(depths.len());
    for depth in &depths {
        let len = usize::try_from(depth.wrapping_mul(2)).expect("encoded plan depth is negative");
        let mut indent = vec!['\0'; len];
        if len > 0 {
            indent[..len - 2].fill(' ');
            indent[len - 2] = TREE_LAST_NODE;
            indent[len - 1] = TREE_NODE_IDENTIFIER;
        }
        indents.push(indent);
    }

    let mut parent_cache = HashMap::new();
    for child in 1..depths.len() {
        parent_cache.insert(depths[child], child);
        let parent = find_parent_index(&depths, child, &mut parent_cache);
        fill_indent(&mut indents, &depths, parent, child);
    }

    let widths = field_widths(&infos, &indents);
    let mut output = Vec::new();
    for (row, info) in infos.iter().enumerate() {
        if row > 0 {
            output.push(b'\n');
        }
        output.push(b'\t');
        for character in &indents[row] {
            let mut encoded = [0; 4];
            output.extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
        }
        for (column, width) in widths.iter().enumerate() {
            if column > 0 {
                output.push(b'\t');
            }
            let value = info
                .fields
                .get(column)
                .map_or(&[][..], |value| value.as_ref());
            output.extend_from_slice(value);
            if column + 1 < widths.len() {
                let indent_width = if column == 0 { indents[row].len() } else { 0 };
                let padding = width - value.len() - indent_width;
                output.resize(output.len() + padding, b' ');
            }
        }
    }
    Ok(output)
}

fn find_parent_index(depths: &[isize], child: usize, cache: &mut HashMap<isize, usize>) -> usize {
    let parent_depth = depths[child].wrapping_sub(1);
    if let Some(parent) = cache.get(&parent_depth) {
        return *parent;
    }
    for index in (1..child).rev() {
        if depths[index] == parent_depth {
            cache.insert(parent_depth, index);
            return index;
        }
    }
    0
}

fn fill_indent(indents: &mut [Vec<char>], depths: &[isize], parent: usize, child: usize) {
    let depth = depths[child];
    if depth == 0 {
        return;
    }
    let column = usize::try_from(depth.wrapping_mul(2).wrapping_sub(2))
        .expect("encoded plan indentation is negative");
    for index in (parent + 1..child).rev() {
        let value = &mut indents[index][column];
        if *value == TREE_LAST_NODE {
            *value = TREE_MIDDLE_NODE;
            break;
        }
        *value = TREE_BODY;
    }
}

fn field_widths(infos: &[PlanInfo<'_>], indents: &[Vec<char>]) -> Vec<usize> {
    let max_fields = infos
        .iter()
        .map(|info| info.fields.len())
        .max()
        .unwrap_or(0);
    let mut widths = vec![0; max_fields];
    for (info, indent) in infos.iter().zip(indents) {
        for (column, (width, field)) in widths.iter_mut().zip(&info.fields).enumerate() {
            let indent_width = if column == 0 { indent.len() } else { 0 };
            *width = (*width).max(field.len() + indent_width);
        }
    }
    widths
}

fn decode_plan_info(value: &[u8]) -> std::result::Result<Option<PlanInfo<'_>>, PlanCodecError> {
    let mut values = value.split(|byte| *byte == b'\t');
    let depth = values.next().expect("split includes the first field");
    let Some(id_field) = values.next() else {
        return Ok(None);
    };
    let depth = parse_go_int(depth).map_err(|error| {
        PlanCodecError::InvalidPlan(format!(
            "decode plan: {}, depth: {}, error: {error}",
            String::from_utf8_lossy(value),
            String::from_utf8_lossy(depth)
        ))
    })?;
    let mut ids = id_field.splitn(3, |byte| *byte == b'_');
    let id = ids.next().expect("split includes the first field");
    let suffix = ids.next();
    if ids.next().is_some() {
        return Err(PlanCodecError::InvalidPlan(format!(
            "decode plan: {} error, invalid plan id: {}",
            String::from_utf8_lossy(value),
            String::from_utf8_lossy(id_field)
        )));
    }
    let id = parse_go_int(id).map_err(|error| {
        PlanCodecError::InvalidPlan(format!(
            "decode plan: {}, plan id: {}, error: {error}",
            String::from_utf8_lossy(value),
            String::from_utf8_lossy(id_field)
        ))
    })?;
    let name = physical_id_to_type_name(id);
    let name = if let Some(suffix) = suffix {
        let mut label = Vec::with_capacity(name.len() + 1 + suffix.len());
        label.extend_from_slice(name.as_bytes());
        label.push(b'_');
        label.extend_from_slice(suffix);
        Cow::Owned(label)
    } else {
        match name {
            Cow::Borrowed(name) => Cow::Borrowed(name.as_bytes()),
            Cow::Owned(name) => Cow::Owned(name.into_bytes()),
        }
    };
    let mut fields = Vec::with_capacity(8);
    fields.push(name);
    if let Some(task) = values.next() {
        let task = decode_task_type_bytes(task).map_err(|error| {
            PlanCodecError::InvalidPlan(format!(
                "decode plan: {}, task type: {}, error: {error}",
                String::from_utf8_lossy(value),
                String::from_utf8_lossy(task)
            ))
        })?;
        fields.push(Cow::Borrowed(task));
    }
    fields.extend(values.map(Cow::Borrowed));
    Ok(Some(PlanInfo { depth, fields }))
}

fn decode_task_type_bytes(value: &[u8]) -> std::result::Result<&'static [u8], PlanCodecError> {
    let mut segments = value.split(|byte| *byte == b'_');
    if segments.next() == Some(b"0") {
        return Ok(b"root");
    }
    let Some(store) = segments.next() else {
        return Ok(b"cop");
    };
    let store = parse_go_int(store).map_err(PlanCodecError::InvalidPlan)?;
    Ok(cop_task_type(store))
}

fn parse_go_int(value: &[u8]) -> std::result::Result<isize, String> {
    let diagnostic = |message| {
        format!(
            "strconv.Atoi: parsing {:?}: {message}",
            String::from_utf8_lossy(value)
        )
    };
    let text = std::str::from_utf8(value).map_err(|_| diagnostic("invalid syntax"))?;
    text.parse::<isize>().map_err(|error| {
        let message = match error.kind() {
            IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
            _ => "invalid syntax",
        };
        diagnostic(message)
    })
}

/// Appends one textual plan node to an encoded plan stream.
#[allow(clippy::too_many_arguments)]
pub fn encode_plan_node(
    depth: isize,
    id: &str,
    plan_type: &str,
    row_count: f64,
    task_type: &str,
    explain_info: &str,
    act_rows: &str,
    analyze_info: &str,
    memory_info: &str,
    disk_info: &str,
    output: &mut String,
) {
    let plan_id = type_string_to_physical_id(plan_type);
    write!(output, "{depth}\t{plan_id}_{id}\t{task_type}\t").expect("writing to a String");
    write_plan_float(output, row_count, row_count.round() == row_count);
    output.push('\t');
    append_escaped_info(output, explain_info);
    if !act_rows.is_empty()
        || !analyze_info.is_empty()
        || !memory_info.is_empty()
        || !disk_info.is_empty()
    {
        for value in [act_rows, analyze_info, memory_info, disk_info] {
            output.push('\t');
            output.push_str(value);
        }
    }
    output.push('\n');
}

/// Appends one node to an uncompressed normalized plan stream.
pub fn normalize_plan_node(
    depth: isize,
    plan_type: &str,
    task_type: &str,
    explain_info: &str,
    output: &mut String,
) {
    let plan_id = type_string_to_physical_id(plan_type);
    writeln!(output, "{depth}\t{plan_id}\t{task_type}\t{explain_info}")
        .expect("writing to a String");
}

fn append_escaped_info(output: &mut String, value: &str) {
    let mut start = 0;
    for (index, control) in value.match_indices(['\t', '\n']) {
        output.push_str(&value[start..index]);
        output.push_str(if control == "\t" { "\\t" } else { "\\n" });
        start = index + 1;
    }
    output.push_str(&value[start..]);
}

fn format_plan_float(value: f64, integral: bool) -> String {
    let mut output = String::new();
    write_plan_float(&mut output, value, integral);
    output
}

fn write_plan_float(output: &mut String, value: f64, integral: bool) {
    if value.is_nan() {
        output.push_str("NaN");
    } else if value == f64::INFINITY {
        output.push_str("+Inf");
    } else if value == f64::NEG_INFINITY {
        output.push_str("-Inf");
    } else if integral {
        write!(output, "{value:.0}").expect("writing to a String");
    } else {
        write!(output, "{value:.2}").expect("writing to a String");
    }
}

const NO_RUNTIME_TITLES: [&str; 6] = [
    "id",
    "estRows",
    "estCost",
    "task",
    "access object",
    "operator info",
];
const FULL_TITLES: [&str; 10] = [
    "id",
    "estRows",
    "estCost",
    "actRows",
    "task",
    "access object",
    "execution info",
    "operator info",
    "memory",
    "disk",
];

/// Decodes a protobuf binary plan into EXPLAIN ANALYZE's tabular display.
pub fn decode_binary_plan(plan: impl AsRef<[u8]>) -> std::result::Result<String, PlanCodecError> {
    let data = decode_explain_data(plan.as_ref())?;
    if data.discarded_due_to_too_long {
        return Ok(PLAN_DISCARDED_DECODED.to_owned());
    }
    let mut rows = Vec::new();
    decode_binary_operator(
        data.main
            .as_ref()
            .expect("binary plan has no main operator"),
        "",
        true,
        data.with_runtime_stats,
        false,
        &mut rows,
    );
    for operator in &data.ctes {
        decode_binary_operator(
            operator,
            "",
            true,
            data.with_runtime_stats,
            false,
            &mut rows,
        );
    }
    for operator in &data.subqueries {
        decode_binary_operator(
            operator,
            "",
            true,
            data.with_runtime_stats,
            false,
            &mut rows,
        );
    }
    if rows.is_empty() {
        return Ok(String::new());
    }

    let titles: &[&str] = if data.with_runtime_stats {
        &FULL_TITLES
    } else {
        &NO_RUNTIME_TITLES
    };
    let widths = calculate_max_field_lens(&rows, titles);
    let mut output = String::from("\n");
    write_binary_row(&mut output, titles.iter().copied(), &widths);
    for row in &rows {
        write_binary_row(&mut output, row.iter().map(String::as_str), &widths);
    }
    Ok(output)
}

/// Decodes rows selected by an EXPLAIN FOR CONNECTION output format.
pub fn decode_binary_plan_for_connection(
    plan: impl AsRef<[u8]>,
    format: &str,
    for_top_sql: bool,
) -> std::result::Result<Vec<Vec<String>>, PlanCodecError> {
    let data = decode_explain_data(plan.as_ref())?;
    if data.discarded_due_to_too_long {
        return Ok(Vec::new());
    }
    let brief = format == "brief";
    let mut rows = Vec::new();
    decode_binary_operator(
        data.main
            .as_ref()
            .expect("binary plan has no main operator"),
        "",
        true,
        data.with_runtime_stats,
        brief,
        &mut rows,
    );
    for operator in &data.ctes {
        decode_binary_operator(
            operator,
            "",
            true,
            data.with_runtime_stats,
            brief,
            &mut rows,
        );
    }
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let indices: &[usize] = match (data.with_runtime_stats && !for_top_sql, format) {
        (true, "brief" | "row") => &[0, 1, 3, 4, 5, 6, 7, 8, 9],
        (true, "plan_tree") => &[0, 2, 3, 4, 5, 6, 7, 8],
        (true, "verbose") => &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        (false, "brief" | "row") => &[0, 1, 3, 4, 5],
        (false, "plan_tree") => &[0, 2, 3, 4, 5],
        (false, "verbose") => &[0, 1, 2, 3, 4, 5],
        _ => &[],
    };
    Ok(rows
        .into_iter()
        .map(|row| indices.iter().map(|index| row[*index].clone()).collect())
        .collect())
}

fn decode_explain_data(plan: &[u8]) -> std::result::Result<ExplainData, PlanCodecError> {
    let bytes = decompress(plan)?;
    Ok(ExplainData::decode(bytes.as_slice())?)
}

fn format_protobuf_error(error: &prost::DecodeError) -> String {
    let message = error.to_string();
    let detail = message
        .strip_prefix("failed to decode Protobuf message: ")
        .unwrap_or(&message);
    if let Some(value) = detail.strip_prefix("invalid wire type value: ") {
        return format!("proto: illegal wireType {value}");
    }
    if matches!(detail, "buffer underflow" | "invalid varint") {
        return "unexpected EOF".to_owned();
    }
    format!("proto: {detail}")
}

fn calculate_max_field_lens(rows: &[Vec<String>], titles: &[&str]) -> Vec<usize> {
    let mut widths = vec![0; rows[0].len()];
    for row in rows {
        for (column, value) in row.iter().enumerate() {
            widths[column] = widths[column].max(value.chars().count());
        }
    }
    for (column, title) in titles.iter().enumerate() {
        widths[column] = widths[column].max(title.chars().count());
    }
    widths
}

fn write_binary_row<'a>(
    output: &mut String,
    fields: impl Iterator<Item = &'a str>,
    widths: &[usize],
) {
    for (column, value) in fields.enumerate() {
        output.push_str("| ");
        output.push_str(value);
        output.extend(std::iter::repeat_n(
            ' ',
            widths[column] - value.chars().count(),
        ));
        output.push(' ');
        if column + 1 == widths.len() {
            output.push_str("|\n");
        }
    }
}

fn decode_binary_operator(
    operator: &ExplainOperator,
    indent: &str,
    last_child: bool,
    runtime: bool,
    brief: bool,
    output: &mut Vec<Vec<String>>,
) {
    let labels = print_driver_side(&operator.labels);
    let name = if brief {
        &operator.brief_name
    } else {
        &operator.name
    };
    let id = pretty_identifier(&format!("{name}{labels}"), indent, last_child)
        .as_utf8()
        .expect("plan identifiers are valid UTF-8")
        .to_owned();
    let mut row = vec![
        id,
        format_plan_float(operator.est_rows, false),
        format_plan_float(operator.cost, false),
    ];
    if runtime {
        row.push((operator.act_rows as i64).to_string());
    }
    let mut task = TaskType::try_from(operator.task_type).map_or_else(
        |_| operator.task_type.to_string(),
        |task_type| task_type.as_str_name().to_owned(),
    );
    if operator.task_type != TaskType::Unknown as i32 && operator.task_type != TaskType::Root as i32
    {
        let store = StoreType::try_from(operator.store_type).map_or_else(
            |_| operator.store_type.to_string(),
            |store_type| store_type.as_str_name().to_owned(),
        );
        task.push('[');
        task.push_str(&store);
        task.push(']');
    }
    row.push(task);
    row.push(print_access_object(&operator.access_objects));
    if runtime {
        let mut execution = operator.root_basic_exec_info.clone();
        for value in [
            operator.root_group_exec_info.join(", "),
            operator.cop_exec_info.clone(),
        ] {
            if value.is_empty() {
                continue;
            }
            if !execution.is_empty() {
                execution.push_str(", ");
            }
            execution.push_str(&value);
        }
        row.push(execution);
    }
    row.push(if brief && !operator.brief_operator_info.is_empty() {
        operator.brief_operator_info.clone()
    } else {
        operator.operator_info.clone()
    });
    if runtime {
        row.push(if operator.memory_bytes < 0 {
            "N/A".to_owned()
        } else {
            format_bytes(operator.memory_bytes)
        });
        row.push(if operator.disk_bytes < 0 {
            "N/A".to_owned()
        } else {
            format_bytes(operator.disk_bytes)
        });
    }
    output.push(row);

    let mut children: Vec<&ExplainOperator> = operator.children.iter().collect();
    if children.len() == 2
        && children[0].labels.first() == Some(&(OperatorLabel::ProbeSide as i32))
        && children[1].labels.first() == Some(&(OperatorLabel::BuildSide as i32))
    {
        children.swap(0, 1);
    }
    let child_indent = indent_4_child(indent, last_child)
        .as_utf8()
        .expect("plan indentation is valid UTF-8")
        .to_owned();
    let last = children.len().saturating_sub(1);
    for (index, child) in children.into_iter().enumerate() {
        decode_binary_operator(child, &child_indent, index == last, runtime, brief, output);
    }
}

fn print_driver_side(labels: &[i32]) -> String {
    let mut output = String::new();
    for label in labels {
        match OperatorLabel::try_from(*label) {
            Ok(OperatorLabel::Empty) => {}
            Ok(OperatorLabel::BuildSide) => output.push_str("(Build)"),
            Ok(OperatorLabel::ProbeSide) => output.push_str("(Probe)"),
            Ok(OperatorLabel::SeedPart) => output.push_str("(Seed Part)"),
            Ok(OperatorLabel::RecursivePart) => output.push_str("(Recursive Part)"),
            Err(_) => {}
        }
    }
    output
}

fn print_dynamic_partition_object(object: &DynamicPartitionAccessObject) -> String {
    if object.all_partitions {
        "partition:all".to_owned()
    } else if object.partitions.is_empty() {
        "partition:dual".to_owned()
    } else {
        format!("partition:{}", object.partitions.join(","))
    }
}

fn print_access_object(objects: &[AccessObject]) -> String {
    let mut values = Vec::new();
    for object in objects {
        match object.access_object.as_ref() {
            Some(AccessObjectKind::DynamicPartitionObjects(dynamic)) => {
                if dynamic.objects.is_empty() {
                    return String::new();
                }
                if dynamic.objects.len() == 1 {
                    return print_dynamic_partition_object(&dynamic.objects[0]);
                }
                let value = dynamic
                    .objects
                    .iter()
                    .map(|access| {
                        format!(
                            "{} of {}",
                            print_dynamic_partition_object(access),
                            access.table
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                values.push(value);
            }
            Some(AccessObjectKind::ScanObject(scan)) => {
                let mut value = String::new();
                if !scan.table.is_empty() {
                    value.push_str("table:");
                    value.push_str(&scan.table);
                }
                if !scan.partitions.is_empty() {
                    value.push_str(", partition:");
                    value.push_str(&scan.partitions.join(","));
                }
                for index in &scan.indexes {
                    if index.is_clustered_index {
                        value.push_str(", clustered index:");
                    } else {
                        value.push_str(", index:");
                    }
                    value.push_str(&index.name);
                    value.push('(');
                    value.push_str(&index.cols.join(", "));
                    value.push(')');
                }
                values.push(value);
            }
            Some(AccessObjectKind::OtherObject(other)) => values.push(other.clone()),
            None => {}
        }
    }
    values.concat()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_id_changed() {
        let cases = [
            (TYPE_SELECTION, 1),
            (TYPE_SET, 2),
            (TYPE_PROJECTION, 3),
            (TYPE_AGGREGATION, 4),
            (TYPE_STREAM_AGG, 5),
            (TYPE_HASH_AGG, 6),
            (TYPE_SHOW, 7),
            (TYPE_JOIN, 8),
            (TYPE_UNION, 9),
            (TYPE_TABLE_SCAN, 10),
            (TYPE_MEM_TABLE_SCAN, 11),
            (TYPE_UNION_SCAN, 12),
            (TYPE_INDEX_SCAN, 13),
            (TYPE_SORT, 14),
            (TYPE_TOP_N, 15),
            (TYPE_LIMIT, 16),
            (TYPE_HASH_JOIN, 17),
            (TYPE_MERGE_JOIN, 18),
            (TYPE_INDEX_JOIN, 19),
            (TYPE_INDEX_MERGE_JOIN, 20),
            (TYPE_INDEX_HASH_JOIN, 21),
            (TYPE_APPLY, 22),
            (TYPE_MAX_ONE_ROW, 23),
            (TYPE_EXISTS, 24),
            (TYPE_TABLE_DUAL, 25),
            (TYPE_SELECT_LOCK, 26),
            (TYPE_INSERT, 27),
            (TYPE_UPDATE, 28),
            (TYPE_DELETE, 29),
            (TYPE_INDEX_LOOK_UP, 30),
            (TYPE_TABLE_READER, 31),
            (TYPE_INDEX_READER, 32),
            (TYPE_WINDOW, 33),
            (TYPE_TIKV_SINGLE_GATHER, 34),
            (TYPE_INDEX_MERGE, 35),
            (TYPE_POINT_GET, 36),
            (TYPE_SHOW_DDL_JOBS, 37),
            (TYPE_BATCH_POINT_GET, 38),
            (TYPE_CLUSTER_MEM_TABLE_READER, 39),
            (TYPE_DATA_SOURCE, 40),
            (TYPE_LOAD_DATA, 41),
            (TYPE_TABLE_SAMPLE, 42),
            (TYPE_TABLE_FULL_SCAN, 43),
            (TYPE_TABLE_RANGE_SCAN, 44),
            (TYPE_TABLE_ROW_ID_SCAN, 45),
            (TYPE_INDEX_FULL_SCAN, 46),
            (TYPE_INDEX_RANGE_SCAN, 47),
            (TYPE_EXCHANGE_RECEIVER, 48),
            (TYPE_EXCHANGE_SENDER, 49),
            (TYPE_CTE_FULL_SCAN, 50),
            (TYPE_CTE, 51),
            (TYPE_CTE_TABLE, 52),
            (TYPE_PARTITION_UNION, 53),
            (TYPE_SHUFFLE, 54),
            (TYPE_SHUFFLE_RECEIVER, 55),
            (TYPE_IMPORT_INTO, 59),
            (TYPE_LOCAL_INDEX_LOOK_UP, 61),
        ];

        for (plan_type, expected) in cases {
            assert_eq!(type_string_to_physical_id(plan_type), expected);
        }
    }

    #[test]
    fn reverse() {
        for id in 1..=61 {
            assert_eq!(
                type_string_to_physical_id(&physical_id_to_type_string(id)),
                id
            );
        }
    }

    #[test]
    fn analyze_plan_id_matches_go_master() {
        assert_eq!(TYPE_ANALYZE, "Analyze");
        assert_eq!(type_string_to_physical_id(TYPE_ANALYZE), 64);
        assert_eq!(physical_id_to_type_string(64), TYPE_ANALYZE);
        assert_eq!(physical_id_to_type_string(65), "UnknownPlanID65");
    }

    #[test]
    fn encode_task_type_matches_go() {
        let cases = [
            (true, 255, "0", "root"),
            (false, 0, "1_0", "cop[tikv]"),
            (false, 1, "1_1", "cop[tiflash]"),
            (false, 2, "1_2", "cop[tidb]"),
        ];
        for (is_root, store_type, encoded, decoded) in cases {
            assert_eq!(encode_task_type(is_root, store_type), encoded);
            assert_eq!(
                decode_task_type_bytes(encoded.as_bytes()).unwrap(),
                decoded.as_bytes()
            );
        }

        assert_eq!(decode_task_type_bytes(b"1").unwrap(), b"cop");
        assert!(decode_task_type_bytes(b"1_x").is_err());
    }

    #[test]
    fn decode_plan_aligns_missing_columns_and_preserves_bytes() {
        let raw = b"0\t31\t0\troot\n1\t1_\t1_1\t\xff\tlast\tstill\n1\t43\t1\tleaf\n";
        assert_eq!(
            decode_normalized_plan(raw).unwrap(),
            b"\tTableReader    \troot        \troot\t    \t\n\
              \t\xe2\x94\x9c\xe2\x94\x80Selection_   \tcop[tiflash]\t\xff   \tlast\tstill\n\
              \t\xe2\x94\x94\xe2\x94\x80TableFullScan\tcop         \tleaf\t    \t"
        );
        assert_eq!(
            decode_plan(compress(raw)).unwrap(),
            b"\tid             \ttask        \testRows\t    \t\n\
              \tTableReader    \troot        \troot   \t    \t\n\
              \t\xe2\x94\x9c\xe2\x94\x80Selection_   \tcop[tiflash]\t\xff      \tlast\tstill\n\
              \t\xe2\x94\x94\xe2\x94\x80TableFullScan\tcop         \tleaf   \t    \t"
        );
    }

    #[test]
    fn decode_discard_plan() {
        assert_eq!(
            decode_plan(PLAN_DISCARDED_ENCODED).unwrap(),
            PLAN_DISCARDED_DECODED.as_bytes()
        );
    }
}
