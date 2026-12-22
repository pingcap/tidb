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

//! Go `pkg/meta/masking` (`codec.go`): the one encoding of
//! `mysql.tidb_masking_policy` rows that DDL and the infoschema cache share.

#[cfg(test)]
use tidb_jemalloc as _;

mod expression;
pub use expression::check_expression_syntax;

use tidb_ast::{CiString, MaskingPolicyRestrictOps};
use tidb_datatype::Datum;
use tidb_model::{MaskingPolicyInfo, MaskingPolicyStatus, MaskingPolicyType, SchemaState};

#[cfg(test)]
mod codec_test;

/// Go `policyTableColumns`.
const POLICY_TABLE_COLUMNS: &str = "policy_id, policy_name, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by";

/// Go `SelectSQL`: the canonical policy read query in
/// [`decode_masking_policy_row`] order.
#[must_use]
pub fn select_sql() -> String {
    let mut query = String::from("SELECT ");
    query.push_str(POLICY_TABLE_COLUMNS);
    query.push_str(" FROM mysql.tidb_masking_policy");
    query
}

/// Go `row.GetString`: a string column's bytes.
fn get_string(row: &[Datum], index: usize) -> String {
    match &row[index] {
        Datum::String(text) => String::from_utf8_lossy(text.bytes()).into_owned(),
        Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        _ => String::new(),
    }
}

/// Go `row.GetInt64`.
fn get_int64(row: &[Datum], index: usize) -> i64 {
    match row[index] {
        Datum::Int(value) => value,
        Datum::UInt(value) => value as i64,
        _ => 0,
    }
}

/// Go `row.GetTime(index).GoTime(time.UTC)` of a non-NULL column.
fn get_utc_time(
    row: &[Datum],
    index: usize,
) -> Result<chrono::DateTime<chrono::FixedOffset>, String> {
    match &row[index] {
        Datum::Time(time) => time
            .clone()
            .go_time(&chrono::Utc)
            .map(|time| time.fixed_offset())
            .map_err(|error| error.to_string()),
        _ => Err("masking policy time is not a DATETIME".to_owned()),
    }
}

/// Go `DecodeMaskingPolicyRow`: one row of [`select_sql`].
///
/// # Errors
///
/// An unknown status or restrict option, or an audit time Go cannot hold.
pub fn decode_masking_policy_row(row: &[Datum]) -> Result<MaskingPolicyInfo, String> {
    let status = parse_masking_policy_status(&get_string(row, 8))?;
    let restrict_on = if matches!(row[10], Datum::Null) {
        String::new()
    } else {
        get_string(row, 10)
    };
    let restrict_ops = parse_masking_policy_restrict_ops(&restrict_on)?;
    let zero = MaskingPolicyInfo::default();
    // DATETIME has no zone. A fixed zone also accepts wall times inside
    // another node's DST gap without making the entire policy cache fail.
    let created_at = if matches!(row[11], Datum::Null) {
        zero.created_at
    } else {
        get_utc_time(row, 11)?
    };
    let updated_at = if matches!(row[12], Datum::Null) {
        zero.updated_at
    } else {
        get_utc_time(row, 12)?
    };
    let created_by = if matches!(row[13], Datum::Null) {
        String::new()
    } else {
        get_string(row, 13)
    };
    Ok(MaskingPolicyInfo {
        id: get_int64(row, 0),
        name: CiString::new(get_string(row, 1)),
        db_name: CiString::new(get_string(row, 2)),
        table_name: CiString::new(get_string(row, 3)),
        table_id: get_int64(row, 4),
        column_name: CiString::new(get_string(row, 5)),
        column_id: get_int64(row, 6),
        expression: get_string(row, 7),
        status,
        masking_type: parse_masking_policy_type(&get_string(row, 9)),
        restrict_ops,
        created_at,
        updated_at,
        created_by,
        state: SchemaState::PUBLIC,
        ..zero
    })
}

/// Go `parseMaskingPolicyStatus`.
fn parse_masking_policy_status(status: &str) -> Result<MaskingPolicyStatus, String> {
    match status.trim().to_uppercase().as_str() {
        "ENABLE" | "ENABLED" => Ok(MaskingPolicyStatus::ENABLE),
        "DISABLE" | "DISABLED" => Ok(MaskingPolicyStatus::DISABLE),
        _ => Err(format!("unknown masking policy status: {status}")),
    }
}

/// Go `parseMaskingPolicyType`: unknown types read as custom.
fn parse_masking_policy_type(tp: &str) -> MaskingPolicyType {
    let tp = MaskingPolicyType::new(&tp.trim().to_uppercase());
    if [
        MaskingPolicyType::FULL,
        MaskingPolicyType::PARTIAL,
        MaskingPolicyType::NULL,
        MaskingPolicyType::DATE,
        MaskingPolicyType::CUSTOM,
    ]
    .contains(&tp)
    {
        tp
    } else {
        MaskingPolicyType::CUSTOM
    }
}

/// Go `parseMaskingPolicyRestrictOps`.
fn parse_masking_policy_restrict_ops(restrict_on: &str) -> Result<MaskingPolicyRestrictOps, String> {
    let restrict_on = restrict_on.to_uppercase();
    let restrict_on = restrict_on.trim();
    let mut ops = MaskingPolicyRestrictOps::default();
    if restrict_on.is_empty() || restrict_on == "NONE" {
        return Ok(ops);
    }
    for token in restrict_on.split(',') {
        let trimmed = token.trim();
        if matches!(trimmed, "NONE" | "") {
            continue;
        }
        if !ops.insert_name(trimmed) {
            return Err(format!("unknown masking policy restrict option: {token}"));
        }
    }
    Ok(ops)
}

/// Go `RestrictOpsToString`: restricted operations in their canonical order.
#[must_use]
pub fn restrict_ops_to_string(ops: MaskingPolicyRestrictOps) -> String {
    if ops.is_empty() {
        return "NONE".to_owned();
    }
    ops.names().collect::<Vec<_>>().join(",")
}
