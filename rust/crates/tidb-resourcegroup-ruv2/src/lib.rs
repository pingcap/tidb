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

//! Go `pkg/resourcegroup/ruv2`: the raw units and weighting model used to
//! calculate RU v3 (`model.go`) and the configured formulas (`formula.go`), at
//! Go master 51bb5e8ece9, d2ee89f32e2 and a2188e086a2.

#[cfg(test)]
use tidb_jemalloc as _;

use serde::{Deserialize, Serialize};

mod formula;
mod formula_parser;
pub use formula::{
    compile_formula, CompiledFormula, StatementRu, StatementUnits, MAX_RU_FORMULA_BYTES, MAX_RU_FORMULA_DEPTH,
};

/// Go `ExprUnits`: the evaluations of the expression families priced apart
/// from the common expression work.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExprUnits {
    /// Go `ExprLike`.
    pub like: f64,
    /// Go `ExprJSON`.
    pub json: f64,
    /// Go `ExprRegexp`.
    pub regexp: f64,
    /// Go `ExprHash`.
    pub hash: f64,
}

impl ExprUnits {
    /// The field-by-field sum.
    #[must_use]
    pub fn add(mut self, other: ExprUnits) -> ExprUnits {
        self.like += other.like;
        self.json += other.json;
        self.regexp += other.regexp;
        self.hash += other.hash;
        self
    }

    /// The field-by-field difference.
    #[must_use]
    pub fn sub(mut self, other: ExprUnits) -> ExprUnits {
        self.like -= other.like;
        self.json -= other.json;
        self.regexp -= other.regexp;
        self.hash -= other.hash;
        self
    }
}

/// Go `StmtUnits`: the raw work measured for one RU v3 calculation.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StmtUnits {
    /// Go's embedded `ExprUnits`.
    pub expr: ExprUnits,
    /// One for a write DML, including one affecting no rows.
    pub write_statement: f64,
    /// Chargeable plan occurrences, including pushed operators.
    pub operator_num: f64,
    /// Committed TiKV payload keys. Explicit transactions contribute these
    /// only on COMMIT, not on each DML.
    pub write_keys: f64,
    /// Committed TiKV payload bytes.
    pub write_bytes: f64,
    /// The sum of occurrence-local operator work from the supported root and
    /// coprocessor operators in the flat plan.
    pub cpu_work: f64,
    /// TiKV physical-byte estimates plus TiFlash `user_read_bytes`, each
    /// producer's byte definition preserved; a reader boundary counts each
    /// request component's contribution once.
    pub scan_bytes: f64,
    /// Statement transport evidence (finalized TiKV response-body and TiFlash
    /// remote connection byte counts), not operator attribution.
    pub net_bytes: f64,
    /// The subset of `net_bytes` identified as cross-AZ TiFlash traffic.
    pub cross_az_net_bytes: f64,
    /// The UTF-8 byte length of the normalized SQL text, or zero when the
    /// statement hits the plan cache.
    pub frontend_compile_bytes: f64,
    /// Constructed hash lookup or group state; TiFlash contributions keep
    /// their producer's size definition, summed without normalization.
    pub hash_state_rows: f64,
    /// Candidate pairs root and MPP joins process before other conditions,
    /// excluding null-extension rows and short-circuited pairs.
    pub join_output_rows: f64,
}

/// Go `StmtWeights`: the coefficient for each RU v3 raw unit. Decoding fills
/// absent keys from [`default_weights`], as Go decodes into the default
/// config; `Default` is Go's zero value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default = "default_weights")]
pub struct StmtWeights {
    /// Reserved for an additional cross-AZ charge; Go tags it `toml:"-"
    /// json:"-"`, so it never appears in configuration.
    #[serde(skip)]
    pub cross_az_net_byte: f64,
    /// Go `CPUWork` (`cpu-work`).
    #[serde(rename = "cpu-work")]
    pub cpu_work: f64,
    /// Go `ScanByte` (`scan-byte`).
    #[serde(rename = "scan-byte")]
    pub scan_byte: f64,
    /// Go `NetByte` (`net-byte`).
    #[serde(rename = "net-byte")]
    pub net_byte: f64,
    /// Go `FrontendCompileByte` (`frontend-compile-byte`).
    #[serde(rename = "frontend-compile-byte")]
    pub frontend_compile_byte: f64,
    /// Go `HashStateRow` (`hash-state-row`).
    #[serde(rename = "hash-state-row")]
    pub hash_state_row: f64,
    /// Go `JoinOutputRow` (`join-output-row`).
    #[serde(rename = "join-output-row")]
    pub join_output_row: f64,
    /// Go `WriteStatement` (`write-statement`).
    #[serde(rename = "write-statement")]
    pub write_statement: f64,
    /// Go `OperatorNum` (`operator-num`).
    #[serde(rename = "operator-num")]
    pub operator_num: f64,
    /// Go `WriteKey` (`write-key`).
    #[serde(rename = "write-key")]
    pub write_key: f64,
    /// Go `WriteByte` (`write-byte`).
    #[serde(rename = "write-byte")]
    pub write_byte: f64,
}

/// Go `DDLWeights`: the coefficient for each DDL RU v2 byte unit. Decoding
/// fills absent keys from [`default_ddl_weights`]; `Default` is Go's zero
/// value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default = "default_ddl_weights")]
pub struct DdlWeights {
    /// Go `TxnKVBytes` (`txn-kv-bytes`).
    #[serde(rename = "txn-kv-bytes")]
    pub txn_kv_bytes: f64,
    /// Go `IngestKVBytes` (`ingest-kv-bytes`).
    #[serde(rename = "ingest-kv-bytes")]
    pub ingest_kv_bytes: f64,
}

/// Go `StmtResult`: the weighted RU v3 total.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StmtResult {
    /// Go `TotalRU`.
    pub total_ru: f64,
}

/// Go `DefaultWeights`: the deliberately uncalibrated weights of the current
/// RU v3 model -- placeholders, not billing values.
#[must_use]
pub fn default_weights() -> StmtWeights {
    StmtWeights {
        cross_az_net_byte: 0.0,
        cpu_work: 1.0,
        scan_byte: 1.0,
        net_byte: 1.0,
        frontend_compile_byte: 1.0,
        hash_state_row: 1.0,
        join_output_row: 1.0,
        write_statement: 1.0,
        operator_num: 1.0,
        write_key: 1.0,
        write_byte: 1.0,
    }
}

/// Go `DefaultDDLWeights`: the deliberately uncalibrated DDL weights of the
/// current RU v2 model -- placeholders, not billing values.
#[must_use]
pub fn default_ddl_weights() -> DdlWeights {
    DdlWeights { txn_kv_bytes: 1.0, ingest_kv_bytes: 1.0 }
}

/// Go's `fmt.Errorf("%s must be finite and non-negative, got %v", ...)`.
fn invalid_weight(name: &str, value: f64) -> String {
    format!(
        "{name} must be finite and non-negative, got {}",
        tidb_goruntime::go_strconv::format_float(value, b'g', -1, 64)
    )
}

impl DdlWeights {
    /// Go `DDLWeights.Validate`: every DDL weight is finite and nonnegative.
    ///
    /// # Errors
    /// The first invalid weight, in Go's message.
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [("txn-kv-bytes", self.txn_kv_bytes), ("ingest-kv-bytes", self.ingest_kv_bytes)] {
            if !valid_values(&[value]) {
                return Err(invalid_weight(name, value));
            }
        }
        Ok(())
    }
}

impl StmtUnits {
    /// Go `StmtUnits.Valid`: every raw unit is finite and nonnegative, and
    /// cross-AZ bytes are a subset of the network bytes.
    #[must_use]
    pub fn valid(&self) -> bool {
        self.cross_az_net_bytes <= self.net_bytes
            && valid_values(&[
                self.cross_az_net_bytes,
                self.cpu_work,
                self.scan_bytes,
                self.net_bytes,
                self.frontend_compile_bytes,
                self.hash_state_rows,
                self.join_output_rows,
                self.write_statement,
                self.operator_num,
                self.write_keys,
                self.write_bytes,
                self.expr.like,
                self.expr.json,
                self.expr.regexp,
                self.expr.hash,
            ])
    }

    /// Go `StmtUnits.Add`: the field-by-field sum; validation is left to
    /// [`Self::valid`] or [`calculate`].
    #[must_use]
    pub fn add(mut self, other: StmtUnits) -> StmtUnits {
        self.expr = self.expr.add(other.expr);
        self.cpu_work += other.cpu_work;
        self.scan_bytes += other.scan_bytes;
        self.net_bytes += other.net_bytes;
        self.cross_az_net_bytes += other.cross_az_net_bytes;
        self.frontend_compile_bytes += other.frontend_compile_bytes;
        self.hash_state_rows += other.hash_state_rows;
        self.join_output_rows += other.join_output_rows;
        self.write_statement += other.write_statement;
        self.operator_num += other.operator_num;
        self.write_keys += other.write_keys;
        self.write_bytes += other.write_bytes;
        self
    }

    /// Go `StmtUnits.Sub`: the field-by-field difference; validation is left
    /// to [`Self::valid`] or [`calculate`].
    #[must_use]
    pub fn sub(mut self, other: StmtUnits) -> StmtUnits {
        self.expr = self.expr.sub(other.expr);
        self.cpu_work -= other.cpu_work;
        self.scan_bytes -= other.scan_bytes;
        self.net_bytes -= other.net_bytes;
        self.cross_az_net_bytes -= other.cross_az_net_bytes;
        self.frontend_compile_bytes -= other.frontend_compile_bytes;
        self.hash_state_rows -= other.hash_state_rows;
        self.join_output_rows -= other.join_output_rows;
        self.write_statement -= other.write_statement;
        self.operator_num -= other.operator_num;
        self.write_keys -= other.write_keys;
        self.write_bytes -= other.write_bytes;
        self
    }
}

impl StmtWeights {
    /// Go `StmtWeights.valid`.
    fn valid(&self) -> bool {
        valid_values(&[
            self.cross_az_net_byte,
            self.cpu_work,
            self.scan_byte,
            self.net_byte,
            self.frontend_compile_byte,
            self.hash_state_row,
            self.join_output_row,
            self.write_statement,
            self.operator_num,
            self.write_key,
            self.write_byte,
        ])
    }

    /// Go `StmtWeights.Validate`: every weight is finite and nonnegative.
    ///
    /// # Errors
    /// The first invalid weight, in Go's order and message.
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("cpu-work", self.cpu_work),
            ("scan-byte", self.scan_byte),
            ("net-byte", self.net_byte),
            ("cross-az-net-byte", self.cross_az_net_byte),
            ("frontend-compile-byte", self.frontend_compile_byte),
            ("hash-state-row", self.hash_state_row),
            ("join-output-row", self.join_output_row),
            ("write-statement", self.write_statement),
            ("operator-num", self.operator_num),
            ("write-key", self.write_key),
            ("write-byte", self.write_byte),
        ] {
            if !valid_values(&[value]) {
                return Err(invalid_weight(name, value));
            }
        }
        Ok(())
    }
}

/// Go `validValues`.
fn valid_values(values: &[f64]) -> bool {
    values.iter().all(|value| !(*value < 0.0 || value.is_nan() || value.is_infinite()))
}

/// Go `Calculate`: applies `weights` to `units`; `None` for invalid input or
/// an invalid weighted result.
#[must_use]
pub fn calculate(units: StmtUnits, weights: StmtWeights) -> Option<StmtResult> {
    if !units.valid() || !weights.valid() {
        return None;
    }
    let total_ru = weights.cpu_work * units.cpu_work
        + weights.scan_byte * units.scan_bytes
        + weights.net_byte * units.net_bytes
        + weights.cross_az_net_byte * units.cross_az_net_bytes
        + weights.frontend_compile_byte * units.frontend_compile_bytes
        + weights.hash_state_row * units.hash_state_rows
        + weights.join_output_row * units.join_output_rows
        + weights.write_statement * units.write_statement
        + weights.operator_num * units.operator_num
        + weights.write_key * units.write_keys
        + weights.write_byte * units.write_bytes;
    valid_values(&[total_ru]).then_some(StmtResult { total_ru })
}

#[cfg(test)]
mod tests;
