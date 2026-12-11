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

//! Go `pkg/resourcegroup/ruv2/model_test.go`.

use super::*;

#[test]
fn test_default_weights() {
    assert!(
        default_weights().valid(),
        "default statement weights should be valid"
    );
    assert!(
        !StmtWeights {
            cpu_work: -1.0,
            ..StmtWeights::default()
        }
        .valid(),
        "negative statement weights should be invalid"
    );
    let want = StmtWeights {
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
        ..StmtWeights::default()
    };
    assert_eq!(default_weights(), want);
}

#[test]
fn test_default_ddl_weights() {
    assert_eq!(
        default_ddl_weights(),
        DdlWeights {
            txn_kv_bytes: 1.0,
            ingest_kv_bytes: 1.0
        }
    );
    assert_eq!(default_ddl_weights().validate(), Ok(()));
    for (name, weights, want) in [
        (
            "negative txn KV bytes",
            DdlWeights {
                txn_kv_bytes: -1.0,
                ..DdlWeights::default()
            },
            "txn-kv-bytes must be finite and non-negative, got -1",
        ),
        (
            "NaN ingest KV bytes",
            DdlWeights {
                ingest_kv_bytes: f64::NAN,
                ..DdlWeights::default()
            },
            "ingest-kv-bytes must be finite and non-negative, got NaN",
        ),
        (
            "infinite ingest KV bytes",
            DdlWeights {
                ingest_kv_bytes: f64::INFINITY,
                ..DdlWeights::default()
            },
            "ingest-kv-bytes must be finite and non-negative, got +Inf",
        ),
    ] {
        assert_eq!(weights.validate(), Err(want.to_owned()), "{name}");
    }
}

#[test]
fn test_calculate() {
    let units = StmtUnits {
        cpu_work: 1.0,
        scan_bytes: 2.0,
        net_bytes: 3.0,
        frontend_compile_bytes: 4.0,
        hash_state_rows: 5.0,
        join_output_rows: 6.0,
        write_statement: 7.0,
        operator_num: 8.0,
        write_keys: 9.0,
        write_bytes: 10.0,
        ..StmtUnits::default()
    };
    let weights = StmtWeights {
        cpu_work: 2.0,
        scan_byte: 3.0,
        net_byte: 4.0,
        frontend_compile_byte: 5.0,
        hash_state_row: 6.0,
        join_output_row: 7.0,
        write_statement: 8.0,
        operator_num: 9.0,
        write_key: 10.0,
        write_byte: 11.0,
        ..StmtWeights::default()
    };
    assert_eq!(
        calculate(units, weights),
        Some(StmtResult { total_ru: 440.0 })
    );
}

#[test]
fn test_calculate_rejects_invalid_input() {
    for (name, units, weights) in [
        (
            "negative unit",
            StmtUnits {
                cpu_work: -1.0,
                ..StmtUnits::default()
            },
            default_weights(),
        ),
        (
            "NaN unit",
            StmtUnits {
                scan_bytes: f64::NAN,
                ..StmtUnits::default()
            },
            default_weights(),
        ),
        (
            "infinite unit",
            StmtUnits {
                write_bytes: f64::INFINITY,
                ..StmtUnits::default()
            },
            default_weights(),
        ),
        (
            "negative weight",
            StmtUnits::default(),
            StmtWeights {
                cpu_work: -1.0,
                ..StmtWeights::default()
            },
        ),
        (
            "NaN weight",
            StmtUnits::default(),
            StmtWeights {
                scan_byte: f64::NAN,
                ..StmtWeights::default()
            },
        ),
        (
            "infinite weight",
            StmtUnits::default(),
            StmtWeights {
                write_byte: f64::INFINITY,
                ..StmtWeights::default()
            },
        ),
        (
            "infinite result",
            StmtUnits {
                cpu_work: f64::MAX,
                ..StmtUnits::default()
            },
            StmtWeights {
                cpu_work: 2.0,
                ..StmtWeights::default()
            },
        ),
    ] {
        assert_eq!(calculate(units, weights), None, "{name}");
    }
}

#[test]
fn test_stmt_units_valid() {
    assert!(
        StmtUnits::default().valid(),
        "zero StmtUnits should be valid"
    );
    for (name, units) in [
        (
            "negative",
            StmtUnits {
                operator_num: -1.0,
                ..StmtUnits::default()
            },
        ),
        (
            "NaN",
            StmtUnits {
                hash_state_rows: f64::NAN,
                ..StmtUnits::default()
            },
        ),
        (
            "infinite",
            StmtUnits {
                join_output_rows: f64::NEG_INFINITY,
                ..StmtUnits::default()
            },
        ),
    ] {
        assert!(!units.valid(), "{name}: {units:?}");
    }
}

#[test]
fn test_stmt_units_arithmetic() {
    let left = StmtUnits {
        cpu_work: 1.0,
        scan_bytes: 2.0,
        net_bytes: 3.0,
        frontend_compile_bytes: 4.0,
        hash_state_rows: 5.0,
        join_output_rows: 6.0,
        write_statement: 7.0,
        operator_num: 8.0,
        write_keys: 9.0,
        write_bytes: 10.0,
        ..StmtUnits::default()
    };
    let right = StmtUnits {
        cpu_work: 10.0,
        scan_bytes: 9.0,
        net_bytes: 8.0,
        frontend_compile_bytes: 7.0,
        hash_state_rows: 6.0,
        join_output_rows: 5.0,
        write_statement: 4.0,
        operator_num: 3.0,
        write_keys: 2.0,
        write_bytes: 1.0,
        ..StmtUnits::default()
    };
    // Go checks Add does not mutate its receiver; the Rust receiver is a copy.
    let got = left.add(right);
    let want = StmtUnits {
        cpu_work: 11.0,
        scan_bytes: 11.0,
        net_bytes: 11.0,
        frontend_compile_bytes: 11.0,
        hash_state_rows: 11.0,
        join_output_rows: 11.0,
        write_statement: 11.0,
        operator_num: 11.0,
        write_keys: 11.0,
        write_bytes: 11.0,
        ..StmtUnits::default()
    };
    assert_eq!(got, want);
    assert_eq!(got.sub(right), left);
}

#[test]
fn test_cross_az_network() {
    let mut units = StmtUnits {
        net_bytes: 150.0,
        cross_az_net_bytes: 50.0,
        ..StmtUnits::default()
    };
    let mut weights = default_weights();
    assert_eq!(
        calculate(units, weights),
        Some(StmtResult { total_ru: 150.0 }),
        "default"
    );
    weights.cross_az_net_byte = 2.0;
    assert_eq!(
        calculate(units, weights),
        Some(StmtResult { total_ru: 250.0 }),
        "cross-AZ"
    );
    assert!(
        units.add(units).sub(units).valid() && units.add(units).sub(units) == units,
        "network unit arithmetic"
    );
    units.cross_az_net_bytes = 151.0;
    assert!(
        !units.valid(),
        "cross-AZ is a subset of total network bytes"
    );
    weights.cross_az_net_byte = -1.0;
    assert_eq!(
        calculate(StmtUnits::default(), weights),
        None,
        "negative cross-AZ weight"
    );
}
