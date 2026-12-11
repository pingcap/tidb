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

//! Go `statement_ru_result_test.go`.

use super::*;
use crate::statement_ru_plan_walk::{
    calculate_statement_ru, StatementRuPlanInfo, StatementRuPlanKind, StatementRuWriteSnapshot,
};
use tidb_execdetails::runtime_stats::{RuntimeStatsColl, WriteRuntimeStats};
use tidb_kv::store_type::StoreType;
use tidb_planner::flat_plan::flatten_physical_plan;
use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, PhysicalDmlRoot, PhysicalPlan, PhysicalTableReader, PhysicalTableScan,
    PointGetPlan,
};

fn node(id: i32, tp: &str) -> BasePhysicalPlan {
    BasePhysicalPlan::with_id(id, tp, 0)
}

pub(super) fn table_reader(reader_id: i32, scan_id: i32) -> PhysicalPlan {
    PhysicalPlan::TableReader(PhysicalTableReader {
        base: node(reader_id, "TableReader"),
        table_plan: Some(Box::new(PhysicalPlan::TableScan(PhysicalTableScan {
            base: node(scan_id, "TableFullScan"),
            store_type: StoreType::TiKv,
            ..Default::default()
        }))),
        store_type: StoreType::TiKv,
        read_req_type: ReadReqType::Cop,
        ..Default::default()
    })
}

/// Go's `statementRUPointResponseStatsForTest`: a group that provides point
/// response stats.
struct PointResponseStatsForTest(tikv_client::PointResponseStats);

impl tidb_execdetails::RuntimeStats for PointResponseStatsForTest {
    fn string(&self) -> String {
        String::new()
    }
    fn merge(&mut self, other: &dyn tidb_execdetails::RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.0.merge(other.0);
        }
    }
    fn clone_box(&self) -> Box<dyn tidb_execdetails::RuntimeStats> {
        Box::new(Self(self.0))
    }
    fn tp(&self) -> i32 {
        tidb_execdetails::TP_RUNTIME_STATS_WITH_SNAPSHOT
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn point_response_stats(&self) -> Option<tikv_client::PointResponseStats> {
        Some(self.0)
    }
}

// Go TestStatementRUResultValueContracts: "calculator finalizes typed units
// without plan input" and "placeholder formula stays pinned".
#[test]
fn test_statement_ru_result_value_contracts_finalize() {
    let units = StmtUnits {
        cpu_work: 5.0,
        scan_bytes: 10.0,
        net_bytes: 20.0,
        frontend_compile_bytes: 15.0,
        hash_state_rows: 7.0,
        join_output_rows: 8.0,
        ..StmtUnits::default()
    };
    let calculator = StatementRuCalculator {
        units,
        ..StatementRuCalculator::default()
    };
    let (finalized, ok) = calculator.finalize();
    assert!(ok);
    assert_eq!(finalized.result, StmtResult { total_ru: 65.0 });
    assert_eq!(
        finalized.calibration_state,
        StatementRuCalibrationState::Incomplete
    );
    assert_eq!(
        tidb_resourcegroup_ruv2::calculate(units, tidb_resourcegroup_ruv2::default_weights()),
        Some(StmtResult { total_ru: 65.0 })
    );
}

// Go TestStatementRUResultValueContracts "write units and reporting
// snapshot": committed writes come from the snapshot even without RU v2
// metrics.
#[test]
fn test_statement_ru_result_value_contracts_write_units() {
    let units = StmtUnits {
        write_statement: 1.0,
        operator_num: 3.0,
        write_keys: 2.0,
        write_bytes: 100.0,
        ..StmtUnits::default()
    };
    assert_eq!(
        tidb_resourcegroup_ruv2::calculate(units, tidb_resourcegroup_ruv2::default_weights()),
        Some(StmtResult { total_ru: 106.0 })
    );
    assert_eq!(units.add(units).sub(units), units);

    let plan = PhysicalPlan::Dml(PhysicalDmlRoot {
        base: node(9, "Insert"),
        go_operator: "Insert".to_owned(),
        plan_id: 9,
        ..Default::default()
    });
    let coll = RuntimeStatsColl::new(None);
    coll.register_stats(9, Box::new(WriteRuntimeStats::default()));
    let flat = flatten_physical_plan(&plan, false, &[]);
    let metrics = tidb_execdetails::ruv2_metrics::RUV2Metrics::default();
    for metrics in [Some(&metrics), None] {
        let (finalized, ok) = calculate_statement_ru(
            &flat,
            StatementRuPlanInfo {
                kind: StatementRuPlanKind::Write,
                sql_type: "insert",
            },
            Some(&coll),
            metrics,
            StatementRuWriteSnapshot {
                keys: 3,
                bytes: 150,
            },
            StatementRuCalculationSetup::default(),
            true,
        );
        assert!(ok);
        assert_eq!(finalized.units.write_keys, 3.0);
        assert_eq!(finalized.units.write_bytes, 150.0);
        assert_eq!(finalized.units.write_statement, 1.0);
        assert_eq!(finalized.sql_type, "insert");
    }
}

// Go TestStatementRUBackendScanBytes.
#[test]
#[allow(clippy::cast_sign_loss)]
fn test_statement_ru_backend_scan_bytes() {
    for (name, total_keys, processed_keys, processed_bytes, total_bytes, want, valid) in [
        ("reported", 10_i64, 2_i64, 6_i64, 123_i64, 123.0, true),
        ("legacy fallback", 10, 2, 6, 0, 30.0, true),
        ("no processed keys", 10, 0, 0, 123, 123.0, true),
        ("only total bytes", 0, 0, 0, 123, 123.0, true),
        ("negative total", 10, 2, 6, -1, 0.0, false),
    ] {
        for point in [false, true] {
            let coll = RuntimeStatsColl::new(None);
            let plan = if point {
                let plan = PhysicalPlan::PointGet(PointGetPlan {
                    base: node(5, "Point_Get"),
                    ..Default::default()
                });
                let mut stats = tikv_client::PointResponseStats::default();
                stats.record_response(
                    Some(&tikv_client::proto::kvrpcpb::ScanDetailV2 {
                        total_versions: total_keys as u64,
                        processed_versions: processed_keys as u64,
                        processed_versions_size: processed_bytes as u64,
                        total_versions_size: total_bytes as u64,
                        ..Default::default()
                    }),
                    1,
                );
                coll.register_stats(5, Box::new(PointResponseStatsForTest(stats)));
                plan
            } else {
                coll.record_cop_stats(
                    2,
                    StoreType::TiKv,
                    Some(&tikv_client::util::ScanDetail {
                        total_keys,
                        processed_keys,
                        processed_keys_size: processed_bytes,
                        total_keys_size: total_bytes,
                        ..Default::default()
                    }),
                    Default::default(),
                    None,
                    None,
                );
                table_reader(1, 2)
            };
            let flat = flatten_physical_plan(&plan, false, &[]);
            let (finalized, ok) = calculate_statement_ru(
                &flat,
                StatementRuPlanInfo::default(),
                Some(&coll),
                None,
                StatementRuWriteSnapshot::default(),
                StatementRuCalculationSetup::default(),
                true,
            );
            assert_eq!(ok, valid, "{name} point={point}");
            if ok {
                assert_eq!(finalized.units.scan_bytes, want, "{name} point={point}");
            }
        }
    }
}

// Go `classifyStatementRUScanEvidence`'s fallback branches.
#[test]
fn test_classify_statement_ru_scan_evidence() {
    use StatementRuScanEvidenceState::{Invalid, Unavailable, Valid};
    for ((total_keys, processed_keys, processed_bytes, total_bytes), state, bytes) in [
        ((10, 2, 6, 0), Valid, 30.0),
        ((10, 0, 0, 0), Valid, 0.0),
        ((10, 0, 1, 0), Invalid, 0.0),
        ((0, 2, 6, 0), Unavailable, 0.0),
        ((10, 2, 0, 0), Unavailable, 0.0),
        ((-1, 2, 6, 0), Invalid, 0.0),
    ] {
        let evidence = classify_statement_ru_scan_evidence(
            total_keys,
            processed_keys,
            processed_bytes,
            total_bytes,
        );
        assert_eq!((evidence.state, evidence.scan_bytes), (state, bytes));
    }
}

#[test]
fn test_trim_statement_ru_explain_prefix() {
    assert_eq!(
        trim_statement_ru_explain_prefix("explain analyze format = ? select ?"),
        "select ?"
    );
    assert_eq!(
        trim_statement_ru_explain_prefix("explain analyze format = ru select ?"),
        "select ?"
    );
    assert_eq!(
        trim_statement_ru_explain_prefix("explain analyze format = ? "),
        "explain analyze format = ? "
    );
    assert_eq!(trim_statement_ru_explain_prefix("select ?"), "select ?");
}
