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

package ruv2

import (
	"math"
	"reflect"
	"testing"
)

func TestZeroFormula(t *testing.T) {
	formula, err := CompileFormula("0", "0", "0", "0")
	if err != nil {
		t.Fatal(err)
	}
	units := StatementUnits{
		TiDB:    StmtUnits{CPUWork: 3},
		TiKV:    StmtUnits{ScanBytes: 5},
		TiFlash: StmtUnits{NetBytes: 7},
	}
	tidb, tikv, tiflash, total, err := formula.Calculate(units)
	if err != nil || tidb != 0 || tikv != 0 || tiflash != 0 || total != 0 {
		t.Fatalf("zero formula returned %v, %v, %v, %v, %v", tidb, tikv, tiflash, total, err)
	}
}

func TestDefaultDDLWeights(t *testing.T) {
	want := DDLWeights{
		TxnKVBytes:    1,
		IngestKVBytes: 1,
	}
	if got := DefaultDDLWeights(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DefaultDDLWeights() = %+v, want %+v", got, want)
	}
	if err := DefaultDDLWeights().Validate(); err != nil {
		t.Fatalf("DefaultDDLWeights().Validate() returned error: %v", err)
	}

	tests := []struct {
		name    string
		weights DDLWeights
		wantErr string
	}{
		{name: "negative txn KV bytes", weights: DDLWeights{TxnKVBytes: -1}, wantErr: "txn-kv-bytes must be finite and non-negative, got -1"},
		{name: "NaN ingest KV bytes", weights: DDLWeights{IngestKVBytes: math.NaN()}, wantErr: "ingest-kv-bytes must be finite and non-negative, got NaN"},
		{name: "infinite ingest KV bytes", weights: DDLWeights{IngestKVBytes: math.Inf(1)}, wantErr: "ingest-kv-bytes must be finite and non-negative, got +Inf"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.weights.Validate(); err == nil || err.Error() != tt.wantErr {
				t.Fatalf("DDLWeights.Validate() error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestCalculate(t *testing.T) {
	const expr = "2 * cpu_work + 3 * scan_bytes + 4 * net_bytes + 5 * frontend_compile_bytes + " +
		"6 * hash_state_rows + 7 * join_output_rows + 8 * write_statement + " +
		"9 * operator_num + 10 * write_keys + 11 * write_bytes"
	formula, err := CompileFormula("0", "0", "0", expr)
	if err != nil {
		t.Fatal(err)
	}
	units := StatementUnits{
		TiDB: StmtUnits{
			CPUWork: 1, FrontendCompileBytes: 4, HashStateRows: 5,
			JoinOutputRows: 6, WriteStatement: 7, OperatorNum: 8,
		},
		TiKV: StmtUnits{ScanBytes: 2, NetBytes: 3, WriteKeys: 9, WriteBytes: 10},
	}
	_, _, _, total, err := formula.Calculate(units)
	if err != nil || total != 440 {
		t.Fatalf("Calculate() returned %v, %v, want 440, nil", total, err)
	}
}

func TestCalculateRejectsInvalidInput(t *testing.T) {
	formula, err := CompileFormula("2 * cpu_work", "0", "0", "tidbRU")
	if err != nil {
		t.Fatal(err)
	}
	for name, units := range map[string]StmtUnits{
		"negative expression count": {ExprUnits: ExprUnits{ExprJSON: -1}},
		"negative unit":             {CPUWork: -1},
		"NaN unit":                  {ScanBytes: math.NaN()},
		"infinite unit":             {WriteBytes: math.Inf(1)},
		"infinite result":           {CPUWork: math.MaxFloat64},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, _, _, err := formula.Calculate(StatementUnits{TiDB: units}); err == nil {
				t.Fatalf("Calculate() accepted invalid input %+v", units)
			}
		})
	}
}

func TestStmtUnitsValid(t *testing.T) {
	if !(StmtUnits{}).Valid() {
		t.Fatal("zero StmtUnits should be valid")
	}
	for name, units := range map[string]StmtUnits{
		"negative": {OperatorNum: -1},
		"NaN":      {HashStateRows: math.NaN()},
		"infinite": {JoinOutputRows: math.Inf(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			if units.Valid() {
				t.Fatalf("StmtUnits.Valid() = true for %+v", units)
			}
		})
	}
}

func TestStmtUnitsArithmetic(t *testing.T) {
	left := StmtUnits{
		ExprUnits: ExprUnits{ExprLike: 1, ExprJSON: 2, ExprRegexp: 3, ExprHash: 4},
		CPUWork:   1, ScanBytes: 2, NetBytes: 3, FrontendCompileBytes: 4,
		HashStateRows: 5, JoinOutputRows: 6, WriteStatement: 7,
		OperatorNum: 8, WriteKeys: 9, WriteBytes: 10,
	}
	right := StmtUnits{
		ExprUnits: ExprUnits{ExprLike: 5, ExprJSON: 6, ExprRegexp: 7, ExprHash: 8},
		CPUWork:   10, ScanBytes: 9, NetBytes: 8, FrontendCompileBytes: 7,
		HashStateRows: 6, JoinOutputRows: 5, WriteStatement: 4,
		OperatorNum: 3, WriteKeys: 2, WriteBytes: 1,
	}

	leftBefore := left
	got := left.Add(right)
	if left != leftBefore {
		t.Fatalf("StmtUnits.Add() mutated its receiver: got %+v, want %+v", left, leftBefore)
	}

	want := StmtUnits{
		ExprUnits: ExprUnits{ExprLike: 6, ExprJSON: 8, ExprRegexp: 10, ExprHash: 12},
		CPUWork:   11, ScanBytes: 11, NetBytes: 11, FrontendCompileBytes: 11,
		HashStateRows: 11, JoinOutputRows: 11, WriteStatement: 11,
		OperatorNum: 11, WriteKeys: 11, WriteBytes: 11,
	}
	if got != want {
		t.Fatalf("StmtUnits.Add() = %+v, want %+v", got, want)
	}
	if got := got.Sub(right); got != left {
		t.Fatalf("StmtUnits.Sub() = %+v, want %+v", got, left)
	}
}

func TestCrossAZNetwork(t *testing.T) {
	units := StmtUnits{NetBytes: 150, CrossAZNetBytes: 50}
	formula, err := CompileFormula("0", "0", "net_bytes", "tiflashRU + 2 * cross_az_net_bytes")
	if err != nil {
		t.Fatal(err)
	}
	_, _, tiflash, total, err := formula.Calculate(StatementUnits{TiFlash: units})
	if err != nil || tiflash != 150 || total != 250 {
		t.Fatalf("cross-AZ formula returned %v, %v, %v", tiflash, total, err)
	}
	if !units.Add(units).Sub(units).Valid() || units.Add(units).Sub(units) != units {
		t.Fatal("network unit arithmetic")
	}
	units.CrossAZNetBytes = 151
	if units.Valid() {
		t.Fatal("cross-AZ is a subset of total network bytes")
	}
}

func BenchmarkCompiledFormulaCalculate(b *testing.B) {
	const linearAllUnits = "cpuwork * 1.5 + scanbyte * 0.125 + netbyte * 0.25 + crossaznetbyte * 0.5 + " +
		"frontendcompilebyte * 0.125 + hashstaterow * 2 + joinoutputrow * 3 + " +
		"writestatement * 4 + operatornum * 5 + writekey * 6 + writebyte * 0.0625 + " +
		"expr_like + expr_json + expr_regexp + expr_hash"
	units := StatementUnits{
		TiDB: StmtUnits{CPUWork: 128, FrontendCompileBytes: 192, HashStateRows: 24, OperatorNum: 4, WriteStatement: 1},
		TiKV: StmtUnits{ScanBytes: 16384, NetBytes: 4096, OperatorNum: 3, WriteKeys: 32, WriteBytes: 2048},
		TiFlash: StmtUnits{
			CPUWork: 640, ScanBytes: 32768, NetBytes: 8192, CrossAZNetBytes: 2048,
			HashStateRows: 64, JoinOutputRows: 128, OperatorNum: 5,
		},
	}
	for _, scenario := range []struct {
		name    string
		tidb    string
		tikv    string
		tiflash string
		total   string
	}{
		{name: "zero", tidb: "0", tikv: "0", tiflash: "0", total: "0"},
		{
			name:    "linear",
			tidb:    "cpuwork * 1.5",
			tikv:    "scanbyte * 0.125",
			tiflash: "(cpuwork + scanbyte) * 10",
			total:   "tidbRU + tikvRU + tiflashRU",
		},
		{
			name:    "linear-all-units",
			tidb:    linearAllUnits,
			tikv:    linearAllUnits,
			tiflash: linearAllUnits,
			total:   "tidbRU + tikvRU + tiflashRU",
		},
		{
			name:    "nonlinear",
			tidb:    "cpuwork * (1 + hashstaterow * 0.01) + frontendcompilebyte * 0.125",
			tikv:    "scanbyte * 0.125 + netbyte * (1 + operatornum * 0.01)",
			tiflash: "10 * (cpuwork + scanbyte * 0.125 + crossaznetbyte * 0.5) + hashstaterow * joinoutputrow * 0.01",
			total:   "tidbRU + tikvRU + tiflashRU + operatornum * operatornum",
		},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			calculator, err := CompileFormula(scenario.tidb, scenario.tikv, scenario.tiflash, scenario.total)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, _, _, err := calculator.Calculate(units); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
