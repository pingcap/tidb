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

func TestDefaultWeights(t *testing.T) {
	if !DefaultWeights().valid() {
		t.Fatal("default statement weights should be valid")
	}
	if (StmtWeights{CPUWork: -1}).valid() {
		t.Fatal("negative statement weights should be invalid")
	}

	want := StmtWeights{
		CPUWork: 1, ScanByte: 1, NetByte: 1, FrontendCompileByte: 1,
		HashStateRow: 1, JoinOutputRow: 1, WriteStatement: 1,
		OperatorNum: 1, WriteKey: 1, WriteByte: 1,
	}
	if got := DefaultWeights(); !reflect.DeepEqual(got, want) {
		t.Fatalf("DefaultWeights() = %+v, want %+v", got, want)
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
	t.Run("relative expression premium", func(t *testing.T) {
		units := StmtUnits{CPUWork: 10, ExprUnits: ExprUnits{ExprLike: 1, ExprJSON: 2, ExprRegexp: 3, ExprHash: 4}}
		weights := StmtWeights{CPUWork: 2, ExprLikeExtraMultiplier: 1, ExprJSONExtraMultiplier: 3, ExprRegexpExtraMultiplier: 5, ExprHashExtraMultiplier: 7}
		const want = 2 * (10 + 1*1 + 2*3 + 3*5 + 4*7)
		if got, ok := Calculate(units, weights); !ok || got.TotalRU != want {
			t.Fatalf("Calculate() = %+v, %v, want %d RU", got, ok, want)
		}
		// Operator-local CPUWork can round down when subtracting subtree totals.
		units.CPUWork = math.Nextafter(10, 0)
		if !units.Valid() {
			t.Fatal("rounded operator CPU work must remain valid")
		}
	})

	units := StmtUnits{
		CPUWork: 1, ScanBytes: 2, NetBytes: 3, FrontendCompileBytes: 4,
		HashStateRows: 5, JoinOutputRows: 6, WriteStatement: 7,
		OperatorNum: 8, WriteKeys: 9, WriteBytes: 10,
	}
	weights := StmtWeights{
		CPUWork: 2, ScanByte: 3, NetByte: 4, FrontendCompileByte: 5,
		HashStateRow: 6, JoinOutputRow: 7, WriteStatement: 8,
		OperatorNum: 9, WriteKey: 10, WriteByte: 11,
	}

	got, ok := Calculate(units, weights)
	if !ok {
		t.Fatal("Calculate() rejected valid units and weights")
	}
	if want := (StmtResult{TotalRU: 440}); got != want {
		t.Fatalf("Calculate() = %+v, want %+v", got, want)
	}
}

func TestCalculateRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		units   StmtUnits
		weights StmtWeights
	}{
		{name: "negative expression count", units: StmtUnits{ExprUnits: ExprUnits{ExprJSON: -1}}, weights: DefaultWeights()},
		{name: "infinite extra multiplier", weights: StmtWeights{ExprRegexpExtraMultiplier: math.Inf(1)}},
		{name: "negative unit", units: StmtUnits{CPUWork: -1}, weights: DefaultWeights()},
		{name: "NaN unit", units: StmtUnits{ScanBytes: math.NaN()}, weights: DefaultWeights()},
		{name: "infinite unit", units: StmtUnits{WriteBytes: math.Inf(1)}, weights: DefaultWeights()},
		{name: "negative weight", weights: StmtWeights{CPUWork: -1}},
		{name: "NaN weight", weights: StmtWeights{ScanByte: math.NaN()}},
		{name: "infinite weight", weights: StmtWeights{WriteByte: math.Inf(1)}},
		{name: "infinite result", units: StmtUnits{CPUWork: math.MaxFloat64}, weights: StmtWeights{CPUWork: 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := Calculate(tt.units, tt.weights)
			if ok {
				t.Fatalf("Calculate() = %+v, true, want zero result and false", got)
			}
			if got != (StmtResult{}) {
				t.Fatalf("Calculate() result = %+v, want zero result", got)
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
	weights := DefaultWeights()
	result, ok := Calculate(units, weights)
	if !ok || result.TotalRU != 150 {
		t.Fatalf("default: %+v, %v", result, ok)
	}
	weights.CrossAZNetByte = 2
	result, ok = Calculate(units, weights)
	if !ok || result.TotalRU != 250 {
		t.Fatalf("cross-AZ: %+v, %v", result, ok)
	}
	if !units.Add(units).Sub(units).Valid() || units.Add(units).Sub(units) != units {
		t.Fatal("network unit arithmetic")
	}
	units.CrossAZNetBytes = 151
	if units.Valid() {
		t.Fatal("cross-AZ is a subset of total network bytes")
	}
	weights.CrossAZNetByte = -1
	if _, ok := Calculate(StmtUnits{}, weights); ok {
		t.Fatal("negative cross-AZ weight")
	}
}
