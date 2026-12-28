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

// Package ruv2 defines raw statement units, RU formulas, and DDL weights.
package ruv2

import (
	"fmt"
	"math"
)

// ExprUnits counts heavy function occurrences multiplied by the modeled input rows.
type ExprUnits struct {
	ExprLike   float64
	ExprJSON   float64
	ExprRegexp float64
	ExprHash   float64
}

// StmtUnits contains the raw work measured for one statement RU calculation.
type StmtUnits struct {
	ExprUnits
	// WriteStatement is one for a write DML, including one affecting no rows.
	WriteStatement float64
	// OperatorNum counts chargeable plan occurrences, including pushed operators.
	OperatorNum float64
	// WriteKeys and WriteBytes describe committed TiKV payload. Explicit
	// transactions contribute these only on COMMIT, not on each DML.
	WriteKeys  float64
	WriteBytes float64
	// CPUWork is the sum of occurrence-local operator work from the supported
	// root and coprocessor operators in the flat plan.
	CPUWork float64
	// ScanBytes combines TiKV physical-byte estimates with TiFlash user_read_bytes,
	// preserving each producer's byte definition. Reader boundaries count each
	// request component's contribution once.
	ScanBytes float64
	// NetBytes is statement transport evidence, not operator attribution. It is
	// the finalized TiKV response-body and TiFlash remote connection byte counts.
	NetBytes float64
	// CrossAZNetBytes is the subset of NetBytes identified as cross-AZ TiFlash traffic.
	CrossAZNetBytes float64
	// FrontendCompileBytes is the UTF-8 byte length of the normalized SQL text,
	// or zero when the statement hits the plan cache.
	FrontendCompileBytes float64
	// HashStateRows measures constructed hash lookup or group state. TiFlash
	// contributions retain their producer's size definition: distinct keys,
	// build rows, or aggregation map entries, summed without normalization.
	HashStateRows float64
	// JoinOutputRows counts candidate pairs processed by root and MPP joins before
	// other conditions, excluding null-extension rows and pairs skipped by short
	// circuit. Root joins use executor runtime stats; MPP joins use TiFlash's
	// joined_rows counter. Missing evidence contributes zero.
	JoinOutputRows float64
}

// DDLWeights contains the coefficient for each DDL RU v2 byte unit.
type DDLWeights struct {
	TxnKVBytes    float64 `toml:"txn-kv-bytes" json:"txn-kv-bytes"`
	IngestKVBytes float64 `toml:"ingest-kv-bytes" json:"ingest-kv-bytes"`
}

// StmtResult contains the total RU calculated for a statement.
type StmtResult struct {
	TotalRU float64
}

// DefaultDDLWeights returns the deliberately uncalibrated DDL weights used by
// the current RU v2 model. They are placeholders, not billing values.
func DefaultDDLWeights() DDLWeights {
	return DDLWeights{
		TxnKVBytes:    1,
		IngestKVBytes: 1,
	}
}

// Validate checks that every DDL weight is finite and nonnegative.
func (weights DDLWeights) Validate() error {
	for _, weight := range []struct {
		name  string
		value float64
	}{
		{"txn-kv-bytes", weights.TxnKVBytes},
		{"ingest-kv-bytes", weights.IngestKVBytes},
	} {
		if !validValues(weight.value) {
			return fmt.Errorf("%s must be finite and non-negative, got %v", weight.name, weight.value)
		}
	}
	return nil
}

// Valid checks that all units are finite and nonnegative and that cross-AZ
// traffic does not exceed total network traffic.
func (units StmtUnits) Valid() bool {
	return units.CrossAZNetBytes <= units.NetBytes && validValues(
		units.CrossAZNetBytes,
		units.CPUWork,
		units.ExprLike,
		units.ExprJSON,
		units.ExprRegexp,
		units.ExprHash,
		units.ScanBytes,
		units.NetBytes,
		units.FrontendCompileBytes,
		units.HashStateRows,
		units.JoinOutputRows,
		units.WriteStatement,
		units.OperatorNum,
		units.WriteKeys,
		units.WriteBytes,
	)
}

func validValues(values ...float64) bool {
	for _, value := range values {
		if value < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
	}
	return true
}

// Add returns the field-by-field sum of units and other. Validation is
// intentionally left to Valid or CompiledFormula.Calculate.
func (units StmtUnits) Add(other StmtUnits) StmtUnits {
	units.ExprLike += other.ExprLike
	units.ExprJSON += other.ExprJSON
	units.ExprRegexp += other.ExprRegexp
	units.ExprHash += other.ExprHash
	units.CPUWork += other.CPUWork
	units.ScanBytes += other.ScanBytes
	units.NetBytes += other.NetBytes
	units.CrossAZNetBytes += other.CrossAZNetBytes
	units.FrontendCompileBytes += other.FrontendCompileBytes
	units.HashStateRows += other.HashStateRows
	units.JoinOutputRows += other.JoinOutputRows
	units.WriteStatement += other.WriteStatement
	units.OperatorNum += other.OperatorNum
	units.WriteKeys += other.WriteKeys
	units.WriteBytes += other.WriteBytes
	return units
}

// Sub subtracts other from units field by field. Validation is intentionally
// left to Valid or CompiledFormula.Calculate.
func (units StmtUnits) Sub(other StmtUnits) StmtUnits {
	units.ExprLike -= other.ExprLike
	units.ExprJSON -= other.ExprJSON
	units.ExprRegexp -= other.ExprRegexp
	units.ExprHash -= other.ExprHash
	units.CPUWork -= other.CPUWork
	units.ScanBytes -= other.ScanBytes
	units.NetBytes -= other.NetBytes
	units.CrossAZNetBytes -= other.CrossAZNetBytes
	units.FrontendCompileBytes -= other.FrontendCompileBytes
	units.HashStateRows -= other.HashStateRows
	units.JoinOutputRows -= other.JoinOutputRows
	units.WriteStatement -= other.WriteStatement
	units.OperatorNum -= other.OperatorNum
	units.WriteKeys -= other.WriteKeys
	units.WriteBytes -= other.WriteBytes
	return units
}
