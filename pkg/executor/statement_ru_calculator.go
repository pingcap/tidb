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

package executor

import "github.com/pingcap/tidb/pkg/resourcegroup/ruv2"

// StatementUnits contains the raw work attributed to each execution engine.
type StatementUnits = ruv2.StatementUnits

// FormulaCalculator calculates statement RU from raw units.
// Calculate must be safe for concurrent use.
type FormulaCalculator interface {
	// Calculate returns an error when the units or the calculated result are invalid.
	// The returned engine values include any engine-specific formula adjustments.
	Calculate(units StatementUnits) (tidbRU, tikvRU, tiflashRU, totalRU float64, err error)
}

// StatementRUFormulaCalculator must be initialized during startup, before
// statement execution begins. It must not be replaced while statements execute.
var StatementRUFormulaCalculator FormulaCalculator

const (
	maxRUFormulaBytes = ruv2.MaxRUFormulaBytes
	maxRUFormulaDepth = ruv2.MaxRUFormulaDepth
)

var _ FormulaCalculator = (*ruv2.CompiledFormula)(nil)

// CompileFormula compiles the statement RU formulas into an immutable calculator.
func CompileFormula(tidb, tikv, tiflash, total string) (FormulaCalculator, error) {
	calculator, err := ruv2.CompileFormula(tidb, tikv, tiflash, total)
	if err != nil {
		return nil, err
	}
	return calculator, nil
}
