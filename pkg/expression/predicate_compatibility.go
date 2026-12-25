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

package expression

import (
	"reflect"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// IsPredicateCompatible checks the same deterministic single-table predicate
// built before and after a metadata-only column change. Both trees must use
// the same definition context and preserve column dependencies. The caller
// checks generated columns separately.
func IsPredicateCompatible(before, after Expression) bool {
	// A bare column still needs an implicit conversion to a truth value.
	change := predicateChange(before, after)
	return change == 0 || change == nullableBool
}

// A nonzero compatible change describes what the parent can observe even
// though evaluating the subtree on existing rows produces the same value.
type predicateTypeChange uint8

const (
	widensInteger predicateTypeChange = 1 << iota
	extendsVarchar
	dropsNotNull
	nullableBool // a comparison or logical result can now be NULL
	incompatible
)

func predicateChange(before, after Expression) predicateTypeChange {
	switch oldExpr := before.(type) {
	case *Column:
		newExpr, ok := after.(*Column)
		// UniqueID belongs to one build. ID identifies the underlying column.
		if !ok || oldExpr.ID == 0 || oldExpr.ID != newExpr.ID {
			return incompatible
		}
		return classifyPredicateTypeChange(oldExpr.RetType, newExpr.RetType)
	case *Constant:
		// Comparison refinement can change a literal even with folding disabled.
		if oldExpr.ConstLevel() != ConstStrict || !oldExpr.Equals(after) {
			return incompatible
		}
		return 0
	case *ScalarFunction:
		newExpr, ok := after.(*ScalarFunction)
		if !ok || oldExpr.FuncName.L != newExpr.FuncName.L ||
			reflect.TypeOf(oldExpr.Function) != reflect.TypeOf(newExpr.Function) {
			return incompatible
		}
		oldCharset, oldCollation := oldExpr.CharsetAndCollation()
		newCharset, newCollation := newExpr.CharsetAndCollation()
		oldArgs, newArgs := oldExpr.GetArgs(), newExpr.GetArgs()
		if oldCharset != newCharset || oldCollation != newCollation || len(oldArgs) != len(newArgs) {
			return incompatible
		}
		var inputs predicateTypeChange
		for i := range oldArgs {
			change := predicateChange(oldArgs[i], newArgs[i])
			if change == incompatible {
				return incompatible
			}
			inputs |= change
		}
		// The same function built with identical inputs needs no special rule.
		// In particular, widening a in ABS(a + b) stops at integer addition.
		if inputs == 0 {
			if !oldExpr.RetType.Equals(newExpr.RetType) {
				return incompatible
			}
			return 0
		}
		if inputs&^allowedPredicateChanges(oldExpr.Function) != 0 {
			return incompatible
		}
		change := classifyPredicateTypeChange(oldExpr.RetType, newExpr.RetType)
		if change == dropsNotNull && mysql.HasIsBooleanFlag(oldExpr.RetType.GetFlag()) {
			return nullableBool
		}
		return change
	default:
		return incompatible
	}
}

// Each signature admits only the listed changes to its arguments. A combined
// change (e.g. widening and dropping NOT NULL) must satisfy both rules.
func allowedPredicateChanges(fn builtinFunc) predicateTypeChange {
	switch fn.(type) {
	case *builtinArithmeticPlusIntSig, *builtinArithmeticMinusIntSig,
		*builtinArithmeticMultiplyIntSig, *builtinArithmeticMultiplyIntUnsignedSig:
		// These use 64-bit operands. Signedness and SQL mode must stay fixed.
		return widensInteger
	case *builtinEQIntSig, *builtinNEIntSig, *builtinNullEQIntSig,
		*builtinLTIntSig, *builtinLEIntSig, *builtinGTIntSig, *builtinGEIntSig:
		return widensInteger | dropsNotNull
	case *builtinEQStringSig, *builtinNEStringSig, *builtinNullEQStringSig,
		*builtinLTStringSig, *builtinLEStringSig, *builtinGTStringSig, *builtinGEStringSig:
		return extendsVarchar | dropsNotNull
	case *builtinIntIsNullSig:
		return widensInteger
	case *builtinStringIsNullSig:
		return extendsVarchar
	case *builtinLogicAndSig, *builtinLogicOrSig, *builtinUnaryNotIntSig:
		return nullableBool
	default:
		return 0
	}
}

func classifyPredicateTypeChange(before, after *types.FieldType) predicateTypeChange {
	if before.Equals(after) {
		return 0
	}
	// Normalize only the attributes covered by a rule. Equals below checks
	// all remaining attributes, including signedness, charset and collation.
	oldType, newType := *before, *after
	oldType.DelFlag(mysql.NoDefaultValueFlag)
	newType.DelFlag(mysql.NoDefaultValueFlag)
	var change predicateTypeChange
	oldTp, newTp := oldType.GetType(), newType.GetType()
	if mysql.IsIntegerType(oldTp) && mysql.IsIntegerType(newTp) {
		if mysql.DefaultLengthOfMysqlTypes[newTp] > mysql.DefaultLengthOfMysqlTypes[oldTp] {
			change |= widensInteger
			oldType.SetType(newTp)
			oldType.SetFlen(newType.GetFlen())
		}
	} else if oldTp == mysql.TypeVarchar && newTp == mysql.TypeVarchar {
		if newType.GetFlen() > oldType.GetFlen() {
			change |= extendsVarchar
			oldType.SetFlen(newType.GetFlen())
		}
	} else if !oldType.Equals(&newType) {
		return incompatible
	}
	if mysql.HasNotNullFlag(oldType.GetFlag()) && !mysql.HasNotNullFlag(newType.GetFlag()) {
		change |= dropsNotNull
		oldType.DelFlag(mysql.NotNullFlag)
	}
	if !oldType.Equals(&newType) {
		return incompatible
	}
	return change
}
