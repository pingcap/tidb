// Copyright 2016 PingCAP, Inc.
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
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/set"
	"github.com/pingcap/tidb/pkg/util/stringutil"
	"github.com/pingcap/tipb/go-tipb"
)

var (
	_ functionClass = &inFunctionClass{}
	_ functionClass = &rowFunctionClass{}
	_ functionClass = &setVarFunctionClass{}
	_ functionClass = &getIntVarFunctionClass{}
	_ functionClass = &getRealVarFunctionClass{}
	_ functionClass = &getDecimalVarFunctionClass{}
	_ functionClass = &getTimeVarFunctionClass{}
	_ functionClass = &getStringVarFunctionClass{}
	_ functionClass = &lockFunctionClass{}
	_ functionClass = &releaseLockFunctionClass{}
	_ functionClass = &valuesFunctionClass{}
	_ functionClass = &bitCountFunctionClass{}
	_ functionClass = &getParamFunctionClass{}

	_ functionClass = &setProcedureVarFunctionClass{}
	_ functionClass = &getProcedureIntVarFunctionClass{}
	_ functionClass = &getProcedureRealVarFunctionClass{}
	_ functionClass = &getProcedureDecimalVarFunctionClass{}
	_ functionClass = &getProcedureTimeVarFunctionClass{}
	_ functionClass = &getProcedureDurationVarFunctionClass{}
	_ functionClass = &getProcedureStringVarFunctionClass{}
)

var (
	_ builtinFunc = &builtinSleepSig{}
	_ builtinFunc = &builtinInIntSig{}
	_ builtinFunc = &builtinInStringSig{}
	_ builtinFunc = &builtinInDecimalSig{}
	_ builtinFunc = &builtinInRealSig{}
	_ builtinFunc = &builtinInTimeSig{}
	_ builtinFunc = &builtinInDurationSig{}
	_ builtinFunc = &builtinInJSONSig{}
	_ builtinFunc = &builtinInVectorFloat32Sig{}
	_ builtinFunc = &builtinRowSig{}
	_ builtinFunc = &builtinSetStringVarSig{}
	_ builtinFunc = &builtinSetIntVarSig{}
	_ builtinFunc = &builtinSetRealVarSig{}
	_ builtinFunc = &builtinSetDecimalVarSig{}
	_ builtinFunc = &builtinGetStringVarSig{}
	_ builtinFunc = &builtinGetIntVarSig{}
	_ builtinFunc = &builtinGetRealVarSig{}
	_ builtinFunc = &builtinGetDecimalVarSig{}
	_ builtinFunc = &builtinGetTimeVarSig{}
	_ builtinFunc = &builtinLockSig{}
	_ builtinFunc = &builtinReleaseLockSig{}
	_ builtinFunc = &builtinValuesIntSig{}
	_ builtinFunc = &builtinValuesRealSig{}
	_ builtinFunc = &builtinValuesDecimalSig{}
	_ builtinFunc = &builtinValuesStringSig{}
	_ builtinFunc = &builtinValuesTimeSig{}
	_ builtinFunc = &builtinValuesDurationSig{}
	_ builtinFunc = &builtinValuesJSONSig{}
	_ builtinFunc = &builtinBitCountSig{}
	_ builtinFunc = &builtinGetParamStringSig{}

	_ builtinFunc = &builtinSetProcedureStringVarSig{}
	_ builtinFunc = &builtinSetProcedureIntVarSig{}
	_ builtinFunc = &builtinSetProcedureRealVarSig{}
	_ builtinFunc = &builtinSetProcedureDecimalVarSig{}
	_ builtinFunc = &builtinSetProcedureTimeVarSig{}
	_ builtinFunc = &builtinGetProcedureStringVarSig{}
	_ builtinFunc = &builtinGetProcedureIntVarSig{}
	_ builtinFunc = &builtinGetProcedureRealVarSig{}
	_ builtinFunc = &builtinGetProcedureDecimalVarSig{}
	_ builtinFunc = &builtinGetProcedureTimeVarSig{}
	_ builtinFunc = &builtinGetProcedureDurationVarSig{}
)

// UpdateVariableVar converts data types like columns.
// It's initialized at `tidb/pkg/planner/core/procedure_sp.go`.
var UpdateVariableVar func(name string, val types.Datum, sessVars *variable.SessionVars) error

type inFunctionClass struct {
	baseFunctionClass
}

func (c *inFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	args, err = c.verifyArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	argTps := make([]types.EvalType, len(args))
	for i := range args {
		argTps[i] = args[0].GetType(ctx.GetEvalCtx()).EvalType()
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, argTps...)
	if err != nil {
		return nil, err
	}
	for i := 1; i < len(args); i++ {
		DisableParseJSONFlag4Expr(ctx.GetEvalCtx(), args[i])
	}
	bf.tp.SetFlen(1)
	switch args[0].GetType(ctx.GetEvalCtx()).EvalType() {
	case types.ETInt:
		inInt := builtinInIntSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inInt.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inInt, err
		}
		sig = &inInt
		sig.setPbCode(tipb.ScalarFuncSig_InInt)
	case types.ETString:
		inStr := builtinInStringSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inStr.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inStr, err
		}
		sig = &inStr
		sig.setPbCode(tipb.ScalarFuncSig_InString)
	case types.ETReal:
		inReal := builtinInRealSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inReal.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inReal, err
		}
		sig = &inReal
		sig.setPbCode(tipb.ScalarFuncSig_InReal)
	case types.ETDecimal:
		inDecimal := builtinInDecimalSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inDecimal.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inDecimal, err
		}
		sig = &inDecimal
		sig.setPbCode(tipb.ScalarFuncSig_InDecimal)
	case types.ETDatetime, types.ETTimestamp:
		inTime := builtinInTimeSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inTime.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inTime, err
		}
		sig = &inTime
		sig.setPbCode(tipb.ScalarFuncSig_InTime)
	case types.ETDuration:
		inDuration := builtinInDurationSig{baseInSig: baseInSig{baseBuiltinFunc: bf}}
		err := inDuration.buildHashMapForConstArgs(ctx)
		if err != nil {
			return &inDuration, err
		}
		sig = &inDuration
		sig.setPbCode(tipb.ScalarFuncSig_InDuration)
	case types.ETJson:
		sig = &builtinInJSONSig{baseBuiltinFunc: bf}
		sig.setPbCode(tipb.ScalarFuncSig_InJson)
	case types.ETVectorFloat32:
		sig = &builtinInVectorFloat32Sig{baseBuiltinFunc: bf}
		// sig.setPbCode(tipb.ScalarFuncSig_InVectorFloat32)
	default:
		return nil, errors.Errorf("%s is not supported for IN()", args[0].GetType(ctx.GetEvalCtx()).EvalType())
	}
	return sig, nil
}

func (c *inFunctionClass) verifyArgs(ctx BuildContext, args []Expression) ([]Expression, error) {
	columnType := args[0].GetType(ctx.GetEvalCtx())
	validatedArgs := make([]Expression, 0, len(args))
	for _, arg := range args {
		if constant, ok := arg.(*Constant); ok {
			switch {
			case columnType.GetType() == mysql.TypeBit && constant.Value.Kind() == types.KindInt64:
				if constant.Value.GetInt64() < 0 {
					if MaybeOverOptimized4PlanCache(ctx, args) {
						ctx.SetSkipPlanCache(fmt.Sprintf("Bit Column in (%v)", constant.Value.GetInt64()))
					}
					continue
				}
			}
		}
		validatedArgs = append(validatedArgs, arg)
	}
	err := c.baseFunctionClass.verifyArgs(validatedArgs)
	return validatedArgs, err
}

// nolint:structcheck
type baseInSig struct {
	baseBuiltinFunc
	// nonConstArgsIdx stores the indices of non-constant args in the baseBuiltinFunc.args (the first arg is not included).
	// It works with builtinInXXXSig.hashset to accelerate 'eval'.
	nonConstArgsIdx []int
	hasNull         bool

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

// inIntHashKey preserves mathematical integer equality, not just the i64 bit pattern.
// Nonnegative signed and unsigned values are equivalent; negative bit patterns are not.
type inIntHashKey struct {
	value    int64
	unsigned bool
}

func makeInIntHashKey(value int64, unsigned bool) inIntHashKey {
	return inIntHashKey{value: value, unsigned: value < 0 && unsigned}
}

// builtinInIntSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInIntSig struct {
	baseInSig
	hashSet map[inIntHashKey]struct{}

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInIntSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = make(map[inIntHashKey]struct{}, len(b.args)-1)

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalInt(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}
			// Only prune constants that represent the same mathematical integer.
			key := makeInIntHashKey(val, mysql.HasUnsignedFlag(b.args[i].GetType(ctx.GetEvalCtx()).GetFlag()))
			if _, exists := b.hashSet[key]; !exists {
				b.hashSet[key] = struct{}{}
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInIntSig) Clone() builtinFunc {
	newSig := &builtinInIntSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInIntSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalInt(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	isUnsigned0 := mysql.HasUnsignedFlag(b.args[0].GetType(ctx).GetFlag())

	args := b.args[1:]
	if len(b.hashSet) != 0 {
		if _, ok := b.hashSet[makeInIntHashKey(arg0, isUnsigned0)]; ok {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalInt(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		isUnsigned := mysql.HasUnsignedFlag(arg.GetType(ctx).GetFlag())
		if isUnsigned0 && isUnsigned {
			if evaledArg == arg0 {
				return 1, false, nil
			}
		} else if !isUnsigned0 && !isUnsigned {
			if evaledArg == arg0 {
				return 1, false, nil
			}
		} else if !isUnsigned0 && isUnsigned {
			if arg0 >= 0 && evaledArg == arg0 {
				return 1, false, nil
			}
		} else {
			if evaledArg >= 0 && evaledArg == arg0 {
				return 1, false, nil
			}
		}
	}
	return 0, hasNull, nil
}

// builtinInStringSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInStringSig struct {
	baseInSig
	hashSet set.StringSet

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInStringSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = set.NewStringSet()
	collator := collate.GetCollator(b.collation)

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalString(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}
			key := string(collator.Key(val)) // should do memory copy here
			// Only keep this arg if value wasn't seen before
			if !b.hashSet.Exist(key) {
				b.hashSet.Insert(key)
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInStringSig) Clone() builtinFunc {
	newSig := &builtinInStringSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInStringSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalString(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}

	args := b.args[1:]
	collator := collate.GetCollator(b.collation)
	if len(b.hashSet) != 0 {
		if b.hashSet.Exist(string(collator.Key(arg0))) {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalString(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		if types.CompareString(arg0, evaledArg, b.collation) == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

// builtinInRealSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInRealSig struct {
	baseInSig
	hashSet set.Float64Set

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInRealSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = set.NewFloat64Set()

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalReal(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}
			// Only keep this arg if value wasn't seen before
			if !b.hashSet.Exist(val) {
				b.hashSet.Insert(val)
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInRealSig) Clone() builtinFunc {
	newSig := &builtinInRealSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInRealSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalReal(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	args := b.args[1:]
	if len(b.hashSet) != 0 {
		if b.hashSet.Exist(arg0) {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalReal(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		if arg0 == evaledArg {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

// builtinInDecimalSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInDecimalSig struct {
	baseInSig
	hashSet set.StringSet

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInDecimalSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = set.NewStringSet()

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalDecimal(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}

			key, err := val.ToHashKey()
			if err != nil {
				return err
			}
			hashKey := string(key)
			// Only keep this arg if value wasn't seen before
			if !b.hashSet.Exist(hashKey) {
				b.hashSet.Insert(hashKey)
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInDecimalSig) Clone() builtinFunc {
	newSig := &builtinInDecimalSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInDecimalSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalDecimal(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}

	args := b.args[1:]
	key, err := arg0.ToHashKey()
	if err != nil {
		return 0, true, err
	}
	if len(b.hashSet) != 0 {
		if b.hashSet.Exist(string(key)) {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalDecimal(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		if arg0.Compare(evaledArg) == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

// builtinInTimeSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInTimeSig struct {
	baseInSig
	hashSet map[types.CoreTime]struct{}

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInTimeSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = make(map[types.CoreTime]struct{}, len(b.args)-1)

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalTime(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}
			coreTime := val.CoreTime()
			// Only keep this arg if value wasn't seen before
			if _, exists := b.hashSet[coreTime]; !exists {
				b.hashSet[coreTime] = struct{}{}
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInTimeSig) Clone() builtinFunc {
	newSig := &builtinInTimeSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInTimeSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalTime(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	args := b.args[1:]
	if len(b.hashSet) != 0 {
		if _, ok := b.hashSet[arg0.CoreTime()]; ok {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalTime(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		if arg0.Compare(evaledArg) == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

// builtinInDurationSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInDurationSig struct {
	baseInSig
	hashSet map[time.Duration]struct{}

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInDurationSig) buildHashMapForConstArgs(ctx BuildContext) error {
	b.nonConstArgsIdx = make([]int, 0)
	b.hashSet = make(map[time.Duration]struct{}, len(b.args)-1)

	// Keep track of unique args count for in-place modification
	uniqueArgCount := 1 // Start with 1 for the first arg (value to check)

	// TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
	for i := 1; i < len(b.args); i++ {
		if b.args[i].ConstLevel() == ConstStrict {
			val, isNull, err := b.args[i].EvalDuration(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return err
			}

			if isNull {
				// Only keep one NULL value
				if !b.hasNull {
					b.hasNull = true
					b.args[uniqueArgCount] = b.args[i]
					uniqueArgCount++
				}
				continue
			}
			// Only keep this arg if value wasn't seen before
			if _, exists := b.hashSet[val.Duration]; !exists {
				b.hashSet[val.Duration] = struct{}{}
				b.args[uniqueArgCount] = b.args[i]
				uniqueArgCount++
			}
		} else {
			b.args[uniqueArgCount] = b.args[i]
			b.nonConstArgsIdx = append(b.nonConstArgsIdx, uniqueArgCount)
			uniqueArgCount++
		}
	}

	// Truncate args to only include unique values
	b.args = b.args[:uniqueArgCount]

	return nil
}

func (b *builtinInDurationSig) Clone() builtinFunc {
	newSig := &builtinInDurationSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.nonConstArgsIdx = make([]int, len(b.nonConstArgsIdx))
	copy(newSig.nonConstArgsIdx, b.nonConstArgsIdx)
	newSig.hashSet = b.hashSet
	newSig.hasNull = b.hasNull
	return newSig
}

func (b *builtinInDurationSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalDuration(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	args := b.args[1:]
	if len(b.hashSet) != 0 {
		if _, ok := b.hashSet[arg0.Duration]; ok {
			return 1, false, nil
		}
		args = make([]Expression, 0, len(b.nonConstArgsIdx))
		for _, i := range b.nonConstArgsIdx {
			args = append(args, b.args[i])
		}
	}

	hasNull := b.hasNull
	for _, arg := range args {
		evaledArg, isNull, err := arg.EvalDuration(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		if arg0.Compare(evaledArg) == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

// builtinInJSONSig see https://dev.mysql.com/doc/refman/5.7/en/comparison-operators.html#function_in
type builtinInJSONSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInJSONSig) Clone() builtinFunc {
	newSig := &builtinInJSONSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinInJSONSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalJSON(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	var hasNull bool
	for _, arg := range b.args[1:] {
		evaledArg, isNull, err := arg.EvalJSON(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		result := types.CompareBinaryJSON(evaledArg, arg0)
		if result == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

type builtinInVectorFloat32Sig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinInVectorFloat32Sig) Clone() builtinFunc {
	newSig := &builtinInVectorFloat32Sig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinInVectorFloat32Sig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	arg0, isNull0, err := b.args[0].EvalVectorFloat32(ctx, row)
	if isNull0 || err != nil {
		return 0, isNull0, err
	}
	var hasNull bool
	for _, arg := range b.args[1:] {
		evaledArg, isNull, err := arg.EvalVectorFloat32(ctx, row)
		if err != nil {
			return 0, true, err
		}
		if isNull {
			hasNull = true
			continue
		}
		result := arg0.Compare(evaledArg)
		if result == 0 {
			return 1, false, nil
		}
	}
	return 0, hasNull, nil
}

type rowFunctionClass struct {
	baseFunctionClass
}

func (c *rowFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTps := make([]types.EvalType, len(args))
	for i := range argTps {
		argTps[i] = args[i].GetType(ctx.GetEvalCtx()).EvalType()
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, argTps...)
	if err != nil {
		return nil, err
	}
	sig = &builtinRowSig{bf}
	return sig, nil
}

type builtinRowSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinRowSig) Clone() builtinFunc {
	newSig := &builtinRowSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString rowFunc should always be flattened in expression rewrite phrase.
func (b *builtinRowSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	panic("builtinRowSig.evalString() should never be called.")
}

type setVarFunctionClass struct {
	baseFunctionClass
}

func (c *setVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTp := args[1].GetType(ctx.GetEvalCtx()).EvalType()
	if argTp == types.ETTimestamp || argTp == types.ETDuration || argTp == types.ETJson {
		argTp = types.ETString
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, argTp, types.ETString, argTp)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlenUnderLimit(args[1].GetType(ctx.GetEvalCtx()).GetFlen())
	switch argTp {
	case types.ETString:
		sig = &builtinSetStringVarSig{baseBuiltinFunc: bf}
	case types.ETReal:
		sig = &builtinSetRealVarSig{baseBuiltinFunc: bf}
	case types.ETDecimal:
		sig = &builtinSetDecimalVarSig{baseBuiltinFunc: bf}
	case types.ETInt:
		sig = &builtinSetIntVarSig{baseBuiltinFunc: bf}
	case types.ETDatetime:
		sig = &builtinSetTimeVarSig{baseBuiltinFunc: bf}
	default:
		return nil, errors.Errorf("unexpected types.EvalType %v", argTp)
	}
	return sig, nil
}

type builtinSetStringVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetStringVarSig) Clone() builtinFunc {
	newSig := &builtinSetStringVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetStringVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetStringVarSig) evalString(ctx EvalContext, row chunk.Row) (res string, isNull bool, err error) {
	var varName string
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return "", true, err
	}
	varName, isNull, err = b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	datum, err := b.args[1].Eval(ctx, row)
	isNull = datum.IsNull()
	if isNull || err != nil {
		return "", isNull, err
	}
	res, err = datum.ToString()
	if err != nil {
		return "", isNull, err
	}
	sessionVars.SetStringUserVar(varName, stringutil.Copy(res), datum.Collation())
	return res, false, nil
}

type builtinSetRealVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetRealVarSig) Clone() builtinFunc {
	newSig := &builtinSetRealVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetRealVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetRealVarSig) evalReal(ctx EvalContext, row chunk.Row) (res float64, isNull bool, err error) {
	var varName string
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	varName, isNull, err = b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	datum, err := b.args[1].Eval(ctx, row)
	isNull = datum.IsNull()
	if isNull || err != nil {
		return 0, isNull, err
	}
	res = datum.GetFloat64()
	sessionVars.SetUserVarVal(varName, datum)
	return res, false, nil
}

type builtinSetDecimalVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetDecimalVarSig) Clone() builtinFunc {
	newSig := &builtinSetDecimalVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetDecimalVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetDecimalVarSig) evalDecimal(ctx EvalContext, row chunk.Row) (*types.MyDecimal, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return nil, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}
	datum, err := b.args[1].Eval(ctx, row)
	isNull = datum.IsNull()
	if isNull || err != nil {
		return nil, isNull, err
	}
	res := datum.GetMysqlDecimal()
	sessionVars.SetUserVarVal(varName, datum)
	return res, false, nil
}

type builtinSetIntVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetIntVarSig) Clone() builtinFunc {
	newSig := &builtinSetIntVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetIntVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetIntVarSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	datum, err := b.args[1].Eval(ctx, row)
	isNull = datum.IsNull()
	if isNull || err != nil {
		return 0, isNull, err
	}
	res := datum.GetInt64()
	sessionVars.SetUserVarVal(varName, datum)
	return res, false, nil
}

type builtinSetTimeVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetTimeVarSig) Clone() builtinFunc {
	newSig := &builtinSetTimeVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetTimeVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetTimeVarSig) evalTime(ctx EvalContext, row chunk.Row) (types.Time, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.ZeroTime, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return types.ZeroTime, isNull, err
	}
	datum, err := b.args[1].Eval(ctx, row)
	if err != nil || datum.IsNull() {
		return types.ZeroTime, datum.IsNull(), handleInvalidTimeError(ctx, err)
	}
	res := datum.GetMysqlTime()
	sessionVars.SetUserVarVal(varName, datum)
	return res, false, nil
}

// BuildGetVarFunction builds a GetVar ScalarFunction from the Expression.
func BuildGetVarFunction(ctx BuildContext, expr Expression, retType *types.FieldType) (Expression, error) {
	var fc functionClass
	switch retType.EvalType() {
	case types.ETInt:
		fc = &getIntVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetVar, 1, 1}, retType}}
	case types.ETDecimal:
		fc = &getDecimalVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetVar, 1, 1}, retType}}
	case types.ETReal:
		fc = &getRealVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetVar, 1, 1}, retType}}
	case types.ETDatetime:
		fc = &getTimeVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetVar, 1, 1}, retType}}
	default:
		fc = &getStringVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetVar, 1, 1}, retType}}
	}
	f, err := fc.getFunction(ctx, []Expression{expr})
	if err != nil {
		return nil, err
	}
	if builtinRetTp := f.getRetTp(); builtinRetTp.GetType() != mysql.TypeUnspecified || retType.GetType() == mysql.TypeUnspecified {
		retType = builtinRetTp
	}
	sf := &ScalarFunction{
		FuncName: model.NewCIStr(ast.GetVar),
		RetType:  retType,
		Function: f,
	}
	return convertReadonlyVarToConst(ctx, sf), nil
}

// convertReadonlyVarToConst tries to convert the readonly user variables to constants.
func convertReadonlyVarToConst(ctx BuildContext, getVar *ScalarFunction) Expression {
	arg0, isConst := getVar.GetArgs()[0].(*Constant)
	if !isConst || arg0.DeferredExpr != nil {
		return getVar
	}
	varName := arg0.Value.GetString()
	isReadonly := ctx.IsReadonlyUserVar(varName)
	if !isReadonly {
		return getVar
	}
	v, err := getVar.Eval(ctx.GetEvalCtx(), chunk.Row{})
	if err != nil {
		intest.Assert(false, "readonly user variable should not meet error when executing.")
		return getVar
	}
	d, ok := ctx.GetEvalCtx().GetUserVarsReader().GetUserVarVal(varName)
	if ok && d.Kind() == types.KindBinaryLiteral {
		v.SetBinaryLiteral(v.GetBytes())
	}
	return &Constant{
		Value:        v,
		RetType:      getVar.RetType,
		DeferredExpr: nil,
	}
}

type getVarFunctionClass struct {
	baseFunctionClass

	tp *types.FieldType
}

type getStringVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getStringVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	if len(c.tp.GetCharset()) > 0 {
		bf.tp.SetCharset(c.tp.GetCharset())
		bf.tp.SetCollate(c.tp.GetCollate())
	}
	sig = &builtinGetStringVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetStringVarSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetStringVarSig) Clone() builtinFunc {
	newSig := &builtinGetStringVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetStringVarSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if v, ok := ctx.GetUserVarsReader().GetUserVarVal(varName); ok {
		// We cannot use v.GetString() here, because the datum may be in KindMysqlTime, which
		// stores the data in datum.x.
		// This seems controversial with https://dev.mysql.com/doc/refman/8.0/en/user-variables.html:
		// > User variables can be assigned a value from a limited set of data types: integer, decimal,
		// > floating-point, binary or nonbinary string, or NULL value.
		// However, MySQL actually does support query like `set @p = now()`, so we should not assume the datum stored
		// must be of one of the following types: string, decimal, int, float.
		res, err := v.ToString()
		if err != nil {
			return "", false, err
		}
		return res, false, nil
	}
	return "", true, nil
}

type getIntVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getIntVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	bf.tp.SetFlag(c.tp.GetFlag())
	sig = &builtinGetIntVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetIntVarSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetIntVarSig) Clone() builtinFunc {
	newSig := &builtinGetIntVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetIntVarSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	if v, ok := ctx.GetUserVarsReader().GetUserVarVal(varName); ok {
		return v.GetInt64(), false, nil
	}
	return 0, true, nil
}

type getRealVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getRealVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	sig = &builtinGetRealVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetRealVarSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetRealVarSig) Clone() builtinFunc {
	newSig := &builtinGetRealVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetRealVarSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	if v, ok := ctx.GetUserVarsReader().GetUserVarVal(varName); ok {
		d, err := v.ToFloat64(typeCtx(ctx))
		if err != nil {
			return 0, false, err
		}
		return d, false, nil
	}
	return 0, true, nil
}

type getDecimalVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getDecimalVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETDecimal, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlenUnderLimit(c.tp.GetFlen())
	sig = &builtinGetDecimalVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetDecimalVarSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetDecimalVarSig) Clone() builtinFunc {
	newSig := &builtinGetDecimalVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetDecimalVarSig) evalDecimal(ctx EvalContext, row chunk.Row) (*types.MyDecimal, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}
	if v, ok := ctx.GetUserVarsReader().GetUserVarVal(varName); ok {
		d, err := v.ToDecimal(typeCtx(ctx))
		if err != nil {
			return nil, false, err
		}
		return d, false, nil
	}
	return nil, true, nil
}

type getTimeVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getTimeVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETDatetime, types.ETString)
	if err != nil {
		return nil, err
	}
	if c.tp.GetType() == mysql.TypeDatetime {
		fsp := c.tp.GetFlen() - mysql.MaxDatetimeWidthNoFsp
		if fsp > 0 {
			fsp--
		}
		bf.setDecimalAndFlenForDatetime(fsp)
	} else {
		bf.setDecimalAndFlenForDate()
	}
	sig = &builtinGetTimeVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetTimeVarSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetTimeVarSig) Clone() builtinFunc {
	newSig := &builtinGetTimeVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetTimeVarSig) evalTime(ctx EvalContext, row chunk.Row) (types.Time, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return types.ZeroTime, isNull, err
	}
	if v, ok := ctx.GetUserVarsReader().GetUserVarVal(varName); ok {
		return v.GetMysqlTime(), false, nil
	}
	return types.ZeroTime, true, nil
}

type valuesFunctionClass struct {
	baseFunctionClass

	offset int
	tp     *types.FieldType
}

func (c *valuesFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFunc(ctx, c.funcName, args, c.tp)
	if err != nil {
		return nil, err
	}
	switch c.tp.EvalType() {
	case types.ETInt:
		sig = &builtinValuesIntSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETReal:
		sig = &builtinValuesRealSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETDecimal:
		sig = &builtinValuesDecimalSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETString:
		sig = &builtinValuesStringSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETDatetime, types.ETTimestamp:
		sig = &builtinValuesTimeSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETDuration:
		sig = &builtinValuesDurationSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETJson:
		sig = &builtinValuesJSONSig{baseBuiltinFunc: bf, offset: c.offset}
	case types.ETVectorFloat32:
		sig = &builtinValuesVectorFloat32Sig{baseBuiltinFunc: bf, offset: c.offset}
	default:
		return nil, errors.Errorf("%s is not supported for VALUES()", c.tp.EvalType())
	}
	return sig, nil
}

type builtinValuesIntSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesIntSig) Clone() builtinFunc {
	newSig := &builtinValuesIntSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesIntSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalInt evals a builtinValuesIntSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesIntSig) evalInt(ctx EvalContext, _ chunk.Row) (int64, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return 0, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return 0, true, nil
		}
		// For BinaryLiteral, see issue #15310
		val := row.GetRaw(b.offset)
		if len(val) > 8 {
			return 0, true, errors.New("Session current insert values is too long")
		}
		if len(val) < 8 {
			var binary types.BinaryLiteral = val
			v, err := binary.ToInt(typeCtx(ctx))
			if err != nil {
				return 0, true, errors.Trace(err)
			}
			return int64(v), false, nil
		}
		return row.GetInt64(b.offset), false, nil
	}
	return 0, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesRealSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesRealSig) Clone() builtinFunc {
	newSig := &builtinValuesRealSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesRealSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalReal evals a builtinValuesRealSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesRealSig) evalReal(ctx EvalContext, _ chunk.Row) (float64, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return 0, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return 0, true, nil
		}
		if b.getRetTp().GetType() == mysql.TypeFloat {
			return float64(row.GetFloat32(b.offset)), false, nil
		}
		return row.GetFloat64(b.offset), false, nil
	}
	return 0, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesDecimalSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesDecimalSig) Clone() builtinFunc {
	newSig := &builtinValuesDecimalSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesDecimalSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalDecimal evals a builtinValuesDecimalSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesDecimalSig) evalDecimal(ctx EvalContext, _ chunk.Row) (*types.MyDecimal, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return nil, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return &types.MyDecimal{}, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return nil, true, nil
		}
		return row.GetMyDecimal(b.offset), false, nil
	}
	return nil, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesStringSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesStringSig) Clone() builtinFunc {
	newSig := &builtinValuesStringSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesStringSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalString evals a builtinValuesStringSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesStringSig) evalString(ctx EvalContext, _ chunk.Row) (string, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return "", true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return "", true, nil
	}
	if b.offset >= row.Len() {
		return "", true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
	}

	if row.IsNull(b.offset) {
		return "", true, nil
	}

	// Specially handle the ENUM/SET/BIT input value.
	if retType := b.getRetTp(); retType.Hybrid() {
		val := row.GetDatum(b.offset, retType)
		res, err := val.ToString()
		return res, err != nil, err
	}

	return row.GetString(b.offset), false, nil
}

type builtinValuesTimeSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesTimeSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinValuesTimeSig) Clone() builtinFunc {
	newSig := &builtinValuesTimeSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalTime evals a builtinValuesTimeSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesTimeSig) evalTime(ctx EvalContext, _ chunk.Row) (types.Time, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.ZeroTime, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return types.ZeroTime, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return types.ZeroTime, true, nil
		}
		return row.GetTime(b.offset), false, nil
	}
	return types.ZeroTime, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesDurationSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesDurationSig) Clone() builtinFunc {
	newSig := &builtinValuesDurationSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesDurationSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalDuration evals a builtinValuesDurationSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesDurationSig) evalDuration(ctx EvalContext, _ chunk.Row) (types.Duration, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.Duration{}, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return types.Duration{}, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return types.Duration{}, true, nil
		}
		duration := row.GetDuration(b.offset, b.getRetTp().GetDecimal())
		return duration, false, nil
	}
	return types.Duration{}, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesJSONSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesJSONSig) Clone() builtinFunc {
	newSig := &builtinValuesJSONSig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesJSONSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalJSON evals a builtinValuesJSONSig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesJSONSig) evalJSON(ctx EvalContext, _ chunk.Row) (types.BinaryJSON, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.BinaryJSON{}, true, err
	}
	row := sessionVars.CurrInsertValues
	if row.IsEmpty() {
		return types.BinaryJSON{}, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return types.BinaryJSON{}, true, nil
		}
		return row.GetJSON(b.offset), false, nil
	}
	return types.BinaryJSON{}, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type builtinValuesVectorFloat32Sig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader

	offset int
}

func (b *builtinValuesVectorFloat32Sig) Clone() builtinFunc {
	newSig := &builtinValuesVectorFloat32Sig{offset: b.offset}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinValuesVectorFloat32Sig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalVectorFloat32 evals a builtinValuesVectorFloat32Sig.
// See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_values
func (b *builtinValuesVectorFloat32Sig) evalVectorFloat32(ctx EvalContext, _ chunk.Row) (types.VectorFloat32, bool, error) {
	sessionvar, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.ZeroVectorFloat32, true, err
	}
	row := sessionvar.CurrInsertValues
	if row.IsEmpty() {
		return types.ZeroVectorFloat32, true, nil
	}
	if b.offset < row.Len() {
		if row.IsNull(b.offset) {
			return types.ZeroVectorFloat32, true, nil
		}
		return row.GetVectorFloat32(b.offset), false, nil
	}
	return types.ZeroVectorFloat32, true, errors.Errorf("Session current insert values len %d and column's offset %v don't match", row.Len(), b.offset)
}

type bitCountFunctionClass struct {
	baseFunctionClass
}

func (c *bitCountFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETInt)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(2)
	sig := &builtinBitCountSig{bf}
	return sig, nil
}

type builtinBitCountSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinBitCountSig) Clone() builtinFunc {
	newSig := &builtinBitCountSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalInt evals BIT_COUNT(N).
// See https://dev.mysql.com/doc/refman/5.7/en/bit-functions.html#function_bit-count
func (b *builtinBitCountSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	n, isNull, err := b.args[0].EvalInt(ctx, row)
	if err != nil || isNull {
		if err != nil && types.ErrOverflow.Equal(err) {
			return 64, false, nil
		}
		return 0, true, err
	}
	return bitCount(n), false, nil
}

// getParamFunctionClass for plan cache of prepared statements
type getParamFunctionClass struct {
	baseFunctionClass
}

// getFunction gets function
// TODO: more typed functions will be added when typed parameters are supported.
func (c *getParamFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETInt)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(mysql.MaxFieldVarCharLength)
	sig := &builtinGetParamStringSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetParamStringSig struct {
	baseBuiltinFunc
	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGetParamStringSig) Clone() builtinFunc {
	newSig := &builtinGetParamStringSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetParamStringSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	idx, isNull, err := b.args[0].EvalInt(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}

	v, err := ctx.GetParamValue(int(idx))
	if err != nil {
		return "", true, err
	}

	str, err := v.ToString()
	if err != nil {
		return "", true, nil
	}
	return str, false, nil
}

// The variable must exist when calling.
type setProcedureVarFunctionClass struct {
	baseFunctionClass
}

func captureProcedureContext(sessVars *variable.SessionVars) *variable.ProcedureContext {
	if pCtx := sessVars.GetProcedureContext(); pCtx != nil {
		return pCtx.Context
	}
	return nil
}

func restoreProcedureContext(sessVars *variable.SessionVars, pCtx *variable.ProcedureContext) error {
	if pCtx == nil {
		return nil
	}
	return sessVars.SetProcedureContext(pCtx)
}

func (c *setProcedureVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTp := args[1].GetType(ctx.GetEvalCtx()).EvalType()
	if argTp == types.ETTimestamp || argTp == types.ETDuration || argTp == types.ETJson {
		argTp = types.ETString
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, argTp, types.ETString, argTp)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlenUnderLimit(args[1].GetType(ctx.GetEvalCtx()).GetFlen())
	switch argTp {
	case types.ETString:
		sig = &builtinSetProcedureStringVarSig{baseBuiltinFunc: bf}
	case types.ETReal:
		sig = &builtinSetProcedureRealVarSig{baseBuiltinFunc: bf}
	case types.ETDecimal:
		sig = &builtinSetProcedureDecimalVarSig{baseBuiltinFunc: bf}
	case types.ETInt:
		sig = &builtinSetProcedureIntVarSig{baseBuiltinFunc: bf}
	case types.ETDatetime:
		sig = &builtinSetProcedureTimeVarSig{baseBuiltinFunc: bf}
	default:
		return nil, errors.Errorf("unexpected types.EvalType %v", argTp)
	}
	return sig, nil
}

type builtinSetProcedureStringVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetProcedureStringVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetProcedureStringVarSig) Clone() builtinFunc {
	newSig := &builtinSetProcedureStringVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetProcedureStringVarSig) evalString(ctx EvalContext, row chunk.Row) (res string, isNull bool, err error) {
	var varName string
	varName, isNull, err = b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	sessVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return "", isNull, err
	}
	originalCtx := captureProcedureContext(sessVars)
	datum, err := b.args[1].Eval(ctx, row)
	restoreErr := restoreProcedureContext(sessVars, originalCtx)
	if err == nil && restoreErr != nil {
		err = restoreErr
	}
	isNull = datum.IsNull()
	if isNull || err != nil {
		return "", isNull, err
	}
	collation := datum.Collation()
	if len(collation) == 0 {
		collation = b.collation
		datum.SetCollation(collation)
	}
	res, err = datum.ToString()
	if err != nil {
		return "", isNull, err
	}
	err = UpdateVariableVar(varName, datum, sessVars)
	return res, false, err
}

type builtinSetProcedureRealVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetProcedureRealVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetProcedureRealVarSig) Clone() builtinFunc {
	newSig := &builtinSetProcedureRealVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetProcedureRealVarSig) evalReal(ctx EvalContext, row chunk.Row) (res float64, isNull bool, err error) {
	var varName string
	varName, isNull, err = b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	sessVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, isNull, err
	}
	originalCtx := captureProcedureContext(sessVars)
	datum, err := b.args[1].Eval(ctx, row)
	restoreErr := restoreProcedureContext(sessVars, originalCtx)
	if err == nil && restoreErr != nil {
		err = restoreErr
	}
	isNull = datum.IsNull()
	if isNull || err != nil {
		return 0, isNull, err
	}
	res = datum.GetFloat64()
	err = UpdateVariableVar(varName, datum, sessVars)
	return res, false, err
}

type builtinSetProcedureDecimalVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetProcedureDecimalVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetProcedureDecimalVarSig) Clone() builtinFunc {
	newSig := &builtinSetProcedureDecimalVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetProcedureDecimalVarSig) evalDecimal(ctx EvalContext, row chunk.Row) (*types.MyDecimal, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}
	sessVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return nil, isNull, err
	}
	originalCtx := captureProcedureContext(sessVars)
	datum, err := b.args[1].Eval(ctx, row)
	restoreErr := restoreProcedureContext(sessVars, originalCtx)
	if err == nil && restoreErr != nil {
		err = restoreErr
	}
	isNull = datum.IsNull()
	if isNull || err != nil {
		return nil, isNull, err
	}
	res := datum.GetMysqlDecimal()
	err = UpdateVariableVar(varName, datum, sessVars)
	return res, false, err
}

type builtinSetProcedureIntVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetProcedureIntVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetProcedureIntVarSig) Clone() builtinFunc {
	newSig := &builtinSetProcedureIntVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetProcedureIntVarSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	sessVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, isNull, err
	}
	originalCtx := captureProcedureContext(sessVars)
	datum, err := b.args[1].Eval(ctx, row)
	restoreErr := restoreProcedureContext(sessVars, originalCtx)
	if err == nil && restoreErr != nil {
		err = restoreErr
	}
	isNull = datum.IsNull()
	if isNull || err != nil {
		return 0, isNull, err
	}
	res := datum.GetInt64()
	err = UpdateVariableVar(varName, datum, sessVars)
	return res, false, err
}

type builtinSetProcedureTimeVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinSetProcedureTimeVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinSetProcedureTimeVarSig) Clone() builtinFunc {
	newSig := &builtinSetProcedureTimeVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinSetProcedureTimeVarSig) evalTime(ctx EvalContext, row chunk.Row) (types.Time, bool, error) {
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return types.ZeroTime, isNull, err
	}
	sessVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.ZeroTime, isNull, err
	}
	originalCtx := captureProcedureContext(sessVars)
	datum, err := b.args[1].Eval(ctx, row)
	restoreErr := restoreProcedureContext(sessVars, originalCtx)
	if err == nil && restoreErr != nil {
		err = restoreErr
	}
	if err != nil || datum.IsNull() {
		return types.ZeroTime, datum.IsNull(), handleInvalidTimeError(ctx, err)
	}
	res := datum.GetMysqlTime()
	err = UpdateVariableVar(varName, datum, sessVars)
	return res, false, err
}

// BuildGetProcedureVarFunction builds a GetProcedureVar ScalarFunction from the Expression.
// The variable must exist when calling.
func BuildGetProcedureVarFunction(ctx BuildContext, expr Expression, retType *types.FieldType) (Expression, error) {
	var fc functionClass
	switch retType.EvalType() {
	case types.ETInt:
		fc = &getProcedureIntVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	case types.ETDecimal:
		fc = &getProcedureDecimalVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	case types.ETReal:
		fc = &getProcedureRealVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	case types.ETDatetime, types.ETTimestamp:
		fc = &getProcedureTimeVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	case types.ETDuration:
		fc = &getProcedureDurationVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	default:
		fc = &getProcedureStringVarFunctionClass{getVarFunctionClass{baseFunctionClass{ast.GetProcedureVar, 1, 1}, retType}}
	}
	f, err := fc.getFunction(ctx, []Expression{expr})
	if err != nil {
		return nil, err
	}
	return &ScalarFunction{
		FuncName: model.NewCIStr(ast.GetProcedureVar),
		RetType:  retType,
		Function: f,
	}, nil
}

type getProcedureStringVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureStringVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	if len(c.tp.GetCharset()) > 0 {
		bf.tp.SetCharset(c.tp.GetCharset())
		bf.tp.SetCollate(c.tp.GetCollate())
	}
	sig = &builtinGetProcedureStringVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureStringVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureStringVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureStringVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureStringVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureStringVarSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return "", true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}

	if _, datum, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !datum.IsNull() {
		// We cannot use datum.GetString() here, because the datum may be in KindMysqlTime, which

		// stores the data in datum.x.
		// This seems controversial with https://dev.mysql.com/doc/refman/8.0/en/user-variables.html:
		// > User variables can be assigned a value from a limited set of data types: integer, decimal,
		// > floating-point, binary or nonbinary string, or NULL value.
		// However, MySQL actually does support query like `set @p = now()`, so we should not assume the datum stored
		// must be one of the following types: string, decimal, int, float.

		res, err := datum.ToString()
		if err != nil {
			return "", false, err
		}
		return res, false, nil
	} else if notFind {
		return "", false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return "", true, nil
}

type getProcedureIntVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureIntVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	bf.tp.SetFlag(c.tp.GetFlag())
	sig = &builtinGetProcedureIntVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureIntVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureIntVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureIntVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureIntVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureIntVarSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}

	if _, v, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !v.IsNull() {
		return v.GetInt64(), false, nil
	} else if notFind {
		return 0, false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return 0, true, nil
}

type getProcedureRealVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureRealVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(c.tp.GetFlen())
	sig = &builtinGetProcedureRealVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureRealVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureRealVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureRealVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureRealVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureRealVarSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return 0, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}

	if _, v, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !v.IsNull() {
		return v.GetFloat64(), false, nil
	} else if notFind {
		return 0, false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return 0, true, nil
}

type getProcedureDecimalVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureDecimalVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETDecimal, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlenUnderLimit(c.tp.GetFlen())
	sig = &builtinGetProcedureDecimalVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureDecimalVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureDecimalVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureDecimalVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureDecimalVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureDecimalVarSig) evalDecimal(ctx EvalContext, row chunk.Row) (*types.MyDecimal, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return nil, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}

	if _, v, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !v.IsNull() {
		return v.GetMysqlDecimal(), false, nil
	} else if notFind {
		return nil, false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return nil, true, nil
}

type getProcedureTimeVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureTimeVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETDatetime, types.ETString)
	if err != nil {
		return nil, err
	}
	if c.tp.GetType() == mysql.TypeDatetime {
		fsp := c.tp.GetFlen() - mysql.MaxDatetimeWidthNoFsp
		if fsp > 0 {
			fsp--
		}
		bf.setDecimalAndFlenForDatetime(fsp)
	} else {
		bf.setDecimalAndFlenForDate()
	}
	sig = &builtinGetProcedureTimeVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureTimeVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureTimeVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureTimeVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureTimeVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureTimeVarSig) evalTime(ctx EvalContext, row chunk.Row) (types.Time, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.ZeroTime, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return types.ZeroTime, isNull, err
	}

	if _, v, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !v.IsNull() {
		return v.GetMysqlTime(), false, nil
	} else if notFind {
		return types.ZeroTime, false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return types.ZeroTime, true, nil
}

type getProcedureDurationVarFunctionClass struct {
	getVarFunctionClass
}

func (c *getProcedureDurationVarFunctionClass) getFunction(ctx BuildContext, args []Expression) (sig builtinFunc, err error) {
	if err = c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETDuration, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.setDecimalAndFlenForTime(c.tp.GetDecimal())
	sig = &builtinGetProcedureDurationVarSig{baseBuiltinFunc: bf}
	return sig, nil
}

type builtinGetProcedureDurationVarSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinGetProcedureDurationVarSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

func (b *builtinGetProcedureDurationVarSig) Clone() builtinFunc {
	newSig := &builtinGetProcedureDurationVarSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGetProcedureDurationVarSig) evalDuration(ctx EvalContext, row chunk.Row) (types.Duration, bool, error) {
	sessionVars, err := b.GetSessionVars(ctx)
	if err != nil {
		return types.Duration{}, true, err
	}
	varName, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return types.Duration{}, isNull, err
	}

	if _, v, notFind := sessionVars.GetProcedureVariable(varName); !notFind && !v.IsNull() {
		return v.GetMysqlDuration(), false, nil
	} else if notFind {
		return types.Duration{}, false, errors.Errorf("getprocedurevar should not find variable:%s", varName)
	}
	return types.Duration{}, true, nil
}
