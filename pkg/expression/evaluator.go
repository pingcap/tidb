// Copyright 2018 PingCAP, Inc.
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
	"slices"

	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type defaultEvaluator struct {
	outputIdxes  []int
	exprs        []Expression
	vectorizable bool
}

func (e *defaultEvaluator) run(ctx EvalContext, vecEnabled bool, input, output *chunk.Chunk) error {
	iter := chunk.NewIterator4Chunk(input)
	if e.vectorizable {
		for i := range e.outputIdxes {
			if vecEnabled && e.exprs[i].Vectorized() {
				if err := evalOneVec(ctx, e.exprs[i], input, output, e.outputIdxes[i]); err != nil {
					return err
				}
				continue
			}

			err := evalOneColumn(ctx, e.exprs[i], iter, output, e.outputIdxes[i])
			if err != nil {
				return err
			}
		}
		return nil
	}

	for row := iter.Begin(); row != iter.End(); row = iter.Next() {
		for i := range e.outputIdxes {
			err := evalOneCell(ctx, e.exprs[i], row, output, e.outputIdxes[i])
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// RequiredOptionalEvalProps exposes all optional evaluation properties that this evaluator requires.
func (e *defaultEvaluator) RequiredOptionalEvalProps() exprctx.OptionalEvalPropKeySet {
	props := exprctx.OptionalEvalPropKeySet(0)
	for _, expr := range e.exprs {
		props = props | GetOptionalEvalPropsForExpr(expr)
	}

	return props
}

// GetOptionalEvalPropsForExpr gets all optional evaluation properties that this expression requires.
func GetOptionalEvalPropsForExpr(expr Expression) exprctx.OptionalEvalPropKeySet {
	switch e := expr.(type) {
	case *ScalarFunction:
		props := e.Function.RequiredOptionalEvalProps()
		for _, arg := range e.GetArgs() {
			props = props | GetOptionalEvalPropsForExpr(arg)
		}

		return props
	default:
		return 0
	}
}

// EvaluatorSuite is responsible for the evaluation of a list of expressions.
// It separates them to "column" and "other" expressions and evaluates "other"
// expressions before "column" expressions.
type EvaluatorSuite struct {
	ColumnSwapHelper  *chunk.ColumnSwapHelper // Evaluator for column expressions.
	*defaultEvaluator                         // Evaluator for other expressions.
}

// NewEvaluatorSuite creates an EvaluatorSuite to evaluate all the exprs.
// avoidColumnEvaluator can be removed after column pool is supported.
func NewEvaluatorSuite(exprs []Expression, avoidColumnEvaluator bool) *EvaluatorSuite {
	e := &EvaluatorSuite{}

	for i := 0; i < len(exprs); i++ {
		if col, isCol := exprs[i].(*Column); isCol && !avoidColumnEvaluator {
			if e.ColumnSwapHelper == nil {
				e.ColumnSwapHelper = &chunk.ColumnSwapHelper{InputIdxToOutputIdxes: make(map[int][]int)}
			}
			inputIdx, outputIdx := col.Index, i
			e.ColumnSwapHelper.InputIdxToOutputIdxes[inputIdx] = append(e.ColumnSwapHelper.InputIdxToOutputIdxes[inputIdx], outputIdx)
			continue
		}
		if e.defaultEvaluator == nil {
			e.defaultEvaluator = &defaultEvaluator{
				outputIdxes: make([]int, 0, len(exprs)),
				exprs:       make([]Expression, 0, len(exprs)),
			}
		}
		e.defaultEvaluator.exprs = append(e.defaultEvaluator.exprs, exprs[i])
		e.defaultEvaluator.outputIdxes = append(e.defaultEvaluator.outputIdxes, i)
	}

	if e.defaultEvaluator != nil {
		e.defaultEvaluator.vectorizable = Vectorizable(e.defaultEvaluator.exprs)
	}
	return e
}

// Vectorizable checks whether this EvaluatorSuite can use vectorizd execution mode.
func (e *EvaluatorSuite) Vectorizable() bool {
	return e.defaultEvaluator == nil || e.defaultEvaluator.vectorizable
}

// SplitLoadableFunctions separates top-level expressions containing loadable
// UDFs from expressions that may continue to run on Projection workers. Column
// swaps are intentionally left on the original suite: they mutate the input
// Chunk and therefore must run after the ordered serial UDF stage has consumed
// that input.
func (e *EvaluatorSuite) SplitLoadableFunctions() (serial, parallel *EvaluatorSuite) {
	serial = &EvaluatorSuite{}
	parallel = &EvaluatorSuite{}
	if e.defaultEvaluator == nil {
		return serial, parallel
	}
	for i, expr := range e.defaultEvaluator.exprs {
		target := parallel
		if HasLoadableFunc(expr) {
			target = serial
		}
		if target.defaultEvaluator == nil {
			target.defaultEvaluator = &defaultEvaluator{}
		}
		target.defaultEvaluator.exprs = append(target.defaultEvaluator.exprs, expr)
		target.defaultEvaluator.outputIdxes = append(target.defaultEvaluator.outputIdxes, e.defaultEvaluator.outputIdxes[i])
	}
	if serial.defaultEvaluator != nil {
		serial.defaultEvaluator.vectorizable = Vectorizable(serial.defaultEvaluator.exprs)
	}
	if parallel.defaultEvaluator != nil {
		parallel.defaultEvaluator.vectorizable = Vectorizable(parallel.defaultEvaluator.exprs)
	}
	return serial, parallel
}

// AllowsParallelLoadableFunctions requires an explicit opt-in from every UDF,
// including UDFs nested in the arguments of another UDF.
func (e *EvaluatorSuite) AllowsParallelLoadableFunctions() bool {
	return e.defaultEvaluator != nil && !slices.ContainsFunc(e.exprs, disallowsParallelLoadableFunction)
}

func disallowsParallelLoadableFunction(expr Expression) bool {
	sf, ok := expr.(*ScalarFunction)
	if !ok {
		return false
	}
	if udf, ok := sf.Function.(*loadableFuncSig); ok && !udf.allowsParallel() {
		return true
	}
	return slices.ContainsFunc(sf.GetArgs(), disallowsParallelLoadableFunction)
}

// CloneLoadableFunctions clones the UDF half of SplitLoadableFunctions for
// one worker. Each expression tree needs its own mutable C runtime.
func (e *EvaluatorSuite) CloneLoadableFunctions() *EvaluatorSuite {
	d := *e.defaultEvaluator
	d.exprs = make([]Expression, len(e.exprs))
	for i, expr := range e.exprs {
		d.exprs[i] = expr.Clone()
	}
	return &EvaluatorSuite{defaultEvaluator: &d}
}

// CanSplitLoadableFunctions reports whether the remaining expressions
// permit parallel execution when loadable functions are handled separately.
func (e *EvaluatorSuite) CanSplitLoadableFunctions() bool {
	if e.defaultEvaluator == nil || !slices.ContainsFunc(e.defaultEvaluator.exprs, HasLoadableFunc) {
		return false
	}
	return ParallelizableWithSerialLoadableFunctions(e.defaultEvaluator.exprs)
}

// HasDefaultEvaluator reports whether this suite has non-column expressions.
func (e *EvaluatorSuite) HasDefaultEvaluator() bool {
	return e.defaultEvaluator != nil
}

// Run evaluates all the expressions hold by this EvaluatorSuite.
// NOTE: "defaultEvaluator" must be evaluated before "columnEvaluator".
func (e *EvaluatorSuite) Run(ctx EvalContext, vecEnabled bool, input, output *chunk.Chunk) error {
	if e.defaultEvaluator != nil {
		err := e.defaultEvaluator.run(ctx, vecEnabled, input, output)
		if err != nil {
			return err
		}
	}

	// NOTE: It should be called after all the other expressions are evaluated
	//	since it will change the content of the input Chunk.
	if e.ColumnSwapHelper != nil {
		return e.ColumnSwapHelper.SwapColumns(input, output)
	}
	return nil
}

// RequiredOptionalEvalProps exposes all optional evaluation properties that this evaluator requires.
func (e *EvaluatorSuite) RequiredOptionalEvalProps() exprctx.OptionalEvalPropKeySet {
	if e.defaultEvaluator != nil {
		return e.defaultEvaluator.RequiredOptionalEvalProps()
	}

	return 0
}
