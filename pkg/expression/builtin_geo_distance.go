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
	"math"
	"strings"

	"github.com/mjonss/tidb-geo/ellipsoid"
	"github.com/mjonss/tidb-geo/planar"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/parser/ast"
	parsertypes "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
)

var (
	_ functionClass = &stDistanceFunctionClass{}
	_ builtinFunc   = &builtinStDistanceSig{}
)

type stDistanceFunctionClass struct {
	baseFunctionClass
}

func (c *stDistanceFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	return &builtinStDistanceSig{baseBuiltinFunc: bf}, nil
}

type builtinStDistanceSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinStDistanceSig) Clone() builtinFunc {
	newSig := &builtinStDistanceSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
func (*builtinStDistanceSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet { return 0 }

// AllowedOptionalEvalProps lets KILL and max_execution_time stop a long call when there is a session.
func (b *builtinStDistanceSig) AllowedOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalReal measures any two geometries on SRID 0, and point operands, POINT or MULTIPOINT, in
// Andoyer metres on 4326. It keeps MySQL's check order: NULL, then each argument in turn, then
// the SRIDs, then empty operands, which give NULL.
func (b *builtinStDistanceSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	const fn = ast.StDistance
	srid, ops, isNull, err := evalMeasuredPair(ctx, fn, b.args, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	if ops[0].empty() || ops[1].empty() {
		return 0, true, nil
	}
	check, err := killCheck(ctx, b.SessionVarsPropReader)
	if err != nil {
		return 0, false, err
	}
	var d float64
	if geosrs.Geographic(srid) {
		if !ops[0].pointOperand() || !ops[1].pointOperand() {
			return 0, false, ErrNotImplementedForGeographicSRS.GenWithStackByArgs(fn, typePair(ops))
		}
		d, err = ellipsoid.WGS84PointsDistanceDeg(ops[0].shape.Points, ops[1].shape.Points, check)
	} else {
		d, err = planar.DistanceCheck(&ops[0].shape, &ops[1].shape, check)
	}
	if err != nil {
		return 0, false, err
	}
	if math.IsInf(d, 0) || math.IsNaN(d) {
		return 0, false, errGeometryData(fn)
	}
	return d, false, nil
}

func geometryTypeName(typ geocodec.GeomType) string {
	return strings.ToUpper(parsertypes.GeometryType(typ).String())
}
