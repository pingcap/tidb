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
	"errors"
	"math"
	"strings"

	"github.com/mjonss/tidb-geo/ellipsoid"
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
	return &builtinStDistanceSig{bf}, nil
}

type builtinStDistanceSig struct {
	baseBuiltinFunc
}

func (b *builtinStDistanceSig) Clone() builtinFunc {
	newSig := &builtinStDistanceSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalReal measures a POINT to a POINT only: in SRS units on SRID 0, in Andoyer metres on 4326.
// It keeps MySQL's check order: NULL, then each argument in turn, then the SRIDs, then empty
// operands, which give NULL.
func (b *builtinStDistanceSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	const fn = ast.StDistance
	var vals [2]string
	for i := range vals {
		val, isNull, err := b.args[i].EvalString(ctx, row)
		if isNull || err != nil {
			return 0, isNull, err
		}
		vals[i] = val
	}
	var bares [2][]byte
	var srids [2]uint32
	var typs [2]geocodec.GeomType
	for i := range vals {
		var err error
		if bares[i], srids[i], typs[i], err = readSupportedBare(ctx, fn, b.args[i], vals[i]); err != nil {
			return 0, false, err
		}
	}
	if srids[0] != srids[1] {
		return 0, false, ErrGISDifferentSRIDs.GenWithStackByArgs(fn, srids[0], srids[1])
	}
	empty := false
	for _, bare := range bares {
		e, err := isEmptyGeometry(bare)
		if err != nil {
			return 0, false, errGeometryData(fn)
		}
		empty = empty || e
	}
	if empty {
		return 0, true, nil
	}
	if typs[0] != geocodec.TypePoint || typs[1] != geocodec.TypePoint {
		names := geometryTypeName(typs[0]) + ", " + geometryTypeName(typs[1])
		if geosrs.Geographic(srids[0]) {
			return 0, false, ErrNotImplementedForGeographicSRS.GenWithStackByArgs(fn, names)
		}
		return 0, false, ErrNotImplementedForCartesianSRS.GenWithStackByArgs(fn, names)
	}
	var xy [2][2]float64
	for i := range bares {
		x, y, err := geocodec.PointXY(bares[i])
		if err != nil {
			return 0, false, errGeometryData(fn)
		}
		xy[i] = [2]float64{x, y}
	}
	d := pointDistance(geosrs.Geographic(srids[0]), xy[0], xy[1])
	if math.IsInf(d, 0) {
		return 0, false, errGeometryData(fn)
	}
	return d, false, nil
}

// pointDistance takes points in stored order, longitude first on a geographic SRS, whose only
// ellipsoid is WGS 84.
func pointDistance(geographic bool, p, q [2]float64) float64 {
	if geographic {
		return ellipsoid.WGS84DistanceDeg(p[0], p[1], q[0], q[1])
	}
	// Not math.Hypot, which differs from MySQL; float64() keeps the products unfused.
	dx, dy := p[0]-q[0], p[1]-q[1]
	return math.Sqrt(float64(dx*dx) + float64(dy*dy)) //nolint:unconvert
}

func geometryTypeName(typ geocodec.GeomType) string {
	return strings.ToUpper(parsertypes.GeometryType(typ).String())
}

var errHasPosition = errors.New("has a position")

// isEmptyGeometry: POINT EMPTY has no position. A stored value's body is first checked here.
func isEmptyGeometry(bare []byte) (bool, error) {
	err := geocodec.VisitXY(bare, func(float64, float64) error { return errHasPosition })
	if errors.Is(err, errHasPosition) {
		return false, nil
	}
	return err == nil, err
}
