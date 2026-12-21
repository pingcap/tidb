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

	"github.com/mjonss/tidb-geo/ellipsoid"
	"github.com/mjonss/tidb-geo/planar"
	"github.com/mjonss/tidb-geo/sphere"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
)

var (
	_ functionClass = &stDistanceSphereFunctionClass{}
	_ functionClass = &stLengthFunctionClass{}
)

var (
	_ builtinFunc = &builtinStDistanceSphereSig{}
	_ builtinFunc = &builtinStLengthSig{}
)

// measuredGeometry is a geometry's root type and its parts, without Z and M.
type measuredGeometry struct {
	typ   geocodec.GeomType
	shape planar.Shape
}

func (g *measuredGeometry) empty() bool {
	return len(g.shape.Points) == 0 && len(g.shape.Lines) == 0 && len(g.shape.Polygons) == 0
}

func (g *measuredGeometry) pointOperand() bool {
	return g.typ == geocodec.TypePoint || g.typ == geocodec.TypeMultiPoint
}

var errUnmeasurable = errors.New("unmeasurable geometry")

// readMeasured: as in MySQL, a linestring of one point or a ring of fewer than four points is
// 3037.
func readMeasured(ctx EvalContext, fn string, arg Expression, val string) (uint32, measuredGeometry, error) {
	bare, srid, typ, err := readSupportedBare(ctx, fn, arg, val)
	if err != nil {
		return 0, measuredGeometry{}, err
	}
	g := measuredGeometry{typ: typ}
	err = geocodec.VisitParts(bare, func(t geocodec.GeomType, seqs [][]float64) error {
		switch t {
		case geocodec.TypePoint:
			g.shape.Points = append(g.shape.Points, seqs[0]...)
		case geocodec.TypeLineString:
			if len(seqs[0]) == 2 {
				return errUnmeasurable
			}
			g.shape.Lines = append(g.shape.Lines, seqs[0])
		case geocodec.TypePolygon:
			for _, ring := range seqs {
				if len(ring) < 8 {
					return errUnmeasurable
				}
			}
			g.shape.Polygons = append(g.shape.Polygons, seqs)
		}
		return nil
	})
	if err != nil {
		return 0, measuredGeometry{}, errGeometryData(fn)
	}
	return srid, g, nil
}

// evalMeasuredPair returns NULL for a NULL argument before either is read; differing SRIDs are
// 3033.
func evalMeasuredPair(ctx EvalContext, fn string, args []Expression, row chunk.Row) (uint32, [2]measuredGeometry, bool, error) {
	var gs [2]measuredGeometry
	var vals [2]string
	for i := range vals {
		val, isNull, err := args[i].EvalString(ctx, row)
		if isNull || err != nil {
			return 0, gs, isNull, err
		}
		vals[i] = val
	}
	var srids [2]uint32
	for i := range vals {
		var err error
		if srids[i], gs[i], err = readMeasured(ctx, fn, args[i], vals[i]); err != nil {
			return 0, gs, false, err
		}
	}
	if srids[0] != srids[1] {
		return 0, gs, false, ErrGISDifferentSRIDs.GenWithStackByArgs(fn, srids[0], srids[1])
	}
	return srids[0], gs, false, nil
}

func typePair(gs [2]measuredGeometry) string {
	return geometryTypeName(gs[0].typ) + ", " + geometryTypeName(gs[1].typ)
}

// killCheck returns the session's kill signal check, or nil without a session.
func killCheck(ctx EvalContext, r expropt.SessionVarsPropReader) (func() error, error) {
	if !ctx.GetOptionalPropSet().Contains(exprctx.OptPropSessionVars) {
		return nil, nil
	}
	vars, err := r.GetSessionVars(ctx)
	if err != nil {
		return nil, err
	}
	return vars.SQLKiller.HandleSignal, nil
}

type stDistanceSphereFunctionClass struct {
	baseFunctionClass
}

func (c *stDistanceSphereFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTps := []types.EvalType{types.ETString, types.ETString, types.ETReal}[:len(args)]
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, argTps...)
	if err != nil {
		return nil, err
	}
	return &builtinStDistanceSphereSig{baseBuiltinFunc: bf}, nil
}

type builtinStDistanceSphereSig struct {
	baseBuiltinFunc
	expropt.SessionVarsPropReader
}

func (b *builtinStDistanceSphereSig) Clone() builtinFunc {
	newSig := &builtinStDistanceSphereSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
func (*builtinStDistanceSphereSig) RequiredOptionalEvalProps() OptionalEvalPropKeySet { return 0 }

// AllowedOptionalEvalProps lets KILL and max_execution_time stop a long call when there is a session.
func (b *builtinStDistanceSphereSig) AllowedOptionalEvalProps() OptionalEvalPropKeySet {
	return b.SessionVarsPropReader.RequiredOptionalEvalProps()
}

// evalReal keeps MySQL's check order: geometries, radius (NULL, or 3706 when not positive),
// operand types (3618 geographic, 3704 Cartesian), then on SRID 0 the degree range (3616/3617).
// SRID 0 coordinates are longitude and latitude in degrees. Overflow is 3049.
func (b *builtinStDistanceSphereSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	const fn = ast.StDistanceSphere
	srid, ops, isNull, err := evalMeasuredPair(ctx, fn, b.args, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	geographic := geosrs.Geographic(srid)
	radius := sphere.DefaultRadiusSRID0
	if geographic {
		radius = sphere.DefaultRadiusWGS84
	}
	if len(b.args) == 3 {
		if radius, isNull, err = b.args[2].EvalReal(ctx, row); isNull || err != nil {
			return 0, isNull, err
		}
		if radius <= 0 {
			return 0, false, ErrNonPositiveRadius.GenWithStackByArgs(fn)
		}
	}
	if !ops[0].pointOperand() || !ops[1].pointOperand() {
		if geographic {
			return 0, false, ErrNotImplementedForGeographicSRS.GenWithStackByArgs(fn, typePair(ops))
		}
		return 0, false, ErrNotImplementedForCartesianSRS.GenWithStackByArgs(fn, typePair(ops))
	}
	if !geographic {
		for _, g := range ops {
			if err := checkSphereRange(g.shape.Points); err != nil {
				return 0, false, errCoordinateRange(fn, err)
			}
		}
	}
	if ops[0].empty() || ops[1].empty() {
		return 0, true, nil
	}
	check, err := killCheck(ctx, b.SessionVarsPropReader)
	if err != nil {
		return 0, false, err
	}
	var d float64
	if geographic {
		d, err = sphere.PointsDistanceGeoDeg(ops[0].shape.Points, ops[1].shape.Points, ellipsoid.DegToRad4326, radius, check)
	} else {
		d, err = sphere.PointsDistanceSRID0Deg(ops[0].shape.Points, ops[1].shape.Points, radius, check)
	}
	if err != nil {
		return 0, false, err
	}
	if math.IsInf(d, 0) || math.IsNaN(d) {
		return 0, false, ErrStdOverflow.GenWithStackByArgs("INFINITY", fn)
	}
	return d, false, nil
}

// checkSphereRange checks degrees on an SRS that is not geographic, point by point, longitude
// first: a longitude within (-180, 180], a latitude within [-90, 90].
func checkSphereRange(xy []float64) error {
	for i := 0; i+1 < len(xy); i += 2 {
		switch {
		case xy[i] <= -180 || xy[i] > 180:
			return &geosrs.RangeError{Value: xy[i]}
		case xy[i+1] < -90 || xy[i+1] > 90:
			return &geosrs.RangeError{Latitude: true, Value: xy[i+1]}
		}
	}
	return nil
}

type stLengthFunctionClass struct {
	baseFunctionClass
}

func (c *stLengthFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString)
	if err != nil {
		return nil, err
	}
	return &builtinStLengthSig{bf}, nil
}

type builtinStLengthSig struct {
	baseBuiltinFunc
}

func (b *builtinStLengthSig) Clone() builtinFunc {
	newSig := &builtinStLengthSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalReal measures only a non-empty LINESTRING or MULTILINESTRING, in Andoyer metres on 4326;
// others are NULL. A length too large for a double is 1690.
func (b *builtinStLengthSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	const fn = ast.StLength
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	srid, g, err := readMeasured(ctx, fn, b.args[0], val)
	if err != nil {
		return 0, false, err
	}
	if g.typ != geocodec.TypeLineString && g.typ != geocodec.TypeMultiLineString || g.empty() {
		return 0, true, nil
	}
	var d float64
	if geosrs.Geographic(srid) {
		var acc ellipsoid.LengthAcc
		for _, l := range g.shape.Lines {
			acc.AddLineUnitDeg(l, ellipsoid.DegToRad4326, ellipsoid.WGS84)
		}
		d = acc.Result()
	} else {
		d = planar.Length(g.shape.Lines...)
	}
	if math.IsInf(d, 0) || math.IsNaN(d) {
		return 0, false, types.ErrOverflow.GenWithStackByArgs("Length", fn)
	}
	return d, false, nil
}
