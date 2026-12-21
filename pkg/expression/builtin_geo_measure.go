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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
)

var (
	_ functionClass = &stLengthFunctionClass{}
)

var (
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
