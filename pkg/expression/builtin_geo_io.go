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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/pingcap/tidb/pkg/util/hack"
)

var (
	_ functionClass = &stGeomFromEWKBFunctionClass{}
	_ functionClass = &stAsEWKBFunctionClass{}
)

var (
	_ builtinFunc = &builtinStGeomFromEWKBSig{}
	_ builtinFunc = &builtinStAsEWKBSig{}
)

type stAsEWKBFunctionClass struct {
	baseFunctionClass
}

func (c *stAsEWKBFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setLongStringResultType(bf, true)
	return &builtinStAsEWKBSig{bf}, nil
}

type builtinStAsEWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStAsEWKBSig) Clone() builtinFunc {
	newSig := &builtinStAsEWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString implements ST_AsEWKB(g), TiDB's: little-endian EWKB with the SRID, longitude
// first, Z and M included. Bytes that are not typed GEOMETRY are checked as a bare value.
func (b *builtinStAsEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsEWKB
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	in := hack.Slice(val)
	var bare []byte
	if IsGeometry(ctx, b.args[0]) {
		bare, err = geocodec.StoredToBare(in)
	} else {
		bare, _, _, err = geocodec.ParseColumnValue(in)
	}
	if err != nil {
		return "", false, errGeometryBytes(fn, in, IsGeometry(ctx, b.args[0]))
	}
	ewkb, err := geocodec.ToEWKB(bare)
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	return string(ewkb), false, nil
}

type stGeomFromEWKBFunctionClass struct {
	baseFunctionClass
}

func (c *stGeomFromEWKBFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStGeomFromEWKBSig{bf}, nil
}

type builtinStGeomFromEWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromEWKBSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromEWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString implements ST_GeomFromEWKB(ewkb), TiDB's: EWKB in either byte order, Z, M and
// any SRID included, longitude first; on 4326 in range. A geometry argument is ERROR 3037
// unless NULL, as for ST_GeomFromWKB.
func (b *builtinStGeomFromEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromEWKB
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if IsGeometry(ctx, b.args[0]) {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	stored, srid, env, err := geocodec.FromEWKB(hack.Slice(val))
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	if env.NotEmpty {
		if err := geosrs.CheckEnvelope(srid, env.MinX, env.MinY, env.MaxX, env.MaxY); err != nil {
			return "", false, errCoordinateRange(fn, err)
		}
	}
	return string(hack.String(stored)), false, nil
}
