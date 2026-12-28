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
	"encoding/binary"
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/stretchr/testify/require"
)

// TestSTDistanceStoredBody: a stored value's body is unchecked until read, so a corrupt one is
// 3037, even next to an empty operand.
func TestSTDistanceStoredBody(t *testing.T) {
	ctx := createContext(t)
	stored := func(typ geocodec.GeomType, body ...uint64) []byte {
		b := binary.LittleEndian.AppendUint32([]byte{geocodec.Version1}, 0)
		b = binary.LittleEndian.AppendUint32(append(b, 1), uint32(typ))
		for _, v := range body {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
		return b
	}
	nan := math.Float64bits(math.NaN())
	// A LINESTRING of 2 points that holds 1.
	corrupt := binary.LittleEndian.AppendUint32(stored(geocodec.TypeLineString), 2)
	corrupt = binary.LittleEndian.AppendUint64(corrupt, 0)
	corrupt = binary.LittleEndian.AppendUint64(corrupt, 0)
	empty := stored(geocodec.TypePoint, nan, nan)

	tp := types.NewFieldType(mysql.TypeGeometry)
	tp.SetCharset(charset.CharsetBin)
	tp.SetCollate(charset.CollationBin)
	for _, c := range []struct {
		a, b  []byte
		valid bool
	}{
		{corrupt, corrupt, false},
		{corrupt, empty, false},
		{empty, corrupt, false},
		{empty, empty, true},
	} {
		chk := chunk.NewChunkWithCapacity([]*types.FieldType{tp, tp}, 1)
		chk.AppendBytes(0, c.a)
		chk.AppendBytes(1, c.b)
		f, err := geometryFuncs[ast.StDistance].getFunction(ctx, []Expression{&Column{RetType: tp, Index: 0}, &Column{RetType: tp, Index: 1}})
		require.NoError(t, err)
		_, isNull, err := f.evalReal(ctx, chk.GetRow(0))
		if c.valid {
			require.NoError(t, err)
			require.True(t, isNull)
			continue
		}
		require.True(t, ErrGISInvalidData.Equal(err), "%v", err)
	}
}
