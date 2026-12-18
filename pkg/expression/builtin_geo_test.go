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
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestGeometryFunctionCorruptStoredValue(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeGeometry)
	tp.SetCharset(charset.CharsetBin)
	tp.SetCollate(charset.CollationBin)
	for _, fn := range []string{ast.StAsText, ast.StAsBinary, ast.StAsEWKB, ast.StAsEWKT} {
		f, err := geometryFuncs[fn].getFunction(ctx, []Expression{&Column{RetType: tp, Index: 0}})
		require.NoError(t, err)
		eval := func(stored []byte) error {
			input := chunk.NewChunkWithCapacity([]*types.FieldType{tp}, 1)
			input.AppendBytes(0, stored)
			_, _, err := f.evalString(ctx, input.GetRow(0))
			return err
		}
		// No version byte, an unknown one, and a root header cut short.
		for _, stored := range [][]byte{{}, {0x02, 0, 0, 0, 0}, {0x01}, {0x01, 0xE6, 0x10, 0, 0, 0x01}} {
			err := eval(stored)
			require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%s %x: %v", fn, stored, err)
		}
		// A body cut short, or with a count past its end; ST_AsEWKB copies the body unread.
		if fn == ast.StAsEWKB {
			continue
		}
		for _, stored := range [][]byte{
			{0x01, 0, 0, 0, 0, 0x01, 0x01, 0, 0, 0},
			{0x01, 0, 0, 0, 0, 0x01, 0x02, 0, 0, 0, 5, 0, 0, 0},
			{0x01, 0, 0, 0, 0, 0x01, 0x07, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0x7F},
		} {
			err := eval(stored)
			require.True(t, ErrGISInvalidData.Equal(err), "%s %x: %v", fn, stored, err)
		}
	}
}
