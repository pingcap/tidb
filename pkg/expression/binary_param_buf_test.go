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

	"github.com/pingcap/tidb/pkg/param"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestExecBinaryParamWithBufParityAndClear(t *testing.T) {
	var bInt, bUint, bDbl [8]byte
	var bFlt [4]byte
	binary.LittleEndian.PutUint64(bInt[:], uint64(^uint64(41))) // -42
	binary.LittleEndian.PutUint64(bUint[:], 123456789)
	binary.LittleEndian.PutUint32(bFlt[:], math.Float32bits(3.5))
	binary.LittleEndian.PutUint64(bDbl[:], math.Float64bits(6.25))

	params := []param.BinaryParam{
		{Tp: mysql.TypeNull, IsNull: true},
		{Tp: mysql.TypeLonglong, Val: bInt[:]},
		{Tp: mysql.TypeLonglong, IsUnsigned: true, Val: bUint[:]},
		{Tp: mysql.TypeFloat, Val: bFlt[:]},
		{Tp: mysql.TypeDouble, Val: bDbl[:]},
		{Tp: mysql.TypeVarString, Val: []byte("abc")},
		{Tp: mysql.TypeBlob, Val: []byte{1, 2, 3}},
		{Tp: mysql.TypeNewDecimal, Val: []byte("12.34")},
	}
	tc := types.DefaultStmtNoWarningContext

	want, err := ExecBinaryParam(tc, params)
	require.NoError(t, err)

	var buf BinaryParamBuf
	got, err := ExecBinaryParamWithBuf(tc, params, &buf)
	require.NoError(t, err)
	require.Len(t, got, len(want))
	for i := range want {
		wc := want[i].(*Constant)
		gc := got[i].(*Constant)
		require.Equal(t, wc.Value, gc.Value)
		require.Equal(t, wc.RetType.GetType(), gc.RetType.GetType())
		require.Equal(t, wc.RetType.GetFlag(), gc.RetType.GetFlag())
		require.Equal(t, wc.RetType.GetCharset(), gc.RetType.GetCharset())
		require.Equal(t, wc.RetType.GetCollate(), gc.RetType.GetCollate())
	}

	// Clear zeroes retained elements while keeping small backing arrays reusable.
	buf.Clear()
	require.Empty(t, buf.params)
	require.Empty(t, buf.items)
	for _, p := range buf.params[:cap(buf.params)] {
		require.Nil(t, p)
	}

	// Empty call clears buf rather than retaining prior elements.
	_, err = ExecBinaryParamWithBuf(tc, params, &buf)
	require.NoError(t, err)
	gotEmpty, err := ExecBinaryParamWithBuf(tc, nil, &buf)
	require.NoError(t, err)
	require.Nil(t, gotEmpty)
	require.Empty(t, buf.params)

	// Oversized (> 64) call drops reusable buffers cleanly.
	bigParams := make([]param.BinaryParam, 70)
	for i := range bigParams {
		bigParams[i] = param.BinaryParam{Tp: mysql.TypeLonglong, Val: bInt[:]}
	}
	gotBig, err := ExecBinaryParamWithBuf(tc, bigParams, &buf)
	require.NoError(t, err)
	require.Len(t, gotBig, 70)
	require.Empty(t, buf.params)
}
