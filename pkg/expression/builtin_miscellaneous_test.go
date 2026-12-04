// Copyright 2021 PingCAP, Inc.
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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestInetAton(t *testing.T) {
	ctx := createContext(t)
	tbl := []struct {
		Input    any
		Expected any
	}{
		{"", nil},
		{nil, nil},
		{"255.255.255.255", 4294967295},
		{"0.0.0.0", 0},
		{"127.0.0.1", 2130706433},
		{"0.0.0.256", nil},
		{"113.14.22.3", 1896748547},
		{"127", 127},
		{"127.255", 2130706687},
		{"127,256", nil},
		{"127.2.1", 2130837505},
		{"123.2.1.", nil},
		{"127.0.0.1.1", nil},
	}

	dtbl := tblToDtbl(tbl)
	fc := funcs[ast.InetAton]
	for _, tt := range dtbl {
		f, err := fc.getFunction(ctx, datumsToConstants(tt["Input"]))
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		if tt["Expected"][0].IsNull() && !tt["Input"][0].IsNull() {
			require.True(t, terror.ErrorEqual(err, errWrongValueForType))
		} else {
			require.NoError(t, err)
			testutil.DatumEqual(t, tt["Expected"][0], d)
		}
	}
}

func TestIsIPv4(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     string
		expect any
	}{
		{"192.168.1.1", 1},
		{"255.255.255.255", 1},
		{"10.t.255.255", 0},
		{"10.1.2.3.4", 0},
		{"2001:250:207:0:0:eef2::1", 0},
		{"::ffff:1.2.3.4", 0},
		{"1...1", 0},
		{"192.168.1.", 0},
		{".168.1.2", 0},
		{"168.1.2", 0},
		{"1.2.3.4.5", 0},
	}
	fc := funcs[ast.IsIPv4]
	for _, test := range tests {
		ip := types.NewStringDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}
	// test NULL input for is_ipv4
	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestIsUUID(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		uuid   string
		expect any
	}{
		{"6ccd780c-baba-1026-9564-5b8c656024db", 1},
		{"6CCD780C-BABA-1026-9564-5B8C656024DB", 1},
		{"6ccd780cbaba102695645b8c656024db", 1},
		{"{6ccd780c-baba-1026-9564-5b8c656024db}", 1},
		{"6ccd780c-baba-1026-9564-5b8c6560", 0},
		{"6CCD780C-BABA-1026-9564-5B8C656024DQ", 0},
		// Test leading/trailing spaces should return 0 to match MySQL behavior
		{" 6ccd780c-baba-1026-9564-5b8c656024db", 0},
		{"6ccd780c-baba-1026-9564-5b8c656024db ", 0},
		{" 6ccd780c-baba-1026-9564-5b8c656024db ", 0},
		// This is a bug in google/uuid#60
		{"{99a9ad03-5298-11ec-8f5c-00ff90147ac3*", 1},
		// This is a format google/uuid support, while mysql doesn't
		{"urn:uuid:99a9ad03-5298-11ec-8f5c-00ff90147ac3", 1},
	}

	fc := funcs[ast.IsUUID]
	for _, test := range tests {
		uuid := types.NewStringDatum(test.uuid)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{uuid}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}

	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestUUID(t *testing.T) {
	uuidGenFuncs := []struct {
		funcName      string
		expectVersion uuid.Version
	}{
		{ast.UUID, uuid.Version(1)},
		{ast.UUIDv4, uuid.Version(4)},
		{ast.UUIDv7, uuid.Version(7)},
	}
	for _, tf := range uuidGenFuncs {
		t.Run(tf.funcName, func(t *testing.T) {
			ctx := createContext(t)
			f, err := newFunctionForTest(ctx, tf.funcName)
			require.NoError(t, err)
			d, err := f.Eval(ctx, chunk.Row{})
			require.NoError(t, err)
			u, err := uuid.Parse(d.GetString())
			require.NoError(t, err)
			require.Equal(t, tf.expectVersion, u.Version(), "Must generate a UUIDv%d", u.Version())
			parts := strings.Split(d.GetString(), "-")
			require.Equal(t, 5, len(parts))
			for i, p := range parts {
				switch i {
				case 0:
					require.Equal(t, 8, len(p))
				case 1:
					require.Equal(t, 4, len(p))
				case 2:
					require.Equal(t, 4, len(p))
				case 3:
					require.Equal(t, 4, len(p))
				case 4:
					require.Equal(t, 12, len(p))
				}
			}
			_, err = funcs[tf.funcName].getFunction(ctx, datumsToConstants(nil))
			require.NoError(t, err)
		})
	}
}

func TestUUIDVersion(t *testing.T) {
	ctx := createContext(t)
	tbl := []struct {
		arg string
		ret int
	}{
		{"5f13f854-d74a-11f0-9b7a-0ae0156bd76b", 1},
		{"c6437ef1-5b86-3a4e-a071-c2d4ad414e65", 3},
		{"a3e3b4a1-ea6d-471e-9860-8303a8b261f6", 4},
		{"271a8175-dadd-5df9-b0bd-20a4a0b441e6", 5},
		{"1f0e48c1-7860-69cc-9b3f-35f89c103d4d", 6},
		{"019b1440-87b7-7380-ab00-ce413e795004", 7},
	}
	for _, tt := range tbl {
		fc := funcs[ast.UUIDVersion]
		f, err := fc.getFunction(ctx, datumsToConstants(types.MakeDatums(tt.arg)))
		require.NoError(t, err)
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(tt.ret), r,
			fmt.Sprintf("UUID_VERSION('%s') = %d (got %v)", tt.arg, tt.ret, r))
	}
}

func TestUUIDTimestamp(t *testing.T) {
	ctx := createContext(t)
	tbl := []struct {
		arg  string
		ret  float64
		null bool
	}{
		{"5f13f854-d74a-11f0-9b7a-0ae0156bd76b", 1765537487.118139, false}, // v1
		{"c6437ef1-5b86-3a4e-a071-c2d4ad414e65", 0, true},                  // v3
		{"a3e3b4a1-ea6d-471e-9860-8303a8b261f6", 0, true},                  // v4
		{"271a8175-dadd-5df9-b0bd-20a4a0b441e6", 0, true},                  // v5
		{"1f0e48c1-7860-69cc-9b3f-35f89c103d4d", 1766995078.970004, false}, // v6
		{"019b1440-87b7-7380-ab00-ce413e795004", 1765571332.023000, false}, // v7
		{"00000000-0000-0000-0000-000000000000", 0, true},                  // Nil UUID
		{"ffffffff-ffff-ffff-ffff-ffffffffffff", 0, true},                  // Max UUID
	}
	for _, tt := range tbl {
		fc := funcs[ast.UUIDTimestamp]
		f, err := fc.getFunction(ctx, datumsToConstants(types.MakeDatums(tt.arg)))
		require.NoError(t, err)
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		if tt.null {
			require.True(t, r.IsNull())
		} else {
			testutil.DatumEqual(t, types.NewDatum(types.NewDecFromFloatForTest(tt.ret)), r,
				fmt.Sprintf("UUID_TIMESTAMP('%s') = %v (got %v)", tt.arg, tt.ret, r))
		}
	}
}

func TestAnyValue(t *testing.T) {
	ctx := createContext(t)
	tbl := []struct {
		arg any
		ret any
	}{
		{nil, nil},
		{1234, 1234},
		{-0x99, -0x99},
		{3.1415926, 3.1415926},
		{"Hello, World", "Hello, World"},
	}
	for _, tt := range tbl {
		fc := funcs[ast.AnyValue]
		f, err := fc.getFunction(ctx, datumsToConstants(types.MakeDatums(tt.arg)))
		require.NoError(t, err)
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(tt.ret), r)
	}
}

func TestAnyValueHybridStringEvalWithIntSig(t *testing.T) {
	ctx := createContext(t)
	enumTp := types.NewFieldType(mysql.TypeEnum)
	enumTp.SetElems([]string{"a", "b"})
	enumTp.AddFlag(mysql.EnumSetAsIntFlag)
	setTp := types.NewFieldType(mysql.TypeSet)
	setTp.SetElems([]string{"a", "b"})
	setTp.AddFlag(mysql.EnumSetAsIntFlag)
	bitTp := types.NewFieldType(mysql.TypeBit)

	tests := []struct {
		name     string
		tp       *types.FieldType
		appendFn func(*chunk.Chunk)
		expected string
	}{
		{
			name: "enum",
			tp:   enumTp,
			appendFn: func(chk *chunk.Chunk) {
				chk.AppendEnum(0, types.Enum{Name: "b", Value: 2})
			},
			expected: "b",
		},
		{
			name: "set",
			tp:   setTp,
			appendFn: func(chk *chunk.Chunk) {
				chk.AppendSet(0, types.Set{Name: "a,b", Value: 3})
			},
			expected: "a,b",
		},
		{
			name: "bit",
			tp:   bitTp,
			appendFn: func(chk *chunk.Chunk) {
				chk.AppendBytes(0, []byte{0x01})
			},
			expected: "\x01",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col := &Column{Index: 0, RetType: tt.tp}
			f, err := funcs[ast.AnyValue].getFunction(ctx, []Expression{col})
			require.NoError(t, err)
			require.IsType(t, &builtinIntAnyValueSig{}, f)

			input := chunk.New([]*types.FieldType{tt.tp}, 1, 1)
			tt.appendFn(input)
			got, isNull, err := f.evalString(ctx, input.GetRow(0))
			require.NoError(t, err)
			require.False(t, isNull)
			require.Equal(t, tt.expected, got)

			result := chunk.NewColumn(types.NewFieldType(mysql.TypeString), 1)
			require.NoError(t, f.vecEvalString(ctx, input, result))
			require.False(t, result.IsNull(0))
			require.Equal(t, tt.expected, result.GetString(0))
		})
	}
}

func TestIsIPv6(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     string
		expect any
	}{
		{"2001:250:207:0:0:eef2::1", 1},
		{"2001:0250:0207:0001:0000:0000:0000:ff02", 1},
		{"2001:250:207::eff2::1，", 0},
		{"192.168.1.1", 0},
		{"::ffff:1.2.3.4", 1},
	}
	fc := funcs[ast.IsIPv6]
	for _, test := range tests {
		ip := types.NewStringDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}
	// test NULL input for is_ipv6
	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestInetNtoa(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     int
		expect any
	}{
		{167773449, "10.0.5.9"},
		{2063728641, "123.2.0.1"},
		{0, "0.0.0.0"},
		{545460846593, nil},
		{-1, nil},
		{math.MaxUint32, "255.255.255.255"},
	}
	fc := funcs[ast.InetNtoa]
	for _, test := range tests {
		ip := types.NewDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}

	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

// inet6NtoaArg builds an INET6_NTOA argument constant with either a binary or a
// non-binary (utf8mb4) charset, so the tests can exercise MySQL's rule that only
// a binary string of 4 or 16 bytes is rendered (see issue #59461).
func inet6NtoaArg(val []byte, binaryChs bool) Expression {
	var ft *types.FieldType
	if binaryChs {
		ft = types.NewFieldType(mysql.TypeVarString)
		types.SetBinChsClnFlag(ft)
	} else {
		ft = types.NewFieldTypeWithCollation(mysql.TypeVarString, charset.CollationUTF8MB4, types.UnspecifiedLength)
	}
	return &Constant{Value: types.NewBytesDatum(val), RetType: ft}
}

func TestInet6NtoaArgInvalid(t *testing.T) {
	binTp := types.NewFieldType(mysql.TypeVarString)
	types.SetBinChsClnFlag(binTp)
	strTp := types.NewFieldTypeWithCollation(mysql.TypeVarString, charset.CollationUTF8MB4, types.UnspecifiedLength)
	// A binary string of 4 or 16 bytes is the only valid shape.
	require.False(t, inet6NtoaArgInvalid(binTp, 4))
	require.False(t, inet6NtoaArgInvalid(binTp, 16))
	// A binary string of any other length is rejected.
	require.True(t, inet6NtoaArgInvalid(binTp, 5))
	require.True(t, inet6NtoaArgInvalid(binTp, 0))
	// A non-binary argument is rejected even at a valid length.
	require.True(t, inet6NtoaArgInvalid(strTp, 4))
	require.True(t, inet6NtoaArgInvalid(strTp, 16))
}

func TestInet6NtoA(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip        []byte
		binaryChs bool
		expect    any
	}{
		// Success cases: binary strings of 4 or 16 bytes.
		{[]byte{0x00, 0x00, 0x00, 0x00}, true, "0.0.0.0"},
		{[]byte{0x0A, 0x00, 0x05, 0x09}, true, "10.0.5.9"},
		{[]byte{0xFD, 0xFE, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x5A, 0x55, 0xCA, 0xFF, 0xFE,
			0xFA, 0x90, 0x89}, true, "fdfe::5a55:caff:fefa:9089"},
		{[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0x01,
			0x02, 0x03, 0x04}, true, "::ffff:1.2.3.4"},
		{[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF,
			0xFF, 0xFF, 0xFF}, true, "::ffff:255.255.255.255"},
		// Fail cases: wrong length, still a binary string.
		{[]byte{}, true, nil},                 // missing bytes
		{[]byte{0x0A, 0x00, 0x05}, true, nil}, // missing a byte ipv4
		{[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF,
			0xFF, 0xFF}, true, nil}, // missing a byte ipv6
		// Fail cases: non-binary argument at a valid length (issue #59461).
		{[]byte("1234"), false, nil},             // INET6_NTOA(1234) -> "1234", 4 bytes
		{[]byte("abcdefghijklmnop"), false, nil}, // 16 bytes, non-binary
	}
	fc := funcs[ast.Inet6Ntoa]
	for _, test := range tests {
		f, err := fc.getFunction(ctx, []Expression{inet6NtoaArg(test.ip, test.binaryChs)})
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}

	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestInet6AtoN(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     string
		expect any
	}{
		{"0.0.0.0", []byte{0x00, 0x00, 0x00, 0x00}},
		{"10.0.5.9", []byte{0x0A, 0x00, 0x05, 0x09}},
		{"fdfe::5a55:caff:fefa:9089", []byte{0xFD, 0xFE, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x5A, 0x55, 0xCA, 0xFF, 0xFE, 0xFA, 0x90, 0x89}},
		{"::ffff:1.2.3.4", []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0x01, 0x02, 0x03, 0x04}},
		{"", nil},
		{"Not IP address", nil},
		{"1.0002.3.4", nil},
		{"1.2.256", nil},
		{"\x00", nil},
		{"fe80::3%eth0", nil},
		{"198.51.100.0/24", nil},
		{"::ffff:255.255.255.255", []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}},
	}
	fc := funcs[ast.Inet6Aton]
	invalidCount := 0
	for _, test := range tests {
		ctx.GetSessionVars().StmtCtx.SetWarnings(nil)
		ip := types.NewDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		expect := types.NewDatum(test.expect)
		if expect.IsNull() {
			require.NoError(t, err)
			require.True(t, result.IsNull())
			require.Equal(t, uint16(1), ctx.GetSessionVars().StmtCtx.WarningCount())
			invalidCount++
			// Strict DML must propagate invalid input rather than append a warning.
			sc := ctx.GetSessionVars().StmtCtx
			sc.SetWarnings(nil)
			sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(false))
			_, err = evalBuiltinFunc(f, ctx, chunk.Row{})
			require.True(t, terror.ErrorEqual(err, errWrongValueForType))
			require.Zero(t, sc.WarningCount())
			sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(true))
		} else {
			require.NoError(t, err)
			testutil.DatumEqual(t, expect, result)
			require.Zero(t, ctx.GetSessionVars().StmtCtx.WarningCount())
		}
	}

	ctx.GetSessionVars().StmtCtx.SetWarnings(nil)
	ft := types.NewFieldType(mysql.TypeVarString)
	vec, err := fc.getFunction(ctx, []Expression{&Column{Index: 0, RetType: ft}})
	require.NoError(t, err)
	require.True(t, vec.vectorized() && vec.isChildrenVectorized())
	input := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, len(tests)+1)
	for _, test := range tests {
		input.AppendString(0, test.ip)
	}
	input.AppendNull(0)
	output := chunk.NewColumn(vec.getRetTp(), len(tests)+1)
	require.NoError(t, vec.vecEvalString(ctx, input, output))
	for i, test := range tests {
		require.Equal(t, test.expect == nil, output.IsNull(i))
		if test.expect != nil {
			require.Equal(t, string(test.expect.([]byte)), output.GetString(i))
		}
	}
	require.True(t, output.IsNull(len(tests)))
	require.Equal(t, uint16(invalidCount), ctx.GetSessionVars().StmtCtx.WarningCount())
	sc := ctx.GetSessionVars().StmtCtx
	sc.SetWarnings(nil)
	sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(false))
	require.True(t, terror.ErrorEqual(vec.vecEvalString(ctx, input, output), errWrongValueForType))
	require.Zero(t, sc.WarningCount())
	sc.SetTypeFlags(sc.TypeFlags().WithTruncateAsWarning(true))

	// Warnings are formatted lazily; reusing chunk/eval buffers across batches must not overwrite earlier warning args.
	sc.SetWarnings(nil)
	reuseChunk := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, 1)
	reuseChunk.AppendString(0, "bad0001")
	_, err = evalBuiltinFunc(vec, ctx, reuseChunk.GetRow(0))
	require.NoError(t, err)
	reuseChunk.Reset()
	reuseChunk.AppendString(0, "bad0002")
	_, err = evalBuiltinFunc(vec, ctx, reuseChunk.GetRow(0))
	require.NoError(t, err)
	warns := sc.GetWarnings()
	require.Len(t, warns, 2)
	require.Contains(t, warns[0].Err.Error(), "Incorrect string value: 'bad0001' for function inet6_aton")
	require.Contains(t, warns[1].Err.Error(), "Incorrect string value: 'bad0002' for function inet6_aton")

	sc.SetWarnings(nil)
	lowerArg, err := newFunctionForTest(ctx, ast.Lower, &Column{Index: 0, RetType: ft})
	require.NoError(t, err)
	vecReuse, err := fc.getFunction(ctx, []Expression{lowerArg})
	require.NoError(t, err)
	require.True(t, vecReuse.vectorized() && vecReuse.isChildrenVectorized())
	batch1 := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, 1)
	batch1.AppendString(0, "BAD0001")
	batch2 := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, 1)
	batch2.AppendString(0, "BAD0002")
	require.NoError(t, vecReuse.vecEvalString(ctx, batch1, output))
	require.NoError(t, vecReuse.vecEvalString(ctx, batch2, output))
	warns = sc.GetWarnings()
	require.Len(t, warns, 2)
	require.Contains(t, warns[0].Err.Error(), "Incorrect string value: 'bad0001' for function inet6_aton")
	require.Contains(t, warns[1].Err.Error(), "Incorrect string value: 'bad0002' for function inet6_aton")

	ctx.GetSessionVars().StmtCtx.SetWarnings(nil)
	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
	require.Zero(t, ctx.GetSessionVars().StmtCtx.WarningCount())
}

func TestIsIPv4Mapped(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     []byte
		expect any
	}{
		{[]byte{}, 0},
		{[]byte{0x10, 0x10, 0x10, 0x10}, 0},
		{[]byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0xff, 0xff, 0x1, 0x2, 0x3, 0x4}, 1},
		{[]byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0xff, 0xff, 0x1, 0x2, 0x3, 0x4}, 0},
		{[]byte{0x0, 0x1, 0x2, 0x3, 0x4, 0x5, 0x6}, 0},
	}
	fc := funcs[ast.IsIPv4Mapped]
	for _, test := range tests {
		ip := types.NewDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}

	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestIsIPv4Compat(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		ip     []byte
		expect any
	}{
		{[]byte{}, 0},
		{[]byte{0x10, 0x10, 0x10, 0x10}, 0},
		{[]byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x2, 0x3, 0x4}, 1},
		{[]byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x1, 0x2, 0x3, 0x4}, 0},
		{[]byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0xff, 0xff, 0x1, 0x2, 0x3, 0x4}, 0},
		{[]byte{0x0, 0x1, 0x2, 0x3, 0x4, 0x5, 0x6}, 0},
	}
	fc := funcs[ast.IsIPv4Compat]
	for _, test := range tests {
		ip := types.NewDatum(test.ip)
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{ip}))
		require.NoError(t, err)
		result, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, types.NewDatum(test.expect), result)
	}

	var argNull types.Datum
	f, _ := fc.getFunction(ctx, datumsToConstants([]types.Datum{argNull}))
	r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, r.IsNull())
}

func TestNameConst(t *testing.T) {
	ctx := createContext(t)
	dec := types.NewDecFromFloatForTest(123.123)
	tm := types.NewTime(types.FromGoTime(time.Now()), mysql.TypeDatetime, 6)
	du := types.Duration{Duration: 12*time.Hour + 1*time.Minute + 1*time.Second, Fsp: types.DefaultFsp}
	cases := []struct {
		colName string
		arg     any
		isNil   bool
		asserts func(d types.Datum)
	}{
		{"test_int", 3, false, func(d types.Datum) {
			require.Equal(t, int64(3), d.GetInt64())
		}},
		{"test_float", 3.14159, false, func(d types.Datum) {
			require.Equal(t, 3.14159, d.GetFloat64())
		}},
		{"test_string", "TiDB", false, func(d types.Datum) {
			require.Equal(t, "TiDB", d.GetString())
		}},
		{"test_null", nil, true, func(d types.Datum) {
			require.Equal(t, types.KindNull, d.Kind())
		}},
		{"test_decimal", dec, false, func(d types.Datum) {
			require.Equal(t, dec.String(), d.GetMysqlDecimal().String())
		}},
		{"test_time", tm, false, func(d types.Datum) {
			require.Equal(t, tm.String(), d.GetMysqlTime().String())
		}},
		{"test_duration", du, false, func(d types.Datum) {
			require.Equal(t, du.String(), d.GetMysqlDuration().String())
		}},
	}

	for _, c := range cases {
		f, err := newFunctionForTest(ctx, ast.NameConst, primitiveValsToConstants(ctx, []any{c.colName, c.arg})...)
		require.NoError(t, err)
		d, err := f.Eval(ctx, chunk.Row{})
		require.NoError(t, err)
		c.asserts(d)
	}
}

func TestUUIDToBin(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		args       []any
		expect     any
		isNil      bool
		getWarning bool
		getError   bool
	}{
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c656024db"},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"6CCD780C-BABA-1026-9564-5B8C656024DB"},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"6ccd780cbaba102695645b8c656024db"},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"{6ccd780c-baba-1026-9564-5b8c656024db}"},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c656024db", 0},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c656024db", 1},
			[]byte{0x10, 0x26, 0xBA, 0xBA, 0x6C, 0xCD, 0x78, 0x0C, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			false,
			false,
		},
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c656024db", "a"},
			[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB},
			false,
			true,
			false,
		},
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c6560"},
			[]byte{},
			false,
			false,
			true,
		},
		{
			// Test leading/trailing spaces should cause error to match MySQL behavior
			[]any{" 6ccd780c-baba-1026-9564-5b8c656024db"},
			[]byte{},
			false,
			false,
			true,
		},
		{
			[]any{"6ccd780c-baba-1026-9564-5b8c656024db "},
			[]byte{},
			false,
			false,
			true,
		},
		{
			[]any{" 6ccd780c-baba-1026-9564-5b8c656024db "},
			[]byte{},
			false,
			false,
			true,
		},
		{
			[]any{nil},
			[]byte{},
			true,
			false,
			false,
		},
	}

	for _, test := range tests {
		preWarningCnt := ctx.GetSessionVars().StmtCtx.WarningCount()
		f, err := newFunctionForTest(ctx, ast.UUIDToBin, primitiveValsToConstants(ctx, test.args)...)
		require.NoError(t, err)

		result, err := f.Eval(ctx, chunk.Row{})
		if test.getError {
			require.Error(t, err)
		} else if test.getWarning {
			require.NoError(t, err)
			require.Equal(t, preWarningCnt+1, ctx.GetSessionVars().StmtCtx.WarningCount())
		} else {
			require.NoError(t, err)
			if test.isNil {
				require.Equal(t, types.KindNull, result.Kind())
			} else {
				testutil.DatumEqual(t, types.NewDatum(test.expect), result)
			}
		}
	}

	_, err := funcs[ast.UUIDToBin].getFunction(ctx, []Expression{NewZero()})
	require.NoError(t, err)
}

func TestBinToUUID(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		args       []any
		expect     string
		isNil      bool
		getWarning bool
		getError   bool
	}{
		{
			[]any{[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB}},
			"6ccd780c-baba-1026-9564-5b8c656024db",
			false,
			false,
			false,
		},
		{
			[]any{[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB}, 1},
			"baba1026-780c-6ccd-9564-5b8c656024db",
			false,
			false,
			false,
		},
		{
			[]any{[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60, 0x24, 0xDB}, "a"},
			"6ccd780c-baba-1026-9564-5b8c656024db",
			false,
			true,
			false,
		},
		{
			[]any{[]byte{0x6C, 0xCD, 0x78, 0x0C, 0xBA, 0xBA, 0x10, 0x26, 0x95, 0x64, 0x5B, 0x8C, 0x65, 0x60}},
			"",
			false,
			false,
			true,
		},
		{
			[]any{nil},
			"",
			true,
			false,
			false,
		},
	}

	for _, test := range tests {
		preWarningCnt := ctx.GetSessionVars().StmtCtx.WarningCount()
		f, err := newFunctionForTest(ctx, ast.BinToUUID, primitiveValsToConstants(ctx, test.args)...)
		require.NoError(t, err)

		result, err := f.Eval(ctx, chunk.Row{})
		if test.getError {
			require.Error(t, err)
		} else if test.getWarning {
			require.NoError(t, err)
			require.Equal(t, preWarningCnt+1, ctx.GetSessionVars().StmtCtx.WarningCount())
		} else {
			require.NoError(t, err)
			if test.isNil {
				require.Equal(t, types.KindNull, result.Kind())
			} else {
				require.Equal(t, test.expect, result.GetString())
			}
		}
	}

	_, err := funcs[ast.BinToUUID].getFunction(ctx, []Expression{NewZero()})
	require.NoError(t, err)
}

func TestTidbShard(t *testing.T) {
	ctx := createContext(t)

	fc := funcs[ast.TiDBShard]

	// tidb_shard(-1) == 81, ......
	args := makeDatums([]int{-1, 0, 1, 9999999999999999})
	res := makeDatums([]int{81, 167, 214, 63})
	for i, arg := range args {
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{arg}))
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, res[i], d)
	}

	// tidb_shard("string") always return 167
	args2 := makeDatums([]string{"abc", "ope", "wopddd"})
	res2 := makeDatums([]int{167})
	for _, arg := range args2 {
		f, err := fc.getFunction(ctx, datumsToConstants([]types.Datum{arg}))
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		testutil.DatumEqual(t, res2[0], d)
	}

	args3 := makeDatums([]int{-1, 0, 1, 9999999999999999})
	{
		_, err := fc.getFunction(ctx, datumsToConstants(args3))
		require.Error(t, err)
	}
}
