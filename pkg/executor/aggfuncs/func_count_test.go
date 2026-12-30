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

package aggfuncs_test

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/dgryski/go-farm"
	"github.com/pingcap/tidb/pkg/executor/aggfuncs"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func genApproxDistinctMergePartialResult(begin, end uint64) string {
	o := aggfuncs.NewPartialResult4ApproxCountDistinct()
	encodedBytes := make([]byte, 8)
	for i := begin; i < end; i++ {
		binary.LittleEndian.PutUint64(encodedBytes, i)
		x := farm.Hash64(encodedBytes)
		o.InsertHash64(x)
	}
	return string(o.Serialize())
}

func TestMergePartialResult4Count(t *testing.T) {
	tester := buildAggTester(ast.AggFuncCount, mysql.TypeLonglong, 0, 5, 5, 3, 8)
	testMergePartialResult(t, tester)

	tester = buildAggTester(ast.AggFuncApproxCountDistinct, mysql.TypeLonglong, 0, 5, genApproxDistinctMergePartialResult(0, 5), genApproxDistinctMergePartialResult(2, 5), 5)
	testMergePartialResult(t, tester)
}

func TestCount(t *testing.T) {
	tests := []aggTest{
		buildAggTester(ast.AggFuncCount, mysql.TypeLonglong, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeFloat, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDouble, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeNewDecimal, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeString, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDate, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDuration, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeJSON, 0, 5, 0, 5),
	}
	for i, test := range tests {
		t.Run(fmt.Sprintf("%s_%d", test.funcName, i), func(t *testing.T) {
			testAggFunc(t, test)
		})
	}
	tests2 := []multiArgsAggTest{
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeLonglong, mysql.TypeLonglong}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeFloat, mysql.TypeFloat}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDouble, mysql.TypeDouble}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeNewDecimal, mysql.TypeNewDecimal}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeString, mysql.TypeString}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDate, mysql.TypeDate}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDuration, mysql.TypeDuration}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeJSON, mysql.TypeJSON}, mysql.TypeLonglong, 5, 0, 5),
	}
	for i, test := range tests2 {
		t.Run(fmt.Sprintf("%s_%d", test.funcName, i), func(t *testing.T) {
			testMultiArgsAggFunc(t, mock.NewContext(), test)
		})
	}

	tests3 := []aggTest{
		buildAggTester(ast.AggFuncCount, mysql.TypeLonglong, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeFloat, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDouble, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeNewDecimal, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeString, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDate, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeDuration, 0, 5, 0, 5),
		buildAggTester(ast.AggFuncCount, mysql.TypeJSON, 0, 5, 0, 5),
	}
	for _, test := range tests3 {
		testAggFunc(t, test)
	}

	tests4 := []multiArgsAggTest{
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeLonglong, mysql.TypeLonglong}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeFloat, mysql.TypeFloat}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDouble, mysql.TypeDouble}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeNewDecimal, mysql.TypeNewDecimal}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeString, mysql.TypeString}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDate, mysql.TypeDate}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDuration, mysql.TypeDuration}, mysql.TypeLonglong, 5, 0, 5),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeJSON, mysql.TypeJSON}, mysql.TypeLonglong, 5, 0, 5),
	}

	for i, test := range tests4 {
		t.Run(fmt.Sprintf("%s_%d", test.funcName, i), func(t *testing.T) {
			testMultiArgsAggFunc(t, mock.NewContext(), test)
		})
	}

	for _, funcName := range []string{ast.AggFuncCount, ast.AggFuncApproxCountDistinct} {
		test := buildMultiArgsAggTester(funcName, []byte{mysql.TypeNewDecimal, mysql.TypeString}, mysql.TypeLonglong, 2, 0, 2)
		test.dataGens = []func(i int) types.Datum{
			func(i int) types.Datum { return types.NewDecimalDatum(types.NewDecFromInt([]int64{1, 65540}[i])) },
			func(i int) types.Datum { return types.NewStringDatum([]string{"\x00\x00", ""}[i]) },
		}
		t.Run(funcName+"_decimal_boundary", func(t *testing.T) {
			testMultiArgsAggFunc(t, mock.NewContext(), test)
		})
	}
}

func TestMemCount(t *testing.T) {
	tests := []aggMemTest{
		buildAggMemTester(ast.AggFuncCount, mysql.TypeLonglong, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeFloat, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDouble, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeNewDecimal, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeString, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDate, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDuration, 0, 5,
			aggfuncs.DefPartialResult4CountSize, defaultUpdateMemDeltaGens, false),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeLonglong, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctIntSize+hack.DefBucketMemoryUsageForSetInt64, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeFloat, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctRealSize+hack.DefBucketMemoryUsageForSetFloat64, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDouble, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctRealSize+hack.DefBucketMemoryUsageForSetFloat64, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeNewDecimal, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctDecimalSize+hack.DefBucketMemoryUsageForSetString, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeString, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctStringSize+hack.DefBucketMemoryUsageForSetString, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDate, 0, 5,
			aggfuncs.DefPartialResult4CountWithDistinctSize+hack.DefBucketMemoryUsageForSetString, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeDuration, 0, 5,
			aggfuncs.DefPartialResult4CountDistinctDurationSize+hack.DefBucketMemoryUsageForSetInt64, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncCount, mysql.TypeJSON, 0, 5,
			aggfuncs.DefPartialResult4CountWithDistinctSize+hack.DefBucketMemoryUsageForSetString, distinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncApproxCountDistinct, mysql.TypeLonglong, 0, 5,
			aggfuncs.DefPartialResult4ApproxCountDistinctSize, approxCountDistinctUpdateMemDeltaGens, true),
		buildAggMemTester(ast.AggFuncApproxCountDistinct, mysql.TypeString, 0, 5,
			aggfuncs.DefPartialResult4ApproxCountDistinctSize, approxCountDistinctUpdateMemDeltaGens, true),
	}
	for i, test := range tests {
		t.Run(fmt.Sprintf("%s_%d", test.aggTest.funcName, i), func(t *testing.T) {
			testAggMemFunc(t, test)
		})
	}
}

func TestWriteTime(t *testing.T) {
	tt, err := types.ParseDate(types.DefaultStmtNoWarningContext, "2020-11-11")
	require.NoError(t, err)

	buf := make([]byte, 16)
	for i := range buf {
		buf[i] = uint8(255)
	}
	aggfuncs.WriteTime(buf, tt)
	for i := range buf {
		require.False(t, buf[i] == uint8(255))
	}
}

func BenchmarkCount(b *testing.B) {
	ctx := mock.NewContext()

	rowNum := 50000
	tests := []aggTest{
		buildAggTester(ast.AggFuncCount, mysql.TypeLonglong, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeFloat, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeDouble, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeNewDecimal, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeString, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeDate, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeDuration, 0, rowNum, 0, rowNum),
		buildAggTester(ast.AggFuncCount, mysql.TypeJSON, 0, rowNum, 0, rowNum),
	}
	for _, test := range tests {
		benchmarkAggFunc(b, ctx, test)
	}

	tests2 := []multiArgsAggTest{
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeLonglong, mysql.TypeLonglong}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeFloat, mysql.TypeFloat}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDouble, mysql.TypeDouble}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeNewDecimal, mysql.TypeNewDecimal}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeString, mysql.TypeString}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDate, mysql.TypeDate}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeDuration, mysql.TypeDuration}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncCount, []byte{mysql.TypeJSON, mysql.TypeJSON}, mysql.TypeLonglong, rowNum, 0, rowNum),
	}
	for _, test := range tests2 {
		benchmarkMultiArgsAggFunc(b, ctx, test)
	}

	tests3 := []multiArgsAggTest{
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeLonglong, mysql.TypeLonglong}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeFloat, mysql.TypeFloat}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDouble, mysql.TypeDouble}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeNewDecimal, mysql.TypeNewDecimal}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeString, mysql.TypeString}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDate, mysql.TypeDate}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeDuration, mysql.TypeDuration}, mysql.TypeLonglong, rowNum, 0, rowNum),
		buildMultiArgsAggTester(ast.AggFuncApproxCountDistinct, []byte{mysql.TypeJSON, mysql.TypeJSON}, mysql.TypeLonglong, rowNum, 0, rowNum),
	}
	for _, test := range tests3 {
		benchmarkMultiArgsAggFunc(b, ctx, test)
	}
}
