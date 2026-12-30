// Copyright 2023 PingCAP, Inc.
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

package operator

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/stretchr/testify/require"
)

func TestPipelineAsyncMultiOperatorsWithoutError(t *testing.T) {
	words := `Bob hiT a ball, the hIt BALL flew far after it was hit.`
	splitted := strings.Split(words, " ")

	tasks := make([]stringTask, len(splitted))
	for i, word := range splitted {
		tasks[i] = stringTask(word)
	}

	for _, mockError := range []bool{false, true} {
		wctx := workerpool.NewContext(context.Background())

		var mostCommonWord stringTask
		source := NewSimpleDataSource(wctx, tasks)
		lower := makeLower(wctx)
		trimmer := makeTrimmer(wctx)
		counter := makeCounter(wctx, mockError)
		collector := makeCollector(wctx, &mostCommonWord)

		Compose[stringTask](source, lower)
		Compose[stringTask](lower, trimmer)
		Compose[stringTask](trimmer, counter)
		Compose[strCnt](counter, collector)

		pipeline := NewAsyncPipeline(source, lower, trimmer, counter, collector)
		require.Equal(
			t,
			"AsyncPipeline[SimpleDataSource[operator.stringTask] -> simpleOperator(AsyncOp[operator.stringTask, operator.stringTask]) -> simpleOperator(AsyncOp[operator.stringTask, operator.stringTask]) -> simpleOperator(AsyncOp[operator.stringTask, operator.strCnt]) -> simpleSink]",
			pipeline.String(),
		)
		err := pipeline.Execute()
		require.NoError(t, err)
		err = pipeline.Close()
		if mockError {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.EqualValues(t, mostCommonWord, "hit")
		}
	}
}

type mockCloseOperator struct {
	name     string
	closeErr error
	closed   bool
}

func (*mockCloseOperator) Open() error {
	return nil
}

func (o *mockCloseOperator) Close() error {
	o.closed = true
	return o.closeErr
}

func (o *mockCloseOperator) String() string {
	return o.name
}

func TestAsyncPipelineClosePreservesRootCauseError(t *testing.T) {
	dupKeyErr := errors.New("Duplicate entry '1' for key 'idx'")
	secondErr := errors.New("secondary real error")

	t.Run("downstream root cause wins over upstream context.Canceled", func(t *testing.T) {
		upstream := &mockCloseOperator{name: "source", closeErr: context.Canceled}
		downstream := &mockCloseOperator{name: "writer", closeErr: dupKeyErr}
		pipe := NewAsyncPipeline(upstream, downstream)
		require.NoError(t, pipe.Execute())

		err := pipe.Close()
		require.ErrorIs(t, err, dupKeyErr)
		require.True(t, upstream.closed)
		require.True(t, downstream.closed)
	})

	t.Run("first non-cancel error wins over wrapped cancel and later errors", func(t *testing.T) {
		op1 := &mockCloseOperator{name: "op1", closeErr: errors.Trace(context.Canceled)}
		op2 := &mockCloseOperator{name: "op2", closeErr: dupKeyErr}
		op3 := &mockCloseOperator{name: "op3", closeErr: secondErr}
		pipe := NewAsyncPipeline(op1, op2, op3)
		require.NoError(t, pipe.Execute())

		err := pipe.Close()
		require.ErrorIs(t, err, dupKeyErr)
		require.True(t, op1.closed)
		require.True(t, op2.closed)
		require.True(t, op3.closed)
	})

	t.Run("returns context.Canceled when all operator errors are cancellations", func(t *testing.T) {
		op1 := &mockCloseOperator{name: "op1", closeErr: context.Canceled}
		op2 := &mockCloseOperator{name: "op2", closeErr: errors.Trace(context.Canceled)}
		pipe := NewAsyncPipeline(op1, op2)
		require.NoError(t, pipe.Execute())

		err := pipe.Close()
		require.ErrorIs(t, err, context.Canceled)
	})
}

type strCnt struct {
	str stringTask
	cnt int
}

type stringTask string

func (stringTask) RecoverArgs() (metricsLabel string, funcInfo string, err error) {
	return "", "", nil
}

func makeLower(ctx *workerpool.Context) *simpleOperator[stringTask, stringTask] {
	return newSimpleOperator(
		ctx,
		func(task stringTask) stringTask {
			return stringTask(strings.ToLower(string(task)))
		}, 3)
}

func makeTrimmer(ctx *workerpool.Context) *simpleOperator[stringTask, stringTask] {
	var nonAlphaRegex = regexp.MustCompile(`[^a-zA-Z0-9]+`)
	return newSimpleOperator(
		ctx,
		func(s stringTask) stringTask {
			return stringTask(nonAlphaRegex.ReplaceAllString(string(s), ""))
		}, 3)
}

func makeCounter(ctx *workerpool.Context, mockError bool) *simpleOperator[stringTask, strCnt] {
	strCntMap := make(map[stringTask]int)
	strCntMapMu := sync.Mutex{}
	return newSimpleOperator(
		ctx,
		func(s stringTask) strCnt {
			strCntMapMu.Lock()
			old := strCntMap[s]
			strCntMap[s] = old + 1
			strCntMapMu.Unlock()
			if mockError {
				ctx.OnError(errors.Errorf("mock error for testing"))
			}
			return strCnt{s, old + 1}
		}, 3)
}

func makeCollector(ctx *workerpool.Context, v *stringTask) *simpleSink[strCnt] {
	maxCnt := 0
	maxMu := sync.Mutex{}
	return newSimpleSink(
		ctx,
		func(sc strCnt) {
			maxMu.Lock()
			if sc.cnt > maxCnt {
				maxCnt = sc.cnt
				*v = sc.str
			}
			maxMu.Unlock()
		})
}
