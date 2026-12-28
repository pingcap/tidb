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

package core

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestWaitSecToMillis(t *testing.T) {
	require.Equal(t, int64(0), WaitSecToMillis(0))
	require.Equal(t, int64(1000), WaitSecToMillis(1))
	require.Equal(t, int64(50000), WaitSecToMillis(50))
	// The largest number of seconds that can be converted to milliseconds without overflow.
	require.Equal(t, int64(9223372036854775000), WaitSecToMillis(uint64(math.MaxInt64/1000)))
	// Values above the limit saturate to the "always wait" sentinel instead of overflowing.
	require.Equal(t, int64(math.MaxInt64), WaitSecToMillis(uint64(math.MaxInt64/1000)+1))
	require.Equal(t, int64(math.MaxInt64), WaitSecToMillis(math.MaxUint64))
}

func TestGetLockWaitTimeWithLargeWaitSec(t *testing.T) {
	ctx := mock.NewContext()
	ctx.GetSessionVars().SetInTxn(true)
	ctx.GetSessionVars().LockWaitTimeout = 50000

	lock, waitTime := getLockWaitTime(ctx, &ast.SelectLockInfo{LockType: ast.SelectLockForUpdate})
	require.True(t, lock)
	require.Equal(t, int64(50000), waitTime)

	lock, waitTime = getLockWaitTime(ctx, &ast.SelectLockInfo{LockType: ast.SelectLockForUpdateWaitN, WaitSec: 1})
	require.True(t, lock)
	require.Equal(t, int64(1000), waitTime)

	lock, waitTime = getLockWaitTime(ctx, &ast.SelectLockInfo{LockType: ast.SelectLockForUpdateWaitN, WaitSec: 5})
	require.True(t, lock)
	require.Equal(t, int64(5000), waitTime)

	// WAIT 18446744073709551615 used to overflow int64 and become -1000,
	// which made the lock waiter report 1205 immediately.
	lock, waitTime = getLockWaitTime(ctx, &ast.SelectLockInfo{LockType: ast.SelectLockForUpdateWaitN, WaitSec: math.MaxUint64})
	require.True(t, lock)
	require.Equal(t, int64(math.MaxInt64), waitTime)

	lock, waitTime = getLockWaitTime(ctx, &ast.SelectLockInfo{LockType: ast.SelectLockForShareNoWait})
	require.True(t, lock)
	require.Equal(t, int64(-1), waitTime)
}
