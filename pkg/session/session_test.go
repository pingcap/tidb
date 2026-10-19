// Copyright 2024 PingCAP, Inc.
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

package session

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/stretchr/testify/require"
)

func TestGetStartMode(t *testing.T) {
	require.Equal(t, ddl.Normal, getStartMode(currentBootstrapVersion, currentEEBootstrapVersion))

	require.Equal(t, ddl.Upgrade, getStartMode(currentBootstrapVersion-1, currentEEBootstrapVersion))
	require.Equal(t, ddl.Upgrade, getStartMode(currentBootstrapVersion, currentEEBootstrapVersion-1))

	require.Equal(t, ddl.Bootstrap, getStartMode(notBootstrapped, notBootstrapped))
}

func TestLazyTxnLockKeysFuncInvalid(t *testing.T) {
	txn := &LazyTxn{}

	err := txn.LockKeysFunc(context.Background(), nil, nil)
	require.Error(t, err)
	require.True(t, kv.ErrInvalidTxn.Equal(err))
}
