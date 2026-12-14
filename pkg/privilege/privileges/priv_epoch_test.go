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

package privileges

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHandleEpochAndPrivSnapshotEpoch(t *testing.T) {
	h := &Handle{}
	h.priv.Store(newMySQLPrivilege())
	h.epoch.Store(1)

	up := NewUserPrivileges(h, nil)
	ep1 := up.PrivSnapshotEpoch()
	require.Equal(t, uint64(1), ep1)

	h.merge(newMySQLPrivilege(), map[string]struct{}{"alice": {}})
	ep2 := up.PrivSnapshotEpoch()
	require.Greater(t, ep2, ep1)

	upNil := NewUserPrivileges(nil, nil)
	require.Zero(t, upNil.PrivSnapshotEpoch())
}
