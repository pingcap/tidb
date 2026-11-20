// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package schemaver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

func TestMDLWaitsForBothFusedSQLMembers(t *testing.T) {
	originalMDL := variable.EnableMDL.Swap(true)
	t.Cleanup(func() { variable.EnableMDL.Store(originalMDL) })
	const mockInfo = "github.com/pingcap/tidb/pkg/domain/infosync/mockGetAllServerInfo"
	t.Cleanup(func() {
		if err := failpoint.Disable(mockInfo); err != nil {
			t.Error(err)
		}
	})
	for _, test := range []struct {
		name         string
		localTiKV    string
		rustStart    int64
		acknowledged string
		pending      string
	}{
		{name: "fused_go_starts_later", localTiKV: "127.0.0.1:20160", rustStart: 10, acknowledged: "go", pending: "rust"},
		{name: "fused_same_start_second", localTiKV: "127.0.0.1:20160", rustStart: 20, acknowledged: "go", pending: "rust"},
		{name: "fused_rust_starts_later", localTiKV: "127.0.0.1:20160", rustStart: 30, acknowledged: "rust", pending: "go"},
		{name: "ordinary_go_restart", rustStart: 10, acknowledged: "go"},
	} {
		t.Run(test.name, func(t *testing.T) {
			members := map[string]*infosync.ServerInfo{}
			for _, member := range []infosync.StaticServerInfo{
				{ID: "go", IP: "127.0.0.1", Port: 4000, StatusPort: 10080, StartTimestamp: 20, LocalTiKVAddr: test.localTiKV},
				{ID: "rust", IP: "127.0.0.1", Port: 4000, StatusPort: 20180, StartTimestamp: test.rustStart, LocalTiKVAddr: test.localTiKV},
				// An expired registration for the same Rust endpoint must not add another wait.
				{ID: "old-rust", IP: "127.0.0.1", Port: 4000, StatusPort: 20180, StartTimestamp: 1, LocalTiKVAddr: test.localTiKV},
			} {
				members[member.ID] = &infosync.ServerInfo{StaticServerInfo: member}
			}
			data, err := json.Marshal(members)
			if err != nil {
				t.Fatal(err)
			}
			if err := failpoint.Enable(mockInfo, fmt.Sprintf("return(`%s`)", data)); err != nil {
				t.Fatal(err)
			}
			// Exercise the production wait boundary with received per-job versions.
			syncer := NewEtcdSyncer(nil, "go").(*etcdSyncer)
			versions := syncer.jobSchemaVerMatchOrSet(1, nil)
			versions.add(test.acknowledged, 100)
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			err = syncer.WaitVersionSynced(ctx, 1, 100)
			cancel()
			if test.pending == "" {
				if err != nil {
					t.Fatalf("ordinary Go restart must ignore the old registration: %v", err)
				}
				return
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("WaitVersionSynced with only %s acknowledged = %v, want deadline while %s holds MDL", test.acknowledged, err, test.pending)
			}
			versions.add(test.pending, 100)
			ctx, cancel = context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := syncer.WaitVersionSynced(ctx, 1, 100); err != nil {
				t.Fatalf("WaitVersionSynced after all current members acknowledged = %v", err)
			}
		})
	}
}
