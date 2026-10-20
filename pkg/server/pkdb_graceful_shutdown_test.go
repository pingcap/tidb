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

package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestRunWithStartHookDeliversShutdown(t *testing.T) {
	wasRunInGoTest := RunInGoTest
	RunInGoTest = false
	t.Cleanup(func() { RunInGoTest = wasRunInGoTest })

	for _, test := range []struct {
		name         string
		cancelBefore bool
	}{
		{name: "canceled before startup", cancelBefore: true},
		{name: "canceled after startup"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			socketDir, err := os.MkdirTemp("", "tdb-")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, os.RemoveAll(socketDir)) })
			cfg := util.NewTestConfig()
			cfg.Host = ""
			cfg.Port = 0
			cfg.Socket = filepath.Join(socketDir, "tidb.sock")
			cfg.Status.ReportStatus = false
			svr, err := NewServer(cfg, NewTiDBDriver(store))
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if test.cancelBefore {
				cancel()
			}

			type startedState struct {
				listenerReady bool
				healthy       bool
			}
			started := make(chan startedState, 1)
			runDone := make(chan error, 1)
			var stopShutdown func() bool
			go func() {
				runDone <- svr.RunWithStartHook(nil, func() {
					started <- startedState{svr.socket != nil, svr.health.Load()}
					stopShutdown = context.AfterFunc(ctx, svr.Close)
				})
			}()

			select {
			case state := <-started:
				require.True(t, state.listenerReady)
				require.True(t, state.healthy)
			case err := <-runDone:
				t.Fatalf("server exited before start hook: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("server start hook was not called")
			}
			cancel()
			select {
			case err := <-runDone:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("server did not exit after cancellation")
			}
			if stopShutdown != nil {
				stopShutdown()
			}
		})
	}
}
