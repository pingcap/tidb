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

package domain_test

import (
	"context"
	"fmt"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/infoschema"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

type restartSessionManager struct {
	testkit.MockSessionManager
	killed atomic.Int32
}

// KillAllConnections records that restart invalidates session-local schema state.
func (m *restartSessionManager) KillAllConnections() { m.killed.Add(1) }

// TestRestartReloadsReplacedSchema reproduces a physical clone that replaces table
// metadata with equal, lower, or higher schema versions and a reused table ID. Populate both caches,
// replace the persisted metadata, and require the restart notification to reload it.
func TestRestartReloadsReplacedSchema(t *testing.T) {
	for _, cacheSize := range []string{"0", "1073741824"} {
		for _, delta := range []int64{-1, 0, 1} {
			t.Run(fmt.Sprintf("cache=%s/delta=%d", cacheSize, delta), func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := testkit.NewTestKit(t, store)
				manager := &restartSessionManager{}
				dom.InfoSyncer().SetSessionManager(manager)
				tk.MustExec("set global tidb_schema_cache_size = " + cacheSize)
				tk.MustExec("create table test.before_clone (id int)")
				old := dom.InfoSchema()
				db, ok := old.SchemaByName(model.NewCIStr("test"))
				require.True(t, ok)
				tbl, err := old.TableByName(context.Background(), db.Name, model.NewCIStr("before_clone"))
				require.NoError(t, err)
				replacement := tbl.Meta().Clone()
				replacement.Name = model.NewCIStr("after_clone")
				ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
				require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
					m := meta.NewMutator(txn)
					if err := m.UpdateTable(db.ID, replacement); err != nil {
						return err
					}
					ver, err := m.GenSchemaVersions(delta)
					if err != nil {
						return err
					}
					return m.SetSchemaDiff(&metamodel.SchemaDiff{Version: ver})
				}))
				require.NoError(t, dom.ResetInfoSchemaForRestart())
				require.Equal(t, int32(1), manager.killed.Load())
				current := dom.InfoSchema()
				require.Equal(t, old.SchemaMetaVersion()+delta, current.SchemaMetaVersion())
				loaded, err := current.TableByName(context.Background(), db.Name, replacement.Name)
				require.NoError(t, err)
				require.Equal(t, replacement.Name, loaded.Meta().Name)
				byID, ok := current.TableByID(context.Background(), replacement.ID)
				require.True(t, ok)
				require.Equal(t, replacement.Name, byID.Meta().Name)
				require.False(t, current.TableExists(db.Name, model.NewCIStr("before_clone")))
				tk.MustQuery("select count(*) from test.after_clone").Check(testkit.Rows("0"))
			})
		}
	}
}

// TestRestartPublishesDuringReentrantSnapshotLoad pauses an old snapshot loader,
// publishes a replacement, then re-enters snapshot loading as routine metadata
// SQL does on standby. Neither publication nor the nested lookup may wait for
// the outer loader, and its late cache writes must not restore the old history.
func TestRestartPublishesDuringReentrantSnapshotLoad(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.restart_snapshot (id int)")
	version, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	old := dom.InfoSchema()
	pinned := make(chan *infoschema.InfoCache, 1)
	resume := make(chan struct{})
	var resumeOnce sync.Once
	defer resumeOnce.Do(func() { close(resume) })
	var entered atomic.Bool
	require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/domain/afterSnapshotHistoryPinned", func(cache *infoschema.InfoCache) {
		if !entered.CompareAndSwap(false, true) {
			return
		}
		pinned <- cache
		<-resume
		_, nestedErr := dom.GetSnapshotInfoSchema(version.Ver)
		if nestedErr != nil {
			t.Error(nestedErr)
		}
		cache.Insert(infoschema.MockInfoSchemaWithSchemaVer(nil, old.SchemaMetaVersion()+1000), version.Ver)
	}))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/domain/afterSnapshotHistoryPinned")
	done := make(chan error, 1)
	go func() { _, err := dom.GetSnapshotInfoSchema(version.Ver); done <- err }()
	var history *infoschema.InfoCache
	select {
	case history = <-pinned:
	case <-time.After(10 * time.Second):
		t.Fatal("snapshot did not reach history pin")
	}
	reset := make(chan error, 1)
	go func() { reset <- dom.ResetInfoSchemaForRestart() }()
	select {
	case err := <-reset:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("restart waited for an in-flight snapshot")
	}
	require.NotSame(t, history.GetData(), dom.InfoCache().GetData())
	resumeOnce.Do(func() { close(resume) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("nested snapshot load deadlocked")
	}
	require.Equal(t, old.SchemaMetaVersion(), dom.InfoSchema().SchemaMetaVersion())
	require.Nil(t, dom.InfoCache().GetByVersion(old.SchemaMetaVersion()+1000))
	tk.MustQuery("select count(*) from test.restart_snapshot").Check(testkit.Rows("0"))
}
