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

package metadatalocktest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestReview74754CachedTableWriteLeaseCommit(t *testing.T) {
	tk, tkDDL := newMDLKits(t)
	tk.MustExec("create table t_cache (a int primary key, b int)")
	tk.MustExec("insert into t_cache values (1, 1)")

	requireStarted := beginOnWriteReorg(t, tk, "t_cache")
	tkDDL.MustExec("alter table t_cache add index idx_b(b)")
	requireStarted()
	tkDDL.MustExec("alter table t_cache cache")

	// First access is after both DDLs. The transaction has not touched t_cache.
	tk.MustExec("insert into t_cache values (2, 2)")
	handle := onlyCachedTable(t, tk)
	leaseHandle, ok := handle.(interface {
		TakeStateRemoteHandleNoWait() tables.StateRemote
		PutStateRemoteHandle(tables.StateRemote)
	})
	require.Truef(t, ok, "cached handle %T cannot read its lease token", handle)
	lease := leaseHandle.TakeStateRemoteHandleNoWait()
	if lease != nil {
		leaseHandle.PutStateRemoteHandle(lease)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	commitDone := make(chan error, 1)
	go func() {
		_, err := tk.ExecWithContext(ctx, "commit")
		commitDone <- err
	}()

	select {
	case err := <-commitDone:
		require.NoError(t, err)
	case <-ctx.Done():
		if lease == nil {
			// Release the commit goroutine so the test can tear down the store.
			leaseHandle.PutStateRemoteHandle(nopStateRemote{})
		}
		select {
		case <-commitDone:
		case <-time.After(10 * time.Second):
			t.Error("commit goroutine did not exit during cleanup")
		}
		t.Fatal("commit did not finish before the cached-table write lease deadline")
	}
	tkDDL.MustQuery("select b from t_cache where a = 2").Check(testkit.Rows("2"))
}

func TestReview74754ForeignKeyCascadeHiddenIndex(t *testing.T) {
	tk, tkDDL := newMDLKits(t)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int primary key, pid int not null, extra int not null, key idx_old(pid), constraint fk_child_pid foreign key (pid) references parent(id) on delete cascade)")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("insert into child values (10, 1, 7)")

	requireStarted := beginOnWriteReorg(t, tk, "child")
	tkDDL.MustExec("alter table child add index idx_new(pid, extra)")
	requireStarted()
	tkDDL.MustExec("alter table child drop index idx_old")

	err := tk.ExecToErr("delete from parent where id = 1")
	if err != nil {
		code, hasCode := mysqlCode(err)
		if hasCode && int(code) == errno.ErrKeyDoesNotExist {
			t.Fatalf("cascade delete rejected the hidden replacement index with ErrKeyDoesNotExist (1176): %v", err)
		}
		t.Fatalf("old repeatable-read transaction cascade delete failed, mysql=%d hasCode=%v: %v", code, hasCode, err)
	}
	tk.MustExec("commit")
	tk.MustQuery("select id from parent").Check(testkit.Rows())
	tk.MustQuery("select id from child").Check(testkit.Rows())
}

func TestReview74754IndexFilterSnapshotComment(t *testing.T) {
	src := readRepoFile(t, "pkg/planner/core/preprocess.go")
	window := linesBefore(t, src, "infoIndices := make(map[string]int64, len(tableInfo.Indices))", 25)
	lower := strings.ToLower(window)
	if !strings.Contains(lower, "snapshot") && !strings.Contains(lower, "backfill") {
		t.Fatal("the public-index filter does not explain that an index with the same name and ID can become public after the transaction read snapshot, so the old transaction must not read backfill entries it cannot see")
	}
}

func TestReview74754BackfillStartFailureMessage(t *testing.T) {
	src := readRepoFile(t, "pkg/ddl/tests/metadatalock/mdl_test.go")
	const vague = `t.Fatal("transaction did not start during index backfill")`
	if strings.Contains(src, vague) {
		t.Fatal("TestMDLRRUpdateSchema says the transaction did not start during index backfill; the hook starts it after the first StateWriteReorganization schema sync and before backfill")
	}
}

func newMDLKits(t *testing.T) (*testkit.TestKit, *testkit.TestKit) {
	t.Helper()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	sv := server.CreateMockServer(t, store)
	sv.SetDomain(dom)
	dom.InfoSyncer().SetSessionManager(sv)
	t.Cleanup(func() { sv.Close() })

	conn1 := server.CreateMockConn(t, sv)
	tk := testkit.NewTestKitWithSession(t, store, conn1.Context().Session)
	conn2 := server.CreateMockConn(t, sv)
	tkDDL := testkit.NewTestKitWithSession(t, store, conn2.Context().Session)
	tk.MustExec("use test")
	tkDDL.MustExec("use test")
	tk.MustExec("set @@transaction_isolation='REPEATABLE-READ'")
	tk.MustExec("set @@tidb_txn_mode='pessimistic'")
	tk.MustQuery("select @@global.tidb_enable_metadata_lock").Check(testkit.Rows("1"))
	return tk, tkDDL
}

func beginOnWriteReorg(t *testing.T, tk *testkit.TestKit, tableName string) func() {
	t.Helper()
	var once sync.Once
	started := make(chan error, 1)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type == model.ActionAddIndex && job.TableName == tableName && job.SchemaState == model.StateWriteReorganization {
			once.Do(func() {
				started <- tk.ExecToErr("begin pessimistic")
			})
		}
	})
	return func() {
		t.Helper()
		select {
		case err := <-started:
			require.NoError(t, err)
		default:
			t.Fatalf("transaction did not start after the first StateWriteReorganization schema sync and before index backfill for %s", tableName)
		}
	}
}

func onlyCachedTable(t *testing.T, tk *testkit.TestKit) any {
	t.Helper()
	cached := tk.Session().GetSessionVars().TxnCtx.CachedTables
	require.Len(t, cached, 1)
	for _, handle := range cached {
		_, ok := handle.(table.CachedTable)
		require.Truef(t, ok, "transaction cached-table handle is %T", handle)
		return handle
	}
	require.FailNow(t, "missing cached table handle")
	return nil
}

type nopStateRemote struct{}

func (nopStateRemote) Load(context.Context, int64) (tables.CachedTableLockType, uint64, error) {
	return tables.CachedTableLockNone, 0, errors.New("reproduction cleanup")
}

func (nopStateRemote) LockForRead(context.Context, int64, uint64) (bool, error) {
	return false, errors.New("reproduction cleanup")
}

func (nopStateRemote) LockForWrite(context.Context, int64, time.Duration) (uint64, error) {
	return 0, errors.New("reproduction cleanup")
}

func (nopStateRemote) RenewReadLease(context.Context, int64, uint64, uint64) (uint64, error) {
	return 0, errors.New("reproduction cleanup")
}

func (nopStateRemote) RenewWriteLease(context.Context, int64, uint64) (bool, error) {
	return false, errors.New("reproduction cleanup")
}

var _ tables.StateRemote = nopStateRemote{}

func mysqlCode(err error) (uint16, bool) {
	if te, ok := errors.Cause(err).(*terror.Error); ok {
		return terror.ToSQLError(te).Code, true
	}
	return 0, false
}

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", rel))
	require.NoError(t, err)
	return string(data)
}

func linesBefore(t *testing.T, src, needle string, n int) string {
	t.Helper()
	idx := strings.Index(src, needle)
	require.NotEqual(t, -1, idx, "needle %q not found", needle)
	lines := strings.Split(src[:idx], "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
