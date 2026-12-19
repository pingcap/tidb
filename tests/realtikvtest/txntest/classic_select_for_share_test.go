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

package txntest

import (
	"context"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestClassicSelectForShare(t *testing.T) {
	if !*realtikvtest.WithRealTiKV || kerneltype.IsNextGen() {
		t.Skip("requires Classic TiKV shared primary support")
	}
	store := realtikvtest.CreateMockStoreAndSetup(t)
	newTK := func() *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_select_for_share = on")
		return tk
	}
	reader, peer, writer := newTK(), newTK(), newTK()
	reader.MustExec("create table shared_read (id int primary key, u int not null, v int, unique key uk(u))")
	reader.MustExec("insert into shared_read values (1,11,101),(2,22,202)")
	tblID := external.GetTableByName(t, reader, "test", "shared_read").Meta().ID
	row1 := tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(1))
	st := store.(interface {
		GetTiKVClient() tikv.Client
		SetTiKVClient(tikv.Client)
	})
	// Wait for TiKV to register the blocked request before racing another transaction.
	startWait := func(t *testing.T, tk *testkit.TestKit, sql string) <-chan error {
		t.Helper()
		txn, err := tk.Session().Txn(true)
		require.NoError(t, err)
		ts := txn.StartTS()
		done := make(chan error, 1)
		go func() { done <- tk.ExecToErr(sql) }()
		requireStorageLockWait(t, store, ts, row1)
		return done
	}

	shareRow1 := func() {
		reader.MustExec("begin pessimistic")
		peer.MustExec("begin pessimistic")
		reader.MustQuery("select v from shared_read where u=11 lock in share mode").Check(testkit.Rows("101"))
		peer.MustQuery("select v from shared_read ignore index(uk) where u=11 for share").Check(testkit.Rows("101"))
	}
	t.Run("upgrade wakes while ordinary writer stays blocked", func(t *testing.T) {
		shareRow1()
		reader.MustExec("set tidb_enable_select_for_share=off")
		t.Cleanup(func() { reader.MustExec("set tidb_enable_select_for_share=on") })
		upgraded := startWait(t, reader, "update shared_read set v=111 where id=1")
		writer.MustExec("begin pessimistic")
		wrote := startWait(t, writer, "update shared_read set v=222 where id=1")

		peer.MustExec("rollback")
		require.NoError(t, <-upgraded)
		requireTxnLockAcquiring(t, writer)
		reader.MustExec("rollback")
		require.NoError(t, <-wrote)
		writer.MustExec("rollback")
	})

	t.Run("two distinct upgraders abort the second transaction", func(t *testing.T) {
		shareRow1()
		peer.MustExec("insert into shared_read values (3,33,303)")
		first := startWait(t, reader, "update shared_read set v=111 where id=1")
		peer.MustGetErrCode("update shared_read set v=222 where id=1", errno.ErrLockDeadlock)
		require.False(t, peer.Session().GetSessionVars().InTxn())
		peer.MustExec("commit")
		require.NoError(t, <-first)
		reader.MustExec("rollback")
		writer.MustQuery("select v from shared_read where id=3").Check(testkit.Rows())
	})

	t.Run("NOWAIT preserves partial upgrades", func(t *testing.T) {
		reader.MustExec("begin pessimistic")
		peer.MustExec("begin pessimistic")
		reader.MustQuery("select id from shared_read where id in (1,2) for share").Sort().Check(testkit.Rows("1", "2"))
		peer.MustQuery("select id from shared_read where id=2 for share").Check(testkit.Rows("2"))
		reader.MustGetErrCode("select id from shared_read where id in (1,2) for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)

		peer.MustExec("rollback")
		writer.MustExec("begin pessimistic")
		writer.MustGetErrCode("select id from shared_read where id=1 for share nowait", errno.ErrLockAcquireFailAndNoWaitSet)
		writer.MustQuery("select id from shared_read where id=2 for share nowait").Check(testkit.Rows("2"))
		writer.MustExec("rollback")
		reader.MustExec("commit")
	})

	for _, id := range []int64{1, 2} {
		t.Run(fmt.Sprintf("lost shared lock on row %d", id), func(t *testing.T) {
			t1 := newTK()
			t1.MustExec("begin pessimistic")
			txn, err := t1.Session().Txn(true)
			require.NoError(t, err)
			orig := st.GetTiKVClient()
			capClient := &captureSharedLockClient{
				Client: orig, targetStartTS: txn.StartTS(),
				targetKey: tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(id)),
			}
			st.SetTiKVClient(capClient)
			t.Cleanup(func() { st.SetTiKVClient(orig) })
			t1.MustQuery("select id from shared_read where id in (1,2) for share").Sort().Check(testkit.Rows("1", "2"))
			t1.MustExec("insert into shared_read values (99,99,99)")
			require.NoError(t, capClient.rollbackCapturedSharedLock(context.Background()))
			t1.MustGetErrCode(fmt.Sprintf("update shared_read set v=999 where id=%d", id), errno.ErrSharedLockLost)
			require.False(t, t1.Session().GetSessionVars().InTxn())
			require.Nil(t, t1.Session().TxnInfo())
			writer.MustQuery("select id from shared_read where id=99").Check(testkit.Rows())
			writer.MustExec("begin pessimistic")
			writer.MustQuery("select id from shared_read where id in (1,2) for update nowait").Sort().Check(testkit.Rows("1", "2"))
			writer.MustExec("rollback")
		})
	}

	t.Run("missing unique key", func(t *testing.T) {
		tk := newTK()
		tk.MustExec("set transaction_isolation='READ-COMMITTED'")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("select id from shared_read where u=7 for share").Check(testkit.Rows())
		writer.MustExec("insert into shared_read values (7,7,77)")
		tk.MustQuery("select id from shared_read where u in (7,99) for share").Check(testkit.Rows("7"))
		writer.MustExec("begin pessimistic")
		writer.MustGetErrCode("select id from shared_read where id=7 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
		writer.MustExec("rollback")
		tk.MustExec("rollback")
	})

	t.Run("savepoint rollback preserves shared and upgraded locks", func(t *testing.T) {
		t1, ext := newTK(), newTK()
		t1.MustExec("create table sfs_sp (id int primary key, v int)")
		t1.MustExec("insert into sfs_sp values (1,10),(2,20),(3,30)")
		t1.MustExec("begin pessimistic")
		t1.MustQuery("select id from sfs_sp where id in (1,3) for share").Sort().Check(testkit.Rows("1", "3"))
		t1.MustExec("savepoint sp1")
		t1.MustExec("update sfs_sp set v=11 where id=1")
		t1.MustExec("update sfs_sp set v=22 where id=2")
		t1.MustExec("rollback to sp1")

		ext.MustExec("begin pessimistic")
		ext.MustGetErrCode("select id from sfs_sp where id=1 for share nowait", errno.ErrLockAcquireFailAndNoWaitSet)
		ext.MustGetErrCode("select id from sfs_sp where id=3 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
		ext.MustQuery("select id from sfs_sp where id=3 for share nowait").Check(testkit.Rows("3"))
		ext.MustExec("rollback")
		t1.MustExec("commit")
		ext.MustQuery("select id, v from sfs_sp order by id").Check(testkit.Rows("1 10", "2 20", "3 30"))
	})

	t.Run("foreign key cascade with select for share", func(t *testing.T) {
		allowForeignKeyCheckInSharedLockForTest(t)
		tk := newTK()
		tk.MustExec("set @@global.tidb_enable_foreign_key = 1")
		t.Cleanup(func() { tk.MustExec("set @@global.tidb_enable_foreign_key = default") })
		tk.MustExec("set foreign_key_checks=1, tidb_foreign_key_check_in_shared_lock=on")
		prepareSharedLockUpgradeTables(tk, "on update cascade on delete cascade")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("select id from parent where id in (1,2) for share").Sort().Check(testkit.Rows("1", "2"))
		tk.MustExec("insert into child values (1,1),(2,2)")
		tk.MustExec("update parent set id=11 where id=1")
		tk.MustExec("delete from parent where id=2")
		tk.MustExec("commit")
		tk.MustQuery("select id, v from parent order by id").Check(testkit.Rows("11 0"))
		tk.MustQuery("select id, pid from child order by id").Check(testkit.Rows("1 11"))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("coprocessor resolves secondary lock with shared primary", func(t *testing.T) {
		t1, t2, t3 := newTK(), newTK(), newTK()
		t1.MustExec("create table sfs_cop (id int primary key, v int)")
		t1.MustExec("insert into sfs_cop values (1,10),(2,20)")
		t1.MustExec("set tidb_enable_async_commit=off, tidb_enable_1pc=off")
		t1.MustExec("begin pessimistic")
		t2.MustExec("begin pessimistic")
		t1.MustQuery("select id from sfs_cop where id=1 for share").Check(testkit.Rows("1"))
		t2.MustQuery("select id from sfs_cop where id=1 for share").Check(testkit.Rows("1"))
		t1.MustExec("update sfs_cop set v=50 where id=2")
		txn1, err := t1.Session().Txn(false)
		require.NoError(t, err)
		startTS := txn1.StartTS()

		testfailpoint.Enable(t, "tikvclient/twoPCRequestBatchSizeLimit", "return")
		testfailpoint.Enable(t, "tikvclient/beforeCommitSecondaries", `return("skip")`)
		t1.MustExec("commit")
		t1.Session().GetCommitWaitGroup().Wait()
		testfailpoint.Disable(t, "tikvclient/beforeCommitSecondaries")
		testfailpoint.Disable(t, "tikvclient/twoPCRequestBatchSizeLimit")

		tblID := external.GetTableByName(t, t3, "test", "sfs_cop").Meta().ID
		key2 := tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(2))
		locks, _, err := tikv.NewRegionLockResolver("sfs-cop", store.(tikv.Storage)).
			ScanLocksInOneRegion(tikv.NewBackoffer(context.Background(), 5000), key2, key2.PrefixNext(), startTS, 16)
		require.NoError(t, err)
		require.Len(t, locks, 1)
		require.Equal(t, startTS, locks[0].TxnID)

		t3.MustQuery("select sum(v) from sfs_cop").Check(testkit.Rows("60"))
		t3.MustExec("begin pessimistic")
		t3.MustGetErrCode("select id from sfs_cop where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
		t2.MustExec("rollback")
		t3.MustQuery("select id from sfs_cop where id=1 for update nowait").Check(testkit.Rows("1"))
		t3.MustExec("rollback")
	})
}
