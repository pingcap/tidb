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
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

// lostSharedReadReply drops a successful response below the region request sender,
// so the reader must retry the same already-applied lock RPC.
type lostSharedReadReply struct {
	tikv.Client
	startTS     uint64
	key         []byte
	firstReadTS atomic.Uint64
	replayTS    atomic.Uint64
}

func (c *lostSharedReadReply) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err != nil || resp == nil || req.Type != tikvrpc.CmdPessimisticLock {
		return resp, err
	}
	lock := req.PessimisticLock()
	if lock.StartVersion != c.startTS || len(lock.Mutations) != 1 ||
		lock.Mutations[0].Op != kvrpcpb.Op_SharedPessimisticLock || !bytes.Equal(lock.Mutations[0].Key, c.key) {
		return resp, nil
	}
	if r, ok := resp.Resp.(*kvrpcpb.PessimisticLockResponse); ok && r.RegionError == nil && len(r.Errors) == 0 {
		if c.firstReadTS.CompareAndSwap(0, lock.ForUpdateTs) {
			return nil, errors.New("test: shared lock response lost after apply")
		}
		c.replayTS.Store(lock.ForUpdateTs)
	}
	return resp, nil
}

func TestClassicSelectForShare(t *testing.T) {
	if !*realtikvtest.WithRealTiKV || kerneltype.IsNextGen() {
		t.Skip("requires Classic TiKV shared primary support")
	}
	store := realtikvtest.CreateMockStoreAndSetup(t)
	reader, peer, writer := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	for _, tk := range []*testkit.TestKit{reader, peer, writer} {
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_select_for_share = on")
	}
	reader.MustExec("create table shared_read (id int primary key, u int not null, v int, unique key uk(u))")
	reader.MustExec("insert into shared_read values (1,11,101),(2,22,202)")
	writer.MustExec("set innodb_lock_wait_timeout = 1")

	t.Run("shared holders across executors", func(t *testing.T) {
		for _, tc := range []struct {
			query string
			rows  [][]any
		}{
			{"select v from shared_read where id=1 for share", testkit.Rows("101")},
			{"select v from shared_read where u=11 lock in share mode", testkit.Rows("101")},
			{"select v from shared_read where id in (1,2) for share", testkit.Rows("101", "202")},
			{"select v from shared_read ignore index(uk) where u=11 for share", testkit.Rows("101")},
		} {
			reader.MustExec("begin pessimistic")
			peer.MustExec("begin pessimistic")
			reader.MustQuery(tc.query).Sort().Check(tc.rows)
			peer.MustQuery(tc.query).Sort().Check(tc.rows)
			writer.MustExec("begin pessimistic")
			writer.MustGetErrCode("select v from shared_read where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
			reader.MustExec("commit")
			writer.MustGetErrCode("select v from shared_read where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
			peer.MustExec("rollback")
			writer.MustQuery("select v from shared_read where id=1 for update nowait").Check(testkit.Rows("101"))
			writer.MustExec("commit")
		}
	})

	t.Run("missing keys match FOR UPDATE on the same access path", func(t *testing.T) {
		for _, level := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
			reader.MustExec("set transaction_isolation='" + level + "'")
			for _, tc := range []struct{ hint, plan string }{{"", "Point_Get"}, {"ignore index(uk)", "TableFullScan"}} {
				var updateBlocked bool
				for _, clause := range []string{"for update", "for share"} {
					reader.MustExec("begin pessimistic")
					q := "select id from shared_read " + tc.hint + " where u=7 " + clause
					require.Contains(t, fmt.Sprint(reader.MustQuery("explain format='brief' "+q).Rows()), tc.plan)
					reader.MustQuery(q).Check(testkit.Rows())
					insert := "insert into shared_read values (7,7,77)"
					_, err := writer.Exec(insert)
					blocked := err != nil
					if blocked {
						var sqlErr *terror.Error
						require.ErrorAs(t, err, &sqlErr)
						require.EqualValues(t, errno.ErrLockWaitTimeout, terror.ToSQLError(sqlErr).Code)
					}
					if clause == "for update" {
						updateBlocked = blocked
					} else {
						require.Equal(t, updateBlocked, blocked, "%s, %s", level, tc.plan)
					}
					if level == "READ-COMMITTED" {
						require.False(t, blocked)
					}
					reader.MustExec("rollback")
					if blocked {
						writer.MustExec(insert)
					}
					writer.MustExec("delete from shared_read where id=7")
				}
			}
		}
	})

	t.Run("lost successful RC point read reply", func(t *testing.T) {
		reader.MustExec("set transaction_isolation='READ-COMMITTED'")
		reader.MustExec("begin pessimistic")
		txn, err := reader.Session().Txn(true)
		require.NoError(t, err)
		id := external.GetTableByName(t, reader, "test", "shared_read").Meta().ID
		st := store.(interface {
			GetTiKVClient() tikv.Client
			SetTiKVClient(tikv.Client)
		})
		orig := st.GetTiKVClient()
		drop := &lostSharedReadReply{Client: orig, startTS: txn.StartTS(), key: tablecodec.EncodeRowKeyWithHandle(id, kv.IntHandle(1))}
		st.SetTiKVClient(drop)
		t.Cleanup(func() { st.SetTiKVClient(orig) })
		reader.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		require.NotZero(t, drop.firstReadTS.Load())
		require.Equal(t, drop.firstReadTS.Load(), drop.replayTS.Load())
		reader.MustExec("commit")
	})

	t.Run("upgrade wakes while ordinary writer stays blocked", func(t *testing.T) {
		reader.MustExec("begin pessimistic")
		peer.MustExec("begin pessimistic")
		reader.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		peer.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		txn, err := reader.Session().Txn(false)
		require.NoError(t, err)
		key := tablecodec.EncodeRowKeyWithHandle(external.GetTableByName(t, reader, "test", "shared_read").Meta().ID, kv.IntHandle(1))

		upgraded := make(chan error, 1)
		go func() { upgraded <- reader.ExecToErr("update shared_read set v=111 where id=1") }()
		requireStorageLockWait(t, store, txn.StartTS(), key)
		writer.MustExec("set innodb_lock_wait_timeout = 10")
		writer.MustExec("begin pessimistic")
		writerTxn, err := writer.Session().Txn(true)
		require.NoError(t, err)
		wrote := make(chan error, 1)
		go func() { wrote <- writer.ExecToErr("update shared_read set v=222 where id=1") }()
		requireStorageLockWait(t, store, writerTxn.StartTS(), key)

		peer.MustExec("rollback")
		require.NoError(t, <-upgraded)
		requireTxnLockAcquiring(t, writer)
		reader.MustExec("rollback")
		require.NoError(t, <-wrote)
		writer.MustExec("rollback")
	})

	t.Run("two distinct upgraders abort the second transaction", func(t *testing.T) {
		reader.MustExec("begin pessimistic")
		peer.MustExec("begin pessimistic")
		reader.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		peer.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		peer.MustExec("insert into shared_read values (3,33,303)")
		txn, err := reader.Session().Txn(false)
		require.NoError(t, err)
		key := tablecodec.EncodeRowKeyWithHandle(external.GetTableByName(t, reader, "test", "shared_read").Meta().ID, kv.IntHandle(1))
		first := make(chan error, 1)
		go func() { first <- reader.ExecToErr("update shared_read set v=111 where id=1") }()
		requireStorageLockWait(t, store, txn.StartTS(), key)
		peer.MustGetErrCode("update shared_read set v=222 where id=1", errno.ErrLockDeadlock)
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

	t.Run("upgrade survives disabling new shared reads", func(t *testing.T) {
		reader.MustExec("begin pessimistic")
		reader.MustQuery("select v from shared_read where id=1 for share").Check(testkit.Rows("101"))
		reader.MustExec("set tidb_enable_select_for_share = off")
		reader.MustExec("update shared_read set v=102 where id=1")
		reader.MustExec("commit")
		writer.MustQuery("select v from shared_read where id=1").Check(testkit.Rows("102"))
	})

	newTK := func() *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_select_for_share = on")
		return tk
	}
	requireErrCode := func(t *testing.T, err error, code uint16) {
		t.Helper()
		var sqlErr *terror.Error
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, code, terror.ToSQLError(sqlErr).Code)
	}

	t.Run("shared lock lost aborts transaction", func(t *testing.T) {
		tblID := external.GetTableByName(t, writer, "test", "shared_read").Meta().ID
		st := store.(interface {
			GetTiKVClient() tikv.Client
			SetTiKVClient(tikv.Client)
		})
		for _, tc := range []struct {
			name   string
			lostID int64
		}{{"primary", 1}, {"secondary", 2}} {
			t.Run(tc.name, func(t *testing.T) {
				t1, verify := newTK(), newTK()
				t1.MustExec("begin pessimistic")
				txn, err := t1.Session().Txn(true)
				require.NoError(t, err)
				orig := st.GetTiKVClient()
				capClient := &captureSharedLockClient{
					Client: orig, targetStartTS: txn.StartTS(),
					targetKey: tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(tc.lostID)),
				}
				st.SetTiKVClient(capClient)
				t.Cleanup(func() { st.SetTiKVClient(orig) })
				t1.MustQuery("select id from shared_read where id in (1,2) for share").Sort().Check(testkit.Rows("1", "2"))
				t1.MustExec("insert into shared_read values (99,99,99)")
				require.NoError(t, capClient.rollbackCapturedSharedLock(context.Background()))
				st.SetTiKVClient(orig)
				t1.MustGetErrCode(fmt.Sprintf("update shared_read set v=999 where id=%d", tc.lostID), errno.ErrSharedLockLost)
				require.False(t, t1.Session().GetSessionVars().InTxn())
				require.Nil(t, t1.Session().TxnInfo())
				verify.MustQuery("select id from shared_read where id=99").Check(testkit.Rows())
				verify.MustQuery("select id from shared_read where id in (1,2) for update nowait").Sort().Check(testkit.Rows("1", "2"))
			})
		}
	})

	t.Run("cross-region shared lock deadlock cycles", func(t *testing.T) {
		t1, t2, verify := newTK(), newTK(), newTK()
		t1.MustExec("create table sfs_dl (id int primary key, v int)")
		t1.MustExec("insert into sfs_dl values (1,10),(100,100)")
		t1.MustQuery("split table sfs_dl by (50)").Check(testkit.Rows("1 1"))
		t1.MustExec("set innodb_lock_wait_timeout = 10")
		t2.MustExec("set innodb_lock_wait_timeout = 10")
		tblID := external.GetTableByName(t, t1, "test", "sfs_dl").Meta().ID
		key1 := tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(1))
		key100 := tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(100))
		bo, rc := tikv.NewBackoffer(context.Background(), 5000), store.(tikv.Storage).GetRegionCache()
		loc1, err := rc.LocateKey(bo, key1)
		require.NoError(t, err)
		loc100, err := rc.LocateKey(bo, key100)
		require.NoError(t, err)
		require.NotEqual(t, loc1.Region.GetID(), loc100.Region.GetID())

		runCycle := func(waitKey []byte, sql1, sql2 string) bool {
			txn1, err := t1.Session().Txn(false)
			require.NoError(t, err)
			err1Ch := make(chan error, 1)
			go func() { err1Ch <- t1.ExecToErr(sql1) }()
			requireStorageLockWait(t, store, txn1.StartTS(), waitKey)
			err2 := t2.ExecToErr(sql2)
			err1 := <-err1Ch
			require.True(t, (err1 == nil) != (err2 == nil), "expected one deadlock victim, err1=%v err2=%v", err1, err2)
			victim, winner, vErr := t2, t1, err2
			if err1 != nil {
				victim, winner, vErr = t1, t2, err1
			}
			requireErrCode(t, vErr, errno.ErrLockDeadlock)
			require.False(t, victim.Session().GetSessionVars().InTxn())
			winner.MustExec("commit")
			return err2 != nil
		}

		// Cross-region S->X dual upgrade cycle.
		t1.MustExec("begin pessimistic")
		t2.MustExec("begin pessimistic")
		t1.MustQuery("select id from sfs_dl where id in (1,100) for share").Sort().Check(testkit.Rows("1", "100"))
		t2.MustQuery("select id from sfs_dl where id in (1,100) for share").Sort().Check(testkit.Rows("1", "100"))
		t1.MustExec("insert into sfs_dl values (1001,1)")
		t2.MustExec("insert into sfs_dl values (1002,2)")
		if runCycle(key1, "update sfs_dl set v=11 where id=1", "update sfs_dl set v=102 where id=100") {
			verify.MustQuery("select id, v from sfs_dl order by id").Check(testkit.Rows("1 11", "100 100", "1001 1"))
		} else {
			verify.MustQuery("select id, v from sfs_dl order by id").Check(testkit.Rows("1 10", "100 102", "1002 2"))
		}

		// Cross-region S/X mixed cycle.
		t1.MustExec("begin pessimistic")
		t2.MustExec("begin pessimistic")
		t1.MustQuery("select id from sfs_dl where id=1 for share").Check(testkit.Rows("1"))
		t2.MustQuery("select id from sfs_dl where id=100 for update").Check(testkit.Rows("100"))
		runCycle(key100, "select id from sfs_dl where id=100 for update", "select id from sfs_dl where id=1 for update")
		verify.MustQuery("select id from sfs_dl where id in (1,100) for update nowait").Sort().Check(testkit.Rows("1", "100"))
	})

	t.Run("shared primary auto heartbeat keeps holder alive", func(t *testing.T) {
		origTTL := atomic.SwapUint64(&transaction.ManagedLockTTL, 600)
		t.Cleanup(func() { atomic.StoreUint64(&transaction.ManagedLockTTL, origTTL) })
		t1, t2, t3 := newTK(), newTK(), newTK()
		t3.MustExec("set innodb_lock_wait_timeout = 1")
		t1.MustExec("begin pessimistic")
		t1.MustQuery("select id from shared_read where id=1 for share").Check(testkit.Rows("1"))
		testfailpoint.Enable(t, "tikvclient/doNotKeepAlive", "return")
		t2.MustExec("begin pessimistic")
		t2.MustQuery("select id from shared_read where id=1 for share").Check(testkit.Rows("1"))
		testfailpoint.Disable(t, "tikvclient/doNotKeepAlive")

		time.Sleep(1500 * time.Millisecond)
		t3.MustExec("begin pessimistic")
		t3.MustGetErrCode("update shared_read set v=333 where id=1", errno.ErrLockWaitTimeout)
		t3.MustExec("rollback")

		// T2's expired member was cleared while T1's heartbeat kept its shared primary alive.
		t1.MustQuery("select id from shared_read where id=1 for update nowait").Check(testkit.Rows("1"))
		t1.MustExec("update shared_read set v=111 where id=1")
		t1.MustExec("commit")
		t3.MustQuery("select v from shared_read where id=1").Check(testkit.Rows("111"))
		t2.MustGetErrCode("update shared_read set v=222 where id=1", errno.ErrSharedLockLost)
		require.False(t, t2.Session().GetSessionVars().InTxn())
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
		tk.MustExec("set @@foreign_key_checks = 1")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = on")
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
		t1.MustExec("set tidb_enable_async_commit = off")
		t1.MustExec("set tidb_enable_1pc = off")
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
