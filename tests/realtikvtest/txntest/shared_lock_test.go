// Copyright 2025 PingCAP, Inc.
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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessiontxn"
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

type dropSuccessfulPessimisticLockResponseClient struct {
	tikv.Client
	startTS uint64
	key     []byte
	dropped atomic.Bool
}

type capturedSharedLockRequest struct {
	addr        string
	requestCtx  kvrpcpb.Context
	startTS     uint64
	forUpdateTS uint64
	key         []byte
}

type captureSharedLockClient struct {
	tikv.Client
	targetStartTS uint64
	targetKey     []byte
	mu            sync.Mutex
	captured      *capturedSharedLockRequest
}

func (c *captureSharedLockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdPessimisticLock {
		lockReq := req.PessimisticLock()
		if lockReq.GetStartVersion() == c.targetStartTS {
			for _, mutation := range lockReq.GetMutations() {
				if mutation.GetOp() == kvrpcpb.Op_SharedPessimisticLock && bytes.Equal(mutation.GetKey(), c.targetKey) {
					c.mu.Lock()
					if c.captured == nil {
						c.captured = &capturedSharedLockRequest{
							addr: addr, requestCtx: req.Context,
							startTS: lockReq.GetStartVersion(), forUpdateTS: lockReq.GetForUpdateTs(),
							key: bytes.Clone(mutation.GetKey()),
						}
					}
					c.mu.Unlock()
				}
			}
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func (c *captureSharedLockClient) rollbackCapturedSharedLock(ctx context.Context) error {
	c.mu.Lock()
	if c.captured == nil {
		c.mu.Unlock()
		return errors.New("shared lock request was not captured")
	}
	captured := *c.captured
	captured.key = bytes.Clone(c.captured.key)
	c.mu.Unlock()

	req := tikvrpc.NewRequest(tikvrpc.CmdPessimisticRollback, &kvrpcpb.PessimisticRollbackRequest{
		StartVersion: captured.startTS,
		ForUpdateTs:  captured.forUpdateTS,
		Keys:         [][]byte{captured.key},
	}, captured.requestCtx)
	resp, err := c.Client.SendRequest(ctx, captured.addr, req, 10*time.Second)
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("pessimistic rollback returned a nil response")
	}
	regionErr, err := resp.GetRegionError()
	if err != nil {
		return err
	}
	if regionErr != nil {
		return errors.Errorf("pessimistic rollback region error: %s", regionErr)
	}
	rollbackResp, ok := resp.Resp.(*kvrpcpb.PessimisticRollbackResponse)
	if !ok {
		return errors.Errorf("unexpected pessimistic rollback response %T", resp.Resp)
	}
	if len(rollbackResp.Errors) != 0 {
		return errors.Errorf("pessimistic rollback key errors: %v", rollbackResp.Errors)
	}
	return nil
}

func (c *dropSuccessfulPessimisticLockResponseClient) SendRequest(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err != nil || resp == nil || req.Type != tikvrpc.CmdPessimisticLock {
		return resp, err
	}
	lockReq := req.PessimisticLock()
	if lockReq.GetStartVersion() != c.startTS || len(lockReq.Mutations) != 1 {
		return resp, nil
	}
	mutation := lockReq.Mutations[0]
	if mutation.Op != kvrpcpb.Op_PessimisticLock || !bytes.Equal(mutation.Key, c.key) {
		return resp, nil
	}
	lockResp, ok := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
	if !ok || lockResp.GetRegionError() != nil || len(lockResp.Errors) > 0 || !c.dropped.CompareAndSwap(false, true) {
		return resp, nil
	}
	return &tikvrpc.Response{}, nil
}

func prepareForeignKeyTables(tk *testkit.TestKit) {
	tk.MustExec("drop table if exists child, parent")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int primary key, pid int, foreign key (pid) references parent(id))")
	tk.MustExec("insert into parent values (1), (2)")
}

func allowForeignKeyCheckInSharedLockForTest(t *testing.T) {
	t.Helper()
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Experimental.AllowEnableForeignKeyCheckInSharedLock = true
	})
}

func prepareSharedLockUpgradeTables(tk *testkit.TestKit, fkOptions string) {
	tk.MustExec("drop table if exists child, parent")
	tk.MustExec("create table parent (id int primary key, v int)")
	childTableSQL := "create table child (id int primary key, pid int, foreign key (pid) references parent(id)"
	if fkOptions != "" {
		childTableSQL += " " + fkOptions
	}
	childTableSQL += ")"
	tk.MustExec(childTableSQL)
	tk.MustExec("insert into parent values (1, 0), (2, 0)")
}

func enableSharedLockUpgrade(tks ...*testkit.TestKit) {
	for _, tk := range tks {
		tk.MustExec("set @@tidb_enable_shared_lock_upgrade = ON")
	}
}

func requireTxnLockAcquiring(t *testing.T, waitingTk *testkit.TestKit) {
	require.Eventuallyf(t, func() bool {
		info := waitingTk.Session().TxnInfo()
		return info != nil && info.State == txninfo.TxnLockAcquiring && info.BlockStartTime.Valid
	}, 10*time.Second, 100*time.Millisecond, "expected session %d to be waiting on lock acquisition", waitingTk.Session().GetSessionVars().ConnectionID)
}

func requireStorageLockWait(t *testing.T, store kv.Storage, startTS uint64, key []byte) {
	t.Helper()
	require.Eventually(t, func() bool {
		entries, err := store.GetLockWaits()
		if err != nil {
			return false
		}
		for _, entry := range entries {
			if entry.GetTxn() == startTS && bytes.Equal(entry.GetKey(), key) {
				return true
			}
		}
		return false
	}, 10*time.Second, 100*time.Millisecond)
}

func TestForeignKeySharedLockOptimisticReverseReferenceOrder(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")

	prepareForeignKeyTables(tk1)

	// Foreign-key shared locks do not support optimistic transactions. The checks below reference
	// parent rows in reverse orders, so the second optimistic transaction should fail at commit
	// time with a write conflict.
	tk1.MustExec("begin optimistic")
	tk2.MustExec("begin optimistic")

	tk1.MustExec("insert into child values (1, 1)")
	tk2.MustExec("insert into child values (3, 2)")

	tk1.MustExec("insert into child values (2, 2)")
	tk2.MustExec("insert into child values (4, 1)")

	tk1.MustExec("commit")
	err := tk2.ExecToErr("commit")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Write conflict")

	tk1.MustQuery("select * from child order by id").Check(testkit.Rows("1 1", "2 2"))
}

func TestForeignKeySharedLockPessimisticReverseReferenceOrder(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	prepareForeignKeyTables(tk1)

	// Pessimistic transactions can acquire compatible foreign-key shared locks, so the same
	// reverse reference order should let both transactions commit.
	tk1.MustExec("begin pessimistic")
	tk2.MustExec("begin pessimistic")

	tk1.MustExec("insert into child values (1, 1)")
	tk2.MustExec("insert into child values (3, 2)")

	tk1.MustExec("insert into child values (2, 2)")
	tk2.MustExec("insert into child values (4, 1)")

	tk1.MustExec("commit")
	tk2.MustExec("commit")

	tk1.MustQuery("select * from child order by id").Check(testkit.Rows("1 1", "2 2", "3 2", "4 1"))
}

func TestSharedLockBlockedByExclusiveLock(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk3.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk3.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk3.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	prepareForeignKeyTables(tk1)

	tk1.MustExec("begin pessimistic")
	tk2.MustExec("begin pessimistic")
	tk3.MustExec("begin pessimistic")

	tk1.MustExec("select * from parent where id=1 for update")
	tk2Done := make(chan struct{})
	go func() {
		tk2.MustExec("insert into child values(1, 1)")
		close(tk2Done)
	}()
	tk3Done := make(chan struct{})
	go func() {
		tk3.MustExec("insert into child values(2, 1)")
		close(tk3Done)
	}()

	select {
	case <-time.After(500 * time.Millisecond):
	case <-tk2Done:
		require.FailNow(t, "tk2 should be blocked")
	case <-tk3Done:
		require.FailNow(t, "tk3 should be blocked")
	}
	tk1.MustExec("commit")
	<-tk2Done
	<-tk3Done

	tk1.MustQuery("select * from child").Check(testkit.Rows())
	tk2.MustExec("commit")
	tk1.MustQuery("select * from child").Check(testkit.Rows("1 1"))
	tk3.MustExec("commit")
	tk1.MustQuery("select * from child").Check(testkit.Rows("1 1", "2 1"))
	tk1.MustExec("admin check table parent")
	tk1.MustExec("admin check table child")
}

func TestSharedLockBlockExclusiveLock(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk3.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk3.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk3.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	prepareForeignKeyTables(tk1)

	tk1.MustExec("begin pessimistic")
	tk2.MustExec("begin pessimistic")
	tk3.MustExec("begin pessimistic")

	tk2.MustExec("insert into child values(1, 1)")
	tk3.MustExec("insert into child values(2, 1)")
	tk1Done := make(chan struct{})
	go func() {
		tk1.MustExec("select * from parent where id=1 for update")
		close(tk1Done)
	}()

	select {
	case <-time.After(500 * time.Millisecond):
	case <-tk1Done:
		require.FailNow(t, "tk1 should be blocked")
	}
	tk2.MustExec("commit")
	tk2.MustQuery("select * from child").Check(testkit.Rows("1 1"))
	select {
	case <-time.After(500 * time.Millisecond):
	case <-tk1Done:
		require.FailNow(t, "tk1 should be blocked")
	}
	tk3.MustExec("commit")
	tk3.MustQuery("select * from child").Check(testkit.Rows("1 1", "2 1"))

	<-tk1Done

	tk1.MustExec("commit")
	tk1.MustExec("admin check table parent")
	tk1.MustExec("admin check table child")
}

func TestSharedLockUpgrade(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	if !kerneltype.IsNextGen() {
		t.Skip("shared lock upgrade rollout acceptance is only required on next-gen")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	t.Run("upgrade_multiple_shared_locks_in_one_statement", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")
		tk.MustExec("insert into parent values (3, 0), (4, 0), (5, 0), (6, 0), (7, 0), (8, 0), (9, 0), (10, 0)")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)")
		tk.MustExec("update parent set v = v + 1 where id between 1 and 10")
		tk.MustExec("commit")

		tk.MustQuery("select * from parent order by id").Check(testkit.Rows(
			"1 1", "2 1", "3 1", "4 1", "5 1", "6 1", "7 1", "8 1", "9 1", "10 1",
		))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows(
			"1 1", "2 2", "3 3", "4 4", "5 5", "6 6", "7 7", "8 8", "9 9", "10 10",
		))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("upgrade_multiple_shared_locks_in_separate_statements", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")
		tk.MustExec("insert into parent values (3, 0), (4, 0), (5, 0), (6, 0), (7, 0), (8, 0), (9, 0), (10, 0)")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)")
		for id := 1; id <= 10; id++ {
			tk.MustExec(fmt.Sprintf("update parent set v = v + 1 where id = %d", id))
		}
		tk.MustExec("commit")

		tk.MustQuery("select * from parent order by id").Check(testkit.Rows(
			"1 1", "2 1", "3 1", "4 1", "5 1", "6 1", "7 1", "8 1", "9 1", "10 1",
		))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows(
			"1 1", "2 2", "3 3", "4 4", "5 5", "6 6", "7 7", "8 8", "9 9", "10 10",
		))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("upgrade_multiple_shared_locks_waits_for_shared_holder", func(t *testing.T) {
		testCases := []struct {
			name              string
			releaseSQL        string
			expectedChildRows [][]any
		}{
			{
				name:       "holder_commits",
				releaseSQL: "commit",
				expectedChildRows: testkit.Rows(
					"1 1", "2 2", "3 3", "4 4", "5 5", "6 6", "7 7", "8 8", "9 9", "10 10", "11 5",
				),
			},
			{
				name:       "holder_rolls_back",
				releaseSQL: "rollback",
				expectedChildRows: testkit.Rows(
					"1 1", "2 2", "3 3", "4 4", "5 5", "6 6", "7 7", "8 8", "9 9", "10 10",
				),
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				upgrader := testkit.NewTestKit(t, store)
				holder := testkit.NewTestKit(t, store)
				for _, tk := range []*testkit.TestKit{upgrader, holder} {
					tk.MustExec("use test")
					tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
				}
				enableSharedLockUpgrade(upgrader, holder)
				prepareSharedLockUpgradeTables(upgrader, "")
				upgrader.MustExec("insert into parent values (3, 0), (4, 0), (5, 0), (6, 0), (7, 0), (8, 0), (9, 0), (10, 0)")
				parentTableID := external.GetTableByName(t, upgrader, "test", "parent").Meta().ID
				blockedKey := tablecodec.EncodeRowKeyWithHandle(parentTableID, kv.IntHandle(5))

				holder.MustExec("begin pessimistic")
				holder.MustExec("insert into child values (11, 5)")

				upgrader.MustExec("begin pessimistic")
				upgraderTxn, err := upgrader.Session().Txn(false)
				require.NoError(t, err)
				upgrader.MustExec("insert into child values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)")

				upgradeDone := make(chan error, 1)
				go func() {
					upgradeDone <- upgrader.ExecToErr("update parent set v = v + 1 where id between 1 and 10")
				}()

				requireTxnLockAcquiring(t, upgrader)
				requireStorageLockWait(t, store, upgraderTxn.StartTS(), blockedKey)
				holder.MustExec(testCase.releaseSQL)
				var upgradeErr error
				select {
				case upgradeErr = <-upgradeDone:
				case <-time.After(10 * time.Second):
					require.FailNow(t, "shared lock upgrader did not resume after holder release")
				}
				require.NoError(t, upgradeErr)
				upgrader.MustExec("commit")

				upgrader.MustQuery("select * from parent order by id").Check(testkit.Rows(
					"1 1", "2 1", "3 1", "4 1", "5 1", "6 1", "7 1", "8 1", "9 1", "10 1",
				))
				upgrader.MustQuery("select * from child order by id").Check(testCase.expectedChildRows)
				upgrader.MustExec("admin check table parent")
				upgrader.MustExec("admin check table child")
			})
		}
	})

	t.Run("shared_lock_upgrade_waits_for_last_holder", func(t *testing.T) {
		tk1 := testkit.NewTestKit(t, store)
		tk2 := testkit.NewTestKit(t, store)
		tk1.MustExec("use test")
		tk2.MustExec("use test")
		tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk1, tk2)
		prepareSharedLockUpgradeTables(tk1, "")

		tk1.MustExec("begin pessimistic")
		tk2.MustExec("begin pessimistic")
		tk1.MustExec("insert into child values(1, 1)")
		tk2.MustExec("insert into child values(2, 1)")

		upgraderDone := make(chan error, 1)
		go func() {
			upgraderDone <- tk1.ExecToErr("update parent set v = v + 1 where id = 1")
		}()

		requireTxnLockAcquiring(t, tk1)

		tk2.MustExec("commit")
		require.NoError(t, <-upgraderDone)
		tk1.MustExec("commit")

		tk1.MustQuery("select * from parent order by id").Check(testkit.Rows("1 1", "2 0"))
		tk1.MustQuery("select * from child order by id").Check(testkit.Rows("1 1", "2 1"))
		tk1.MustExec("admin check table parent")
		tk1.MustExec("admin check table child")
	})

	t.Run("shared_lock_lost_rolls_back_transaction", func(t *testing.T) {
		tkU := testkit.NewTestKit(t, store)
		tkH := testkit.NewTestKit(t, store)
		tkVerify := testkit.NewTestKit(t, store)
		for _, tk := range []*testkit.TestKit{tkU, tkH, tkVerify} {
			tk.MustExec("use test")
			tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		}
		enableSharedLockUpgrade(tkU, tkH, tkVerify)
		prepareSharedLockUpgradeTables(tkU, "")
		parentTableID := external.GetTableByName(t, tkU, "test", "parent").Meta().ID
		upgradeKey := tablecodec.EncodeRowKeyWithHandle(parentTableID, kv.IntHandle(1))

		tkU.MustExec("begin pessimistic")
		txnU, err := tkU.Session().Txn(false)
		require.NoError(t, err)
		tikvStore, ok := store.(interface {
			GetTiKVClient() tikv.Client
			SetTiKVClient(tikv.Client)
		})
		require.True(t, ok)
		originalClient := tikvStore.GetTiKVClient()
		capturingClient := &captureSharedLockClient{
			Client: originalClient, targetStartTS: txnU.StartTS(), targetKey: upgradeKey,
		}
		tikvStore.SetTiKVClient(capturingClient)
		t.Cleanup(func() { tikvStore.SetTiKVClient(originalClient) })

		tkU.MustExec("insert into child values(1, 1)")
		tkH.MustExec("begin pessimistic")
		tkH.MustExec("insert into child values(2, 1)")

		upgradeDone := make(chan error, 1)
		go func() {
			upgradeDone <- tkU.ExecToErr("update parent set v = v + 1 where id = 1")
		}()
		requireTxnLockAcquiring(t, tkU)
		requireStorageLockWait(t, store, txnU.StartTS(), upgradeKey)
		require.NoError(t, capturingClient.rollbackCapturedSharedLock(context.Background()))

		var upgradeErr error
		select {
		case upgradeErr = <-upgradeDone:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "shared lock upgrader did not return after holder removal")
		}
		require.Error(t, upgradeErr)
		cause, ok := errors.Cause(upgradeErr).(*errors.Error)
		require.True(t, ok)
		require.Equal(t, errno.ErrSharedLockLost, int(cause.Code()))
		require.False(t, tkU.Session().GetSessionVars().InTxn())
		require.Nil(t, tkU.Session().TxnInfo())
		require.Nil(t, sessiontxn.GetTxnManager(tkU.Session()).GetContextProvider())

		tikvStore.SetTiKVClient(originalClient)
		tkVerify.MustExec("set foreign_key_checks = OFF")
		tkVerify.MustExec("insert into child values(1, 1)")
		tkH.MustExec("rollback")
		tkVerify.MustQuery("select * from parent order by id").Check(testkit.Rows("1 0", "2 0"))
		tkVerify.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tkVerify.MustExec("admin check table parent")
		tkVerify.MustExec("admin check table child")
	})

	t.Run("upgrade_error_keeps_explicit_transaction_usable", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values(1, 1)")

		const failpointName = "tikvclient/beforePessimisticLock"
		testfailpoint.Enable(t, failpointName, `return("fail")`)
		err := tk.ExecToErr("update parent set v = v + 1 where id = 1")
		require.Error(t, err)
		require.False(t, terror.ErrResultUndetermined.Equal(err), "unexpected error: %v", err)
		require.ErrorContains(t, err, "injected failure at pessimistic lock")
		require.True(t, tk.Session().GetSessionVars().InTxn())
		require.NotNil(t, tk.Session().TxnInfo())
		testfailpoint.Disable(t, failpointName)

		tk.MustExec("update parent set v = v + 1 where id = 1")
		tk.MustExec("commit")
		tk.MustQuery("select * from parent order by id").Check(testkit.Rows("1 1", "2 0"))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("applied_upgrade_with_missing_response_keeps_explicit_transaction_usable", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values(1, 1)")
		txn, err := tk.Session().Txn(false)
		require.NoError(t, err)
		parentTableID := external.GetTableByName(t, tk, "test", "parent").Meta().ID
		upgradeKey := tablecodec.EncodeRowKeyWithHandle(parentTableID, kv.IntHandle(1))

		tikvStore, ok := store.(interface {
			GetTiKVClient() tikv.Client
			SetTiKVClient(tikv.Client)
		})
		require.True(t, ok)
		originalClient := tikvStore.GetTiKVClient()
		droppingClient := &dropSuccessfulPessimisticLockResponseClient{
			Client:  originalClient,
			startTS: txn.StartTS(),
			key:     upgradeKey,
		}
		tikvStore.SetTiKVClient(droppingClient)
		t.Cleanup(func() { tikvStore.SetTiKVClient(originalClient) })
		err = tk.ExecToErr("update parent set v = v + 1 where id = 1")
		tikvStore.SetTiKVClient(originalClient)

		require.Error(t, err)
		require.False(t, terror.ErrResultUndetermined.Equal(err), "unexpected error: %v", err)
		require.ErrorContains(t, err, "response body is missing")
		require.True(t, droppingClient.dropped.Load())
		require.True(t, tk.Session().GetSessionVars().InTxn())
		require.NotNil(t, tk.Session().TxnInfo())

		tk.MustExec("update parent set v = v + 1 where id = 1")
		tk.MustExec("commit")
		tk.MustQuery("select * from parent order by id").Check(testkit.Rows("1 1", "2 0"))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("second_upgrader_returns_deadlock", func(t *testing.T) {
		tk1 := testkit.NewTestKit(t, store)
		tk2 := testkit.NewTestKit(t, store)
		tk1.MustExec("use test")
		tk2.MustExec("use test")
		tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
		enableSharedLockUpgrade(tk1, tk2)
		prepareSharedLockUpgradeTables(tk1, "")

		tk1.MustExec("begin pessimistic")
		tk2.MustExec("begin pessimistic")
		tk1.MustExec("insert into child values(1, 1)")
		tk2.MustExec("insert into child values(2, 1)")

		upgraderDone := make(chan error, 1)
		go func() {
			upgraderDone <- tk1.ExecToErr("update parent set v = v + 1 where id = 1")
		}()

		requireTxnLockAcquiring(t, tk1)

		tk2.MustGetErrCode("update parent set v = v + 2 where id = 1", errno.ErrLockDeadlock)
		require.False(t, tk2.Session().GetSessionVars().InTxn())
		require.Nil(t, tk2.Session().TxnInfo())
		require.NoError(t, <-upgraderDone)
		tk1.MustExec("commit")

		tk1.MustQuery("select * from parent order by id").Check(testkit.Rows("1 1", "2 0"))
		tk1.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tk1.MustExec("admin check table parent")
		tk1.MustExec("admin check table child")
	})
}

func TestSharedLockChildTableConflict(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk3.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk3.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk3.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	prepareForeignKeyTables(tk1)

	tk2.MustExec("begin pessimistic")
	tk3.MustExec("begin pessimistic")

	tk2.MustExec("insert into child values(1, 1)")
	tk3Done := make(chan struct{})
	go func() {
		tk3.MustExecToErr("insert into child values(1, 2)")
		close(tk3Done)
	}()
	select {
	case <-time.After(500 * time.Millisecond):
	case <-tk3Done:
		require.FailNow(t, "tk3 should be blocked")
	}
	tk2.MustExec("commit")
	<-tk3Done
	tk3.MustExec("commit")

	tk2.MustQuery("select * from child").Check(testkit.Rows("1 1"))
	tk2.MustExec("admin check table parent")
	tk2.MustExec("admin check table child")

	tk1.MustExec("delete from child")

	tk1.MustExec("begin pessimistic")
	tk2.MustExec("begin pessimistic")
	tk3.MustExec("begin pessimistic")

	tk1.MustExec("select * from parent where id in (1, 2) for update")

	tk2ErrCh := make(chan error)
	go func() {
		_, err := tk2.Exec("insert into child values(1, 1)")
		tk2ErrCh <- err
	}()
	tk3ErrCh := make(chan error)
	go func() {
		_, err := tk3.Exec("insert into child values(1, 2)")
		tk3ErrCh <- err
	}()

	select {
	case <-time.After(500 * time.Millisecond):
	case <-tk2ErrCh:
		require.FailNow(t, "tk2 should be blocked")
	case <-tk3ErrCh:
		require.FailNow(t, "tk3 should be blocked")
	}
	tk1.MustExec("commit")

	var (
		results    [][]any
		anotherErr func() error
	)
	select {
	case err := <-tk2ErrCh:
		results = append(results, []any{"1", "1"})
		require.Nil(t, err)
		tk2.MustExec("commit")
		anotherErr = func() error {
			err := <-tk3ErrCh
			tk3.MustExec("commit")
			return err
		}
	case err := <-tk3ErrCh:
		results = append(results, []any{"1", "2"})
		require.Nil(t, err)
		tk3.MustExec("commit")
		anotherErr = func() error {
			err := <-tk2ErrCh
			tk2.MustExec("commit")
			return err
		}
	}

	require.Error(t, anotherErr())

	tk1.MustQuery("select * from child").Check(results)
	tk1.MustExec("admin check table parent")
	tk1.MustExec("admin check table child")
}

func TestSharedLockCascadeUpdateExplicitPessimisticTxn(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	for _, constraintCheckInPlace := range []string{"ON", "OFF"} {
		t.Run("constraint_check_in_place_pessimistic_"+constraintCheckInPlace, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@global.tidb_enable_foreign_key=1")
			defer tk.MustExec("set @@global.tidb_enable_foreign_key=default")
			tk.MustExec("set @@foreign_key_checks=1")
			tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock=ON")
			tk.MustExec("set @@tidb_constraint_check_in_place_pessimistic=" + constraintCheckInPlace)

			tk.MustExec("drop table if exists c, p")
			tk.MustExec("create table p(id int primary key)")
			tk.MustExec("create table c(pid int, foreign key(pid) references p(id) on delete cascade on update cascade)")
			tk.MustExec("insert into p values (1)")
			tk.MustExec("insert into c values (1)")

			tk.MustExec("begin pessimistic")
			tk.MustExec("update p set id = 2 where id = 1")
			tk.MustQuery("select pid from c").Check(testkit.Rows("2"))
			tk.MustExec("commit")

			tk.MustQuery("select pid from c").Check(testkit.Rows("2"))
			tk.MustExec("delete from p where id = 2")
			tk.MustQuery("select count(*) from c").Check(testkit.Rows("0"))
			tk.MustExec("admin check table p")
			tk.MustExec("admin check table c")
		})
	}

	t.Run("insert_child_then_update_parent", func(t *testing.T) {
		if !kerneltype.IsNextGen() {
			t.Skip("shared lock upgrade rollout acceptance is only required on next-gen")
		}

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		defer tk.MustExec("set @@global.tidb_enable_foreign_key=default")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock=ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values (1, 1)")
		tk.MustExec("update parent set v = v + 1 where id = 1")
		tk.MustExec("commit")

		tk.MustQuery("select * from parent order by id").Check(testkit.Rows("1 1", "2 0"))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("insert_child_then_delete_parent_restrict", func(t *testing.T) {
		if !kerneltype.IsNextGen() {
			t.Skip("shared lock upgrade rollout acceptance is only required on next-gen")
		}

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		defer tk.MustExec("set @@global.tidb_enable_foreign_key=default")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock=ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values (1, 1)")
		tk.MustGetErrCode("delete from parent where id = 1", errno.ErrRowIsReferenced2)
		tk.MustExec("commit")

		tk.MustQuery("select * from parent order by id").Check(testkit.Rows("1 0", "2 0"))
		tk.MustQuery("select * from child order by id").Check(testkit.Rows("1 1"))
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})

	t.Run("insert_child_then_delete_parent_cascade", func(t *testing.T) {
		if !kerneltype.IsNextGen() {
			t.Skip("shared lock upgrade rollout acceptance is only required on next-gen")
		}

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		defer tk.MustExec("set @@global.tidb_enable_foreign_key=default")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("set @@tidb_foreign_key_check_in_shared_lock=ON")
		enableSharedLockUpgrade(tk)
		prepareSharedLockUpgradeTables(tk, "on delete cascade")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into child values (1, 1)")
		tk.MustExec("delete from parent where id = 1")
		tk.MustExec("commit")

		tk.MustQuery("select * from parent order by id").Check(testkit.Rows("2 0"))
		tk.MustQuery("select * from child").Check(testkit.Rows())
		tk.MustExec("admin check table parent")
		tk.MustExec("admin check table child")
	})
}

func TestSharedLockLockView(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	testTk := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	testTk.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	prepareForeignKeyTables(tk1)

	conn2 := tk2.MustQuery("select connection_id()").Rows()[0][0].(string)
	parentTableID := external.GetTableByName(t, tk1, "test", "parent").Meta().ID
	parentKey := fmt.Sprintf("%X", []byte(tablecodec.EncodeRowKeyWithHandle(parentTableID, kv.IntHandle(1))))
	// DATA_LOCK_WAITS also contains waiters belonging to background transactions.
	lockWaitsSource := func(txnID uint64) string {
		return fmt.Sprintf(
			"from INFORMATION_SCHEMA.DATA_LOCK_WAITS as l left join INFORMATION_SCHEMA.TIDB_TRX as trx on l.trx_id = trx.id where l.key = '%s' and l.trx_id = %d and trx.session_id = %s",
			parentKey, txnID, conn2,
		)
	}

	// Two unrelated waiters also make the old count-ordered query select their key first.
	noiseBlocker := testkit.NewTestKit(t, store)
	noiseBlocker.MustExec("begin pessimistic")
	noiseBlocker.MustExec("select * from test.parent where id=2 for update")
	noiseDoneCh := make(chan error, 2)
	noiseWaiters := 0
	t.Cleanup(func() {
		noiseBlocker.MustExec("rollback")
		for range noiseWaiters {
			select {
			case err := <-noiseDoneCh:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Error("unrelated waiter did not finish after rolling back its blocker")
			}
		}
	})
	for range 2 {
		noiseWaiter := testkit.NewTestKit(t, store)
		noiseWaiter.MustExec("begin pessimistic")
		noiseTxnID := noiseWaiter.Session().TxnInfo().StartTS
		noiseWaiters++
		go func() {
			_, err := noiseWaiter.Exec("select * from test.parent where id=2 for update")
			if err == nil {
				_, err = noiseWaiter.Exec("rollback")
			}
			noiseDoneCh <- err
		}()
		require.Eventually(t, func() bool {
			return len(testTk.MustQuery(fmt.Sprintf(
				"select TRX_ID from INFORMATION_SCHEMA.DATA_LOCK_WAITS where TRX_ID = %d", noiseTxnID,
			)).Rows()) > 0
		}, 10*time.Second, 100*time.Millisecond)
	}

	// Case1: shared lock waits for exclusive lock on parent row
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from parent where id=1 for update") // lock parent row(exclusive)

	insertDoneCh := make(chan error, 1)
	insertDone := false
	var exclusiveLockDoneCh chan error
	exclusiveLockDone := false
	t.Cleanup(func() {
		_, _ = tk1.Exec("rollback")
		if !insertDone {
			select {
			case <-insertDoneCh:
			case <-time.After(time.Second):
			}
		}
		if exclusiveLockDoneCh != nil && !exclusiveLockDone {
			select {
			case <-exclusiveLockDoneCh:
			case <-time.After(time.Second):
			}
		}
	})
	tk2.MustExec("begin pessimistic")
	conn2TxnID := tk2.Session().TxnInfo().StartTS
	go func() {
		_, err := tk2.Exec("insert into child values (1, 1)")
		if err == nil {
			_, err = tk2.Exec("commit")
		}
		insertDoneCh <- err
	}()

	var (
		insertErr           error
		insertFinishedEarly bool
		txnWaits            [][]any
	)
	require.Eventually(t, func() bool {
		select {
		case insertErr = <-insertDoneCh:
			insertDone = true
			insertFinishedEarly = true
			return true
		default:
		}

		txnWaits = testTk.MustQuery("select TRX_ID, SESSION_ID " + lockWaitsSource(conn2TxnID)).Rows()
		return len(txnWaits) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.Falsef(t, insertFinishedEarly, "insert should be blocked before DATA_LOCK_WAITS row is observed, err: %v", insertErr)
	lockWaits := testTk.MustQuery("select l.key, count(*) as `count` " + lockWaitsSource(conn2TxnID) + " group by l.key").Rows()
	require.Len(t, lockWaits, 1)
	key := lockWaits[0][0].(string)
	require.Equal(t, parentKey, key)
	count := lockWaits[0][1].(string)
	require.Equal(t, "1", count)

	txnWaits = testTk.MustQuery("select TRX_ID, SESSION_ID " + lockWaitsSource(conn2TxnID)).Rows()
	require.Len(t, txnWaits, 1)
	waitingTxnID := txnWaits[0][0].(string)
	sessionID := txnWaits[0][1].(string)
	require.Equal(t, waitingTxnID, fmt.Sprintf("%d", conn2TxnID))
	require.Equal(t, sessionID, conn2)

	tk1.MustExec("commit")
	insertErr = <-insertDoneCh
	insertDone = true
	require.NoError(t, insertErr)
	tk1.MustQuery("select * from child").Check(testkit.Rows("1 1"))

	// Case2: exclusive lock waits for shared lock on parent row
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("insert into child values (2, 1)") // lock parent row (shared)

	exclusiveLockDoneCh = make(chan error, 1)
	tk2.MustExec("begin pessimistic")
	conn2TxnID = tk2.Session().TxnInfo().StartTS
	go func() {
		_, err := tk2.Exec("select * from parent where id=1 for update")
		if err == nil {
			_, err = tk2.Exec("commit")
		}
		exclusiveLockDoneCh <- err
	}()

	var (
		exclusiveLockErr           error
		exclusiveLockFinishedEarly bool
	)
	require.Eventually(t, func() bool {
		select {
		case exclusiveLockErr = <-exclusiveLockDoneCh:
			exclusiveLockDone = true
			exclusiveLockFinishedEarly = true
			return true
		default:
		}

		txnWaits = testTk.MustQuery("select TRX_ID, SESSION_ID " + lockWaitsSource(conn2TxnID)).Rows()
		return len(txnWaits) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.Falsef(t, exclusiveLockFinishedEarly, "exclusive lock should be blocked before DATA_LOCK_WAITS row is observed, err: %v", exclusiveLockErr)

	lockWaits = testTk.MustQuery("select l.key, count(*) as `count` " + lockWaitsSource(conn2TxnID) + " group by l.key").Rows()
	require.GreaterOrEqual(t, len(lockWaits), 1)
	key = lockWaits[0][0].(string)
	require.Equal(t, parentKey, key)

	txnWaits = testTk.MustQuery("select TRX_ID, SESSION_ID " + lockWaitsSource(conn2TxnID)).Rows()
	require.GreaterOrEqual(t, len(txnWaits), 1)
	waitingTxnID = txnWaits[0][0].(string)
	sessionID = txnWaits[0][1].(string)
	require.Equal(t, waitingTxnID, fmt.Sprintf("%d", conn2TxnID))
	require.Equal(t, sessionID, conn2)

	tk1.MustExec("commit")
	exclusiveLockErr = <-exclusiveLockDoneCh
	exclusiveLockDone = true
	require.NoError(t, exclusiveLockErr)
}

func TestSharedLockDataLockWaitsFromStorageWaitTable(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	allowForeignKeyCheckInSharedLockForTest(t)

	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	testTk := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	testTk.MustExec("use test")
	tk1.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk1.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	tk2.MustExec("set @@tidb_foreign_key_check_in_shared_lock = ON")
	tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/dataLockWaitsSkipResolvingLocks", "return(true)")
	prepareForeignKeyTables(tk1)

	conn2 := tk2.MustQuery("select connection_id()").Rows()[0][0].(string)

	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from parent where id=1 for update")
	insertDoneCh := make(chan error, 1)
	insertDone := false
	t.Cleanup(func() {
		if _, err := tk1.Exec("rollback"); err != nil {
			t.Errorf("rollback blocker transaction: %v", err)
		}
		if !insertDone {
			select {
			case err := <-insertDoneCh:
				if err != nil {
					t.Errorf("insert goroutine failed after rolling back blocker transaction: %v", err)
				}
			case <-time.After(time.Second):
				t.Errorf("insert goroutine did not finish after rolling back blocker transaction")
			}
		}
	})

	tk2.MustExec("begin pessimistic")
	conn2TxnID := tk2.Session().TxnInfo().StartTS
	go func() {
		_, err := tk2.Exec("insert into child values (1, 1)")
		if err == nil {
			_, err = tk2.Exec("commit")
		}
		insertDoneCh <- err
	}()

	var (
		insertErr            error
		insertFinishedEarly  bool
		waitingTxnAndSession [][]any
	)
	require.Eventually(t, func() bool {
		select {
		case insertErr = <-insertDoneCh:
			insertDone = true
			insertFinishedEarly = true
			return true
		default:
		}

		waitingTxnAndSession = testTk.MustQuery(fmt.Sprintf(
			"select TRX_ID, SESSION_ID from INFORMATION_SCHEMA.DATA_LOCK_WAITS as l left join INFORMATION_SCHEMA.TIDB_TRX as trx on l.trx_id = trx.id where l.trx_id = %d and trx.session_id = %s",
			conn2TxnID, conn2,
		)).Rows()
		return len(waitingTxnAndSession) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.Falsef(t, insertFinishedEarly, "insert should be blocked before DATA_LOCK_WAITS row is observed, err: %v", insertErr)
	require.Len(t, waitingTxnAndSession, 1)
	waitingTxnID := waitingTxnAndSession[0][0].(string)
	sessionID := waitingTxnAndSession[0][1].(string)
	require.Equal(t, waitingTxnID, fmt.Sprintf("%d", conn2TxnID))
	require.Equal(t, sessionID, conn2)

	tk1.MustExec("commit")
	insertErr = <-insertDoneCh
	insertDone = true
	require.NoError(t, insertErr)
	tk1.MustQuery("select * from child").Check(testkit.Rows("1 1"))
}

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
