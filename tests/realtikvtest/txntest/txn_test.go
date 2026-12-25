// Copyright 2019 PingCAP, Inc.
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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	rmclient "github.com/tikv/pd/client/resource_group/controller"
)

func TestInTxnPSProtoPointGet(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1(c1 int primary key, c2 int, c3 int)")
	tk.MustExec("insert into t1 values(1, 10, 100)")

	ctx := context.Background()

	// Generate the ps statement and make the prepared plan cached for point get.
	id, _, _, err := tk.Session().PrepareStmt("select c1, c2 from t1 where c1 = ?")
	require.NoError(t, err)
	idForUpdate, _, _, err := tk.Session().PrepareStmt("select c1, c2 from t1 where c1 = ? for update")
	require.NoError(t, err)
	params := expression.Args2Expressions4Test(1)
	rs, err := tk.Session().ExecutePreparedStmt(ctx, id, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))
	rs, err = tk.Session().ExecutePreparedStmt(ctx, idForUpdate, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))

	// Query again the cached plan will be used.
	rs, err = tk.Session().ExecutePreparedStmt(ctx, id, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))
	rs, err = tk.Session().ExecutePreparedStmt(ctx, idForUpdate, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))

	// Start a transaction, now the in txn flag will be added to the session vars.
	_, err = tk.Session().Execute(ctx, "start transaction")
	require.NoError(t, err)
	rs, err = tk.Session().ExecutePreparedStmt(ctx, id, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	rs, err = tk.Session().ExecutePreparedStmt(ctx, idForUpdate, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 10"))
	txn, err = tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	_, err = tk.Session().Execute(ctx, "update t1 set c2 = c2 + 1")
	require.NoError(t, err)
	// Check the read result after in-transaction update.
	rs, err = tk.Session().ExecutePreparedStmt(ctx, id, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 11"))
	rs, err = tk.Session().ExecutePreparedStmt(ctx, idForUpdate, params)
	require.NoError(t, err)
	tk.ResultSetToResult(rs, fmt.Sprintf("%v", rs)).Check(testkit.Rows("1 11"))
	txn, err = tk.Session().Txn(false)
	require.NoError(t, err)
	require.True(t, txn.Valid())
	tk.MustExec("commit")
}

func TestTxnGoString(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists gostr;")
	tk.MustExec("create table gostr (id int);")

	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	require.Equal(t, "Txn{state=invalid}", fmt.Sprintf("%#v", txn))

	tk.MustExec("begin")
	txn, err = tk.Session().Txn(false)
	require.NoError(t, err)

	require.Equal(t, fmt.Sprintf("Txn{state=valid, txnStartTS=%d}", txn.StartTS()), fmt.Sprintf("%#v", txn))

	tk.MustExec("insert into gostr values (1)")
	require.Equal(t, fmt.Sprintf("Txn{state=valid, txnStartTS=%d}", txn.StartTS()), fmt.Sprintf("%#v", txn))

	tk.MustExec("rollback")
	require.Equal(t, "Txn{state=invalid}", fmt.Sprintf("%#v", txn))
}

func TestSetTransactionIsolationOneSho(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (k int, v int)")
	tk.MustExec("insert t values (1, 42)")
	tk.MustExec("set tx_isolation = 'read-committed'")
	tk.MustQuery("select @@tx_isolation").Check(testkit.Rows("READ-COMMITTED"))
	tk.MustExec("set tx_isolation = 'repeatable-read'")
	tk.MustExec("set transaction isolation level read committed")
	tk.MustQuery("select @@tx_isolation_one_shot").Check(testkit.Rows("READ-COMMITTED"))
	tk.MustQuery("select @@tx_isolation").Check(testkit.Rows("REPEATABLE-READ"))

	// Check isolation level is set to read committed.
	ctx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		require.Equal(t, kv.SI, req.IsolationLevel)
	})
	rs, err := tk.Session().Execute(ctx, "select * from t where k = 1")
	require.NoError(t, err)
	rs[0].Close()

	// Check it just take effect for one time.
	ctx = context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		require.Equal(t, kv.SI, req.IsolationLevel)
	})
	rs, err = tk.Session().Execute(ctx, "select * from t where k = 1")
	require.NoError(t, err)
	rs[0].Close()

	// Can't change isolation level when it's inside a transaction.
	tk.MustExec("begin")
	_, err = tk.Session().Execute(ctx, "set transaction isolation level read committed")
	require.Error(t, err)
}

func TestStatementErrorInTransaction(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table statement_side_effect (c int primary key)")
	tk.MustExec("begin")
	tk.MustExec("insert into statement_side_effect values (1)")
	require.Error(t, tk.ExecToErr("insert into statement_side_effect value (2),(3),(4),(1)"))
	tk.MustQuery(`select * from statement_side_effect`).Check(testkit.Rows("1"))
	tk.MustExec("commit")
	tk.MustQuery(`select * from statement_side_effect`).Check(testkit.Rows("1"))

	tk.MustExec("drop table if exists test;")
	tk.MustExec(`create table test (
 		  a int(11) DEFAULT NULL,
 		  b int(11) DEFAULT NULL
 	) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin;`)
	tk.MustExec("insert into test values (1, 2), (1, 2), (1, 1), (1, 1);")

	tk.MustExec("start transaction;")
	// In the transaction, statement error should not rollback the transaction.
	require.Error(t, tk.ExecToErr("update tset set b=11 where a=1 and b=2;"))
	// Test for a bug that last line rollback and exit transaction, this line autocommit.
	tk.MustExec("update test set b = 11 where a = 1 and b = 2;")
	tk.MustExec("rollback")
	tk.MustQuery("select * from test where a = 1 and b = 11").Check(testkit.Rows())
}

func TestWriteConflictMessage(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c int primary key)")
	tk.MustExec("begin optimistic")
	tk2.MustExec("insert into t values (1)")
	tk.MustExec("insert into t values (1)")
	err := tk.ExecToErr("commit")
	require.Contains(t, err.Error(), "Write conflict")
	require.Contains(t, err.Error(), "tableName=test.t, handle=1}")
	require.Contains(t, err.Error(), "reason=Optimistic")

	tk.MustExec("create table t2 (id varchar(30) primary key clustered)")
	tk.MustExec("begin optimistic")
	tk2.MustExec("insert into t2 values ('hello')")
	tk.MustExec("insert into t2 values ('hello')")
	err = tk.ExecToErr("commit")
	require.Contains(t, err.Error(), "Write conflict")
	require.Contains(t, err.Error(), "tableName=test.t2, handle={hello}")
	require.Contains(t, err.Error(), "reason=Optimistic")
}

func TestDuplicateErrorMessage(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tx_isolation='read-committed'")
	tk2.MustExec("use test")
	tk.MustExec("set @@tidb_constraint_check_in_place_pessimistic=off")
	tk.MustExec("create table t (c int primary key, v int)")
	tk.MustExec("create table t2 (c int primary key, v int)")
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into t values (1, 1)")
	tk2.MustExec("insert into t values (1, 1)")
	tk2.MustExec("insert into t2 values (1, 2)")
	tk.MustContainErrMsg("update t set v = v + 1 where c = 1", "Duplicate entry '1' for key 't.PRIMARY'")

	tk.MustExec("create table t3 (c int, v int, unique key i1(v))")
	tk.MustExec("create table t4 (c int, v int, unique key i1(v))")
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into t3 values (1, 1)")
	tk2.MustExec("insert into t3 values (1, 1)")
	tk2.MustExec("insert into t4 values (1, 2)")
	tk.MustContainErrMsg("update t3 set c = c + 1 where v = 1", "Duplicate entry '1' for key 't3.i1'")
}

type observeInsertLockClient struct {
	tikv.Client
	onResponse func(*tikvrpc.Request, *tikvrpc.Response, error) (*tikvrpc.Response, error)
}

func (c *observeInsertLockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	return c.onResponse(req, resp, err)
}

// TestInsertOnDuplicateKeyUpdateResolvesRepeatedLocks verifies that an INSERT
// encountering repeated locks from unique-index checks resolves them and preserves committed rows.
// See https://github.com/pingcap/tidb/issues/72231.
func TestInsertOnDuplicateKeyUpdateResolvesRepeatedLocks(t *testing.T) {
	testInsertOnDuplicateKeyUpdateResolvesRepeatedLocks(t, false)
}

// TestInsertOnDuplicateKeyUpdateRollsBackRepeatedLocks verifies that an INSERT
// encountering expired repeated locks rolls them back and writes the expected rows.
// See https://github.com/pingcap/tidb/issues/72231.
func TestInsertOnDuplicateKeyUpdateRollsBackRepeatedLocks(t *testing.T) {
	testInsertOnDuplicateKeyUpdateResolvesRepeatedLocks(t, true)
}

func testInsertOnDuplicateKeyUpdateResolvesRepeatedLocks(t *testing.T, rollback bool) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table insert_duplicate_locks (id int primary key, u int unique, v int)")
	tk.MustExec("set tidb_enable_async_commit = OFF")
	tk.MustExec("set tidb_enable_1pc = OFF")
	t.Log("TiDB version:", tk.MustQuery("select tidb_version()").Rows())

	// Leave prewrite locks for the next INSERT to resolve, either committed or expired.
	var startTS uint64
	func() {
		var enabledFailpoints []string
		defer func() {
			for i := len(enabledFailpoints) - 1; i >= 0; i-- {
				if err := failpoint.Disable(enabledFailpoints[i]); err != nil {
					t.Errorf("failed to disable failpoint %s: %v", enabledFailpoints[i], err)
				}
			}
		}()
		enableFailpoint := func(name, expression string) {
			require.NoError(t, failpoint.Enable(name, expression))
			enabledFailpoints = append(enabledFailpoints, name)
		}

		enableFailpoint("tikvclient/twoPCRequestBatchSizeLimit", "return")
		if rollback {
			enableFailpoint("tikvclient/beforeCommit", `return("fail")`)
			enableFailpoint("tikvclient/commitFailedSkipCleanup", "return")
			enableFailpoint("tikvclient/twoPCShortLockTTL", "return")
			enableFailpoint("tikvclient/doNotKeepAlive", "return")
		} else {
			enableFailpoint("tikvclient/beforeCommitSecondaries", `return("skip")`)
		}
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into insert_duplicate_locks values (1, 1, 10), (2, 2, 20), (3, 3, 30)")
		txn, err := tk.Session().Txn(false)
		require.NoError(t, err)
		startTS = txn.StartTS()
		if rollback {
			tk.MustContainErrMsg("commit", "injected failure before commit")
		} else {
			tk.MustExec("commit")
		}
		tk.Session().GetCommitWaitGroup().Wait()
	}()

	tikvStore := store.(tikv.Storage)
	tableID := external.GetTableByName(t, tk, "test", "insert_duplicate_locks").Meta().ID
	tableStart := tablecodec.EncodeTablePrefix(tableID)
	tableEnd := tableStart.PrefixNext()
	scanLocks := func() (int, error) {
		resolver := tikv.NewRegionLockResolver("insert-duplicate-locks", tikvStore)
		bo := tikv.NewBackoffer(context.Background(), 5000)
		count := 0
		for key := []byte(tableStart); ; {
			locks, loc, err := resolver.ScanLocksInOneRegion(bo, key, tableEnd, startTS, 16)
			if err != nil {
				return 0, err
			}
			count += len(locks)
			if len(loc.EndKey) == 0 || bytes.Compare(loc.EndKey, tableEnd) >= 0 {
				return count, nil
			}
			key = loc.EndKey
		}
	}
	lockCount, err := scanLocks()
	require.NoError(t, err)
	if rollback {
		require.Equal(t, 6, lockCount, "the primary and all five secondaries must remain prewritten")
		// The short-TTL failpoint sets TTL to 1ms. Refresh TSO instead of waiting for the periodic oracle update.
		require.Eventually(t, func() bool {
			_, err := store.CurrentVersion(kv.GlobalTxnScope)
			return err == nil && tikvStore.GetOracle().IsExpired(startTS, 1, &oracle.Option{TxnScope: oracle.GlobalTxnScope})
		}, time.Second, time.Millisecond)
	} else {
		require.Equal(t, 5, lockCount, "three row keys and three unique-index keys leave five secondary locks")
	}

	// Observe actual responses and cleanup RPCs; do not inject locks or rewrite requests.
	var mu sync.Mutex
	type lockObservations struct {
		duplicateBatchGetLocks bool
		resolveRequests        int
		rollbackRequests       int
		expiredPrimary         bool
		resolveErrors          []string
	}
	var observations lockObservations
	onRPCFinished := func(req *tikvrpc.Request, resp *tikvrpc.Response, rpcErr error) (*tikvrpc.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if req.Type == tikvrpc.CmdResolveLock && req.ResolveLock().GetStartVersion() == startTS {
			observations.resolveRequests++
			if req.ResolveLock().GetCommitVersion() == 0 {
				observations.rollbackRequests++
			}
			if rpcErr != nil {
				observations.resolveErrors = append(observations.resolveErrors, rpcErr.Error())
			} else if resp == nil {
				observations.resolveErrors = append(observations.resolveErrors, "missing ResolveLock response")
			} else if body, ok := resp.Resp.(*kvrpcpb.ResolveLockResponse); ok && body.GetError() != nil {
				observations.resolveErrors = append(observations.resolveErrors, body.GetError().String())
			}
		}
		if resp != nil {
			if body, ok := resp.Resp.(*kvrpcpb.CheckTxnStatusResponse); ok &&
				req.CheckTxnStatus().GetLockTs() == startTS && body.GetAction() == kvrpcpb.Action_TTLExpireRollback {
				observations.expiredPrimary = true
			}
			if body, ok := resp.Resp.(*kvrpcpb.BatchGetResponse); ok {
				seen := make(map[string]struct{})
				for _, pair := range body.GetPairs() {
					lock := pair.GetError().GetLocked()
					if lock == nil || lock.GetLockVersion() != startTS {
						continue
					}
					if _, ok := seen[string(lock.GetKey())]; ok {
						observations.duplicateBatchGetLocks = true
					}
					seen[string(lock.GetKey())] = struct{}{}
				}
				if observations.duplicateBatchGetLocks {
					t.Logf("BatchGet returned repeated locks for transaction %d", startTS)
				}
			}
		}
		return resp, rpcErr
	}
	originalClient := tikvStore.GetTiKVClient()
	tikvStore.SetTiKVClient(&observeInsertLockClient{Client: originalClient, onResponse: onRPCFinished})
	t.Cleanup(func() { tikvStore.SetTiKVClient(originalClient) })

	// Repeated unique values make INSERT's duplicate checks read the same locked index keys twice.
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("set tidb_enable_async_commit = OFF")
	tk2.MustExec("set tidb_enable_1pc = OFF")
	resolveStarted := time.Now()
	_, insertErr := tk2.Exec(`insert into insert_duplicate_locks values
		(4, 2, 100), (5, 3, 100), (6, 2, 100), (7, 3, 100)
		on duplicate key update v = v + 1`)
	require.NoError(t, insertErr)

	// Wait for INSERT's asynchronous cleanup before reading data, since SELECT can also resolve locks.
	// Locks not touched by INSERT may still exist in the same transaction.
	lockResolver := txnlock.LockResolverProbe{LockResolver: tikvStore.GetLockResolver()}
	require.Eventually(t, func() bool {
		return lockResolver.AsyncResolveTaskCount() == 0
	}, 3*time.Second, 10*time.Millisecond)
	mu.Lock()
	// Snapshot INSERT's observations before SELECT can issue more RPCs; copy the slice so later callbacks cannot change the snapshot.
	insertObservations := observations
	insertObservations.resolveErrors = append([]string(nil), observations.resolveErrors...)
	mu.Unlock()
	require.True(t, insertObservations.duplicateBatchGetLocks, "INSERT must encounter repeated locks from BatchGet")
	require.Positive(t, insertObservations.resolveRequests, "INSERT must trigger physical lock resolution")
	require.Empty(t, insertObservations.resolveErrors, "INSERT cleanup must not return errors")
	if rollback {
		require.True(t, insertObservations.expiredPrimary, "the primary must be rolled back after its 1ms TTL expires")
		require.Equal(t, insertObservations.resolveRequests, insertObservations.rollbackRequests,
			"all cleanup requests for the expired transaction must roll back")
	}
	t.Logf("INSERT cleanup: repeated BatchGet locks=%v, ResolveLock requests=%d, rollback requests=%d, errors=%v, elapsed=%s",
		insertObservations.duplicateBatchGetLocks, insertObservations.resolveRequests,
		insertObservations.rollbackRequests, insertObservations.resolveErrors, time.Since(resolveStarted))

	// Verify the SQL result after the INSERT's cleanup assertions are captured.
	if rollback {
		tk2.MustQuery("select * from insert_duplicate_locks order by id").Check(testkit.Rows("4 2 101", "5 3 101"))
	} else {
		tk2.MustQuery("select * from insert_duplicate_locks order by id").Check(testkit.Rows("1 1 10", "2 2 22", "3 3 32"))
	}
	tk2.MustExec("admin check table insert_duplicate_locks")
}

func TestAssertionWhenPessimisticLockLost(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("set @@tidb_constraint_check_in_place_pessimistic=0")
	tk1.MustExec("set @@tidb_txn_assertion_level=strict")
	tk2.MustExec("set @@tidb_constraint_check_in_place_pessimistic=0")
	tk2.MustExec("set @@tidb_txn_assertion_level=strict")
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk1.MustExec("create table t (id int primary key, val text)")
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from t where id = 1 for update")
	tk2.MustExec("begin pessimistic")
	tk2.MustExec("insert into t values (1, 'b')")
	tk2.MustExec("insert into t values (2, 'b')")
	tk2.MustExec("commit")
	tk1.MustExec("select * from t where id = 2 for update")
	tk1.MustExec("insert into t values (1, 'a') on duplicate key update val = concat(val, 'a')")
	err := tk1.ExecToErr("commit")
	require.NotContains(t, err.Error(), "assertion")
}

func TestPessimisticLockLockView(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	testTk := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	testTk.MustExec("use test")
	tk1.MustExec("create table ordinary_lock_view (id int primary key, v int)")
	tk1.MustExec("insert into ordinary_lock_view values (1, 10)")

	conn2 := tk2.MustQuery("select connection_id()").Rows()[0][0].(string)

	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from ordinary_lock_view where id=1 for update")

	selectDoneCh := make(chan error, 1)
	selectDone := false
	t.Cleanup(func() {
		_, _ = tk1.Exec("rollback")
		if !selectDone {
			select {
			case <-selectDoneCh:
			case <-time.After(time.Second):
			}
		}
	})

	tk2.MustExec("begin pessimistic")
	conn2TxnID := tk2.Session().TxnInfo().StartTS
	go func() {
		_, err := tk2.Exec("select * from ordinary_lock_view where id=1 for update")
		if err == nil {
			_, err = tk2.Exec("commit")
		}
		selectDoneCh <- err
	}()

	var (
		selectErr            error
		selectFinishedEarly  bool
		waitingTxnAndSession [][]any
	)
	require.Eventually(t, func() bool {
		select {
		case selectErr = <-selectDoneCh:
			selectDone = true
			selectFinishedEarly = true
			return true
		default:
		}

		waitingTxnAndSession = testTk.MustQuery(fmt.Sprintf(
			"select TRX_ID, SESSION_ID from INFORMATION_SCHEMA.DATA_LOCK_WAITS as l left join INFORMATION_SCHEMA.TIDB_TRX as trx on l.trx_id = trx.id where l.trx_id = %d and trx.session_id = %s",
			conn2TxnID, conn2,
		)).Rows()
		return len(waitingTxnAndSession) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.Falsef(t, selectFinishedEarly, "select for update should be blocked before DATA_LOCK_WAITS row is observed, err: %v", selectErr)
	require.Len(t, waitingTxnAndSession, 1)
	waitingTxnID := waitingTxnAndSession[0][0].(string)
	sessionID := waitingTxnAndSession[0][1].(string)
	require.Equal(t, waitingTxnID, fmt.Sprintf("%d", conn2TxnID))
	require.Equal(t, sessionID, conn2)

	tk1.MustExec("commit")
	selectErr = <-selectDoneCh
	selectDone = true
	require.NoError(t, selectErr)
}

func TestPessimisticLockDataLockWaitsFromStorageWaitTable(t *testing.T) {
	if !*realtikvtest.WithRealTiKV {
		t.Skip("requires real TiKV")
	}
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/dataLockWaitsSkipResolvingLocks", "return(true)")

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	testTk := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	testTk.MustExec("use test")
	tk1.MustExec("create table ordinary_lock_view (id int primary key, v int)")
	tk1.MustExec("insert into ordinary_lock_view values (1, 10)")

	conn2 := tk2.MustQuery("select connection_id()").Rows()[0][0].(string)

	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from ordinary_lock_view where id=1 for update")

	selectDoneCh := make(chan error, 1)
	selectDone := false
	t.Cleanup(func() {
		_, _ = tk1.Exec("rollback")
		if !selectDone {
			select {
			case <-selectDoneCh:
			case <-time.After(time.Second):
			}
		}
	})

	tk2.MustExec("begin pessimistic")
	conn2TxnID := tk2.Session().TxnInfo().StartTS
	go func() {
		_, err := tk2.Exec("select * from ordinary_lock_view where id=1 for update")
		if err == nil {
			_, err = tk2.Exec("commit")
		}
		selectDoneCh <- err
	}()

	var (
		selectErr            error
		selectFinishedEarly  bool
		waitingTxnAndSession [][]any
	)
	require.Eventually(t, func() bool {
		select {
		case selectErr = <-selectDoneCh:
			selectDone = true
			selectFinishedEarly = true
			return true
		default:
		}

		waitingTxnAndSession = testTk.MustQuery(fmt.Sprintf(
			"select TRX_ID, SESSION_ID from INFORMATION_SCHEMA.DATA_LOCK_WAITS as l left join INFORMATION_SCHEMA.TIDB_TRX as trx on l.trx_id = trx.id where l.trx_id = %d and trx.session_id = %s",
			conn2TxnID, conn2,
		)).Rows()
		return len(waitingTxnAndSession) > 0
	}, 10*time.Second, 100*time.Millisecond)
	require.Falsef(t, selectFinishedEarly, "select for update should be blocked before DATA_LOCK_WAITS row is observed, err: %v", selectErr)
	require.Len(t, waitingTxnAndSession, 1)
	waitingTxnID := waitingTxnAndSession[0][0].(string)
	sessionID := waitingTxnAndSession[0][1].(string)
	require.Equal(t, waitingTxnID, fmt.Sprintf("%d", conn2TxnID))
	require.Equal(t, sessionID, conn2)

	tk1.MustExec("commit")
	selectErr = <-selectDoneCh
	selectDone = true
	require.NoError(t, selectErr)
}

func TestSelectLockForPartitionTable(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("use test")
	tk1.MustExec("create table t(a int, b int, c int, key idx(a, b, c)) PARTITION BY HASH (c) PARTITIONS 10")
	tk1.MustExec("insert into t values (1, 1, 1), (2, 2, 2), (3, 3, 3)")
	tk1.MustExec("analyze table t")
	tk1.MustExec("begin")
	tk1.MustExec("insert into t values (4, 4, 4)") // Exercise UnionScan over the covering index.
	tk1.MustHavePlan("select * from t use index(idx) where a = 1 and b = 1 order by a limit 1 for update", "IndexReader")
	tk1.MustExec("select * from t use index(idx) where a = 1 and b = 1 order by a limit 1 for update")
	ch := make(chan bool, 1)
	go func() {
		tk2.MustExec("use test")
		tk2.MustExec("begin")
		ch <- false
		// block here, until tk1 finish
		tk2.MustExec("select * from t use index(idx) where a = 1 and b = 1 order by a limit 1 for update")
		ch <- true
	}()

	res := <-ch
	// Sleep here to make sure SelectLock stmt is executed
	time.Sleep(10 * time.Millisecond)

	select {
	case res = <-ch:
	default:
	}
	require.False(t, res)

	tk1.MustExec("commit")
	// wait until tk2 finished
	res = <-ch
	require.True(t, res)
}

func TestTxnEntrySizeLimit(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")
	tk1.MustExec("create table t (a int, b longtext)")

	// cannot insert a large entry by default
	tk1.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")

	// increase the entry size limit allow user write large entries
	tk1.MustExec("set session tidb_txn_entry_size_limit=8388608")
	tk1.MustExec("insert into t values (1, repeat('a', 7340032))")
	tk1.MustContainErrMsg("insert into t values (1, repeat('a', 9427968))", "[kv:8025]entry too large, the max entry size is 8388608")

	// update session var does not affect other sessions
	tk2.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")
	tk3 := testkit.NewTestKit(t, store)
	tk3.MustExec("use test")
	tk3.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")

	// update session var does not affect internal session used by ddl backfilling
	tk1.MustContainErrMsg("alter table t modify column a varchar(255)", "[kv:8025]entry too large, the max entry size is 6291456")

	// update global var allows ddl backfilling write large entries
	tk1.MustExec("set global tidb_txn_entry_size_limit=8388608")
	tk1.MustExec("alter table t modify column a varchar(255)")
	tk2.MustExec("alter table t modify column a int")

	// update global var does not affect existing sessions
	tk2.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")
	tk3.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")

	// update global var affects new sessions
	tk4 := testkit.NewTestKit(t, store)
	tk4.MustExec("use test")
	tk4.MustExec("insert into t values (2, repeat('b', 7340032))")

	// reset global var to default
	tk1.MustExec("set global tidb_txn_entry_size_limit=0")
	tk1.MustContainErrMsg("alter table t modify column a varchar(255)", "[kv:8025]entry too large, the max entry size is 6291456")
	tk2.MustContainErrMsg("alter table t modify column a varchar(255)", "[kv:8025]entry too large, the max entry size is 6291456")
	tk3.MustContainErrMsg("alter table t modify column a varchar(255)", "[kv:8025]entry too large, the max entry size is 6291456")
	tk4.MustContainErrMsg("alter table t modify column a varchar(255)", "[kv:8025]entry too large, the max entry size is 6291456")

	// reset session var to default
	tk1.MustExec("insert into t values (3, repeat('c', 7340032))")
	tk1.MustExec("set session tidb_txn_entry_size_limit=0")
	tk1.MustContainErrMsg("insert into t values (1, repeat('a', 7340032))", "[kv:8025]entry too large, the max entry size is 6291456")
}

func TestCheckTxnStatusOnOptimisticTxnBreakConsistency(t *testing.T) {
	// This test case overs the issue #51666 (tikv#16620).
	if !*realtikvtest.WithRealTiKV {
		t.Skip("skip due to not supporting mock storage")
	}

	// Allow async commit
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.AsyncCommit.SafeWindow = 500 * time.Millisecond
		conf.TiKVClient.AsyncCommit.AllowedClockDrift = 0
	})

	// A helper function to determine whether a KV RPC request is handled on TiKV without RPC error or region error.
	isRequestHandled := func(resp *tikvrpc.Response, err error) bool {
		if err != nil || resp == nil {
			return false
		}

		regionErr, err := resp.GetRegionError()
		if err != nil || regionErr != nil {
			return false
		}

		return true
	}

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tkPrepare1 := testkit.NewTestKit(t, store)
	tkPrepare2 := testkit.NewTestKit(t, store)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tkPrepare1.MustExec("use test")
	tkPrepare2.MustExec("use test")
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	tk1.MustExec("create table t (id int primary key, v int)")
	tk1.MustExec("insert into t values (1, 10), (2, 20)")
	// Table t2 for revealing the possibility that the issue causing data-index inconsistency.
	tk1.MustExec("create table t2 (id int primary key, v int unique)")
	tk1.MustExec("insert into t2 values (1, 10)")

	tkPrepare1.MustExec("set @@tidb_enable_async_commit = 1")
	tk1.MustExec("set @@tidb_enable_async_commit = 0")

	// Prepare a ts collision (currentTxn.StartTS == lastTxn.CommitTS on the same key).
	// Loop until we successfully prepare one.
	var lastCommitTS uint64
	for constructionIters := 0; ; constructionIters++ {
		// Reset the value which might have been updated in the previous attempt.
		tkPrepare1.MustExec("update t set v = 10 where id = 1")

		// Update row 1 in async commit mode
		require.NoError(t, failpoint.Enable("tikvclient/beforePrewrite", "pause"))
		tkPrepapre1Ch := make(chan struct{})
		go func() {
			tkPrepare1.MustExec("update t set v = v + 1 where id = 1")
			tkPrepapre1Ch <- struct{}{}
		}()

		// tkPrepare2 Updates TiKV's max_ts by reading. Assuming tkPrepare2's reading is just before tk1's BEGIN,
		// we expect that tk1 have startTS == tkPrepare2.startTS + 1 so that the tk1.startTS == TiKV's min_commit_ts.
		tkPrepare2.MustQuery("select * from t where id = 1").Check(testkit.Rows("1 10"))
		tk1.MustExec("begin optimistic")

		require.NoError(t, failpoint.Disable("tikvclient/beforePrewrite"))
		select {
		case <-tkPrepapre1Ch:
		case <-time.After(time.Second):
			require.Fail(t, "tkPrepare1 not resumed after unsetting failpoint")
		}

		var err error
		lastCommitTS, err = strconv.ParseUint(tkPrepare1.MustQuery("select json_extract(@@tidb_last_txn_info, '$.commit_ts')").Rows()[0][0].(string), 10, 64)
		require.NoError(t, err)
		currentStartTS, err := strconv.ParseUint(tk1.MustQuery("select @@tidb_current_ts").Rows()[0][0].(string), 10, 64)
		require.NoError(t, err)
		if currentStartTS == lastCommitTS {
			break
		}
		// Abandon and retry.
		tk1.MustExec("rollback")
		if constructionIters >= 1000 {
			require.Fail(t, "failed to construct the ts collision situation of async commit transaction")
		}
	}

	// Now tk1 is in a transaction whose start ts collides with the commit ts of a previously committed transaction
	// that has written row 1. The ts is in variable `lastCommitTS`.

	tk1.MustExec("update t set v = v + 100 where id = 1")
	tk1.MustExec("update t set v = v + 100 where id = 2")
	tk1.MustExec("update t2 set v = v + 1 where id = 1")

	// We will construct the following committing procedure for transaction in tk1:
	// 1. Successfully prewrites all keys but fail to receive the response of the request that prewrites the primary
	//    (by simulating RPC error);
	// 2. tk2 tries to access keys that were already locked by tk1, and performs resolve-locks. When the issue exists,
	//    the primary may be rolled back without any rollback record.
	// 3. tk1 continues and retries prewriting the primary. In normal cases, it should not succeed as the transaction
	//    should have been rolled back by tk2's resolve-locks operation, but it succeeds in the issue.
	// To simulate the procedure for tk1's commit procedure, we use the onRPCFinishedHook failpoint, and inject a hook
	// when committing that makes the first prewrite on tk1's primary fail, and blocks until signaled by the channel
	// `continueCommittingSignalCh`.

	require.NoError(t, failpoint.Enable("tikvclient/twoPCShortLockTTL", "return"))
	require.NoError(t, failpoint.Enable("tikvclient/doNotKeepAlive", "return"))
	require.NoError(t, failpoint.Enable("tikvclient/twoPCRequestBatchSizeLimit", "return"))
	require.NoError(t, failpoint.Enable("tikvclient/onRPCFinishedHook", "return"))

	defer func() {
		require.NoError(t, failpoint.Disable("tikvclient/twoPCShortLockTTL"))
		require.NoError(t, failpoint.Disable("tikvclient/doNotKeepAlive"))
		require.NoError(t, failpoint.Disable("tikvclient/twoPCRequestBatchSizeLimit"))
		require.NoError(t, failpoint.Disable("tikvclient/onRPCFinishedHook"))
	}()

	continueCommittingSignalCh := make(chan struct{})

	primaryReqCount := 0
	onRPCFinishedHook := func(req *tikvrpc.Request, resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
		if req.Type == tikvrpc.CmdPrewrite {
			prewriteReq := req.Prewrite()
			// The failpoint "twoPCRequestBatchSizeLimit" must takes effect
			require.Equal(t, 1, len(prewriteReq.GetMutations()))
			if prewriteReq.GetStartVersion() == lastCommitTS &&
				bytes.Equal(prewriteReq.GetMutations()[0].Key, prewriteReq.PrimaryLock) &&
				isRequestHandled(resp, err) {
				primaryReqCount++
				if primaryReqCount == 1 {
					// Block until signaled
					<-continueCommittingSignalCh
					// Simulate RPC failure (but TiKV successfully handled the request) for the first attempt
					return nil, errors.New("injected rpc error in onRPCFinishedHook")
				}
			}
		}
		return resp, err
	}

	ctxWithHook := context.WithValue(context.Background(), "onRPCFinishedHook", onRPCFinishedHook)

	resCh := make(chan error)
	go func() {
		_, err := tk1.ExecWithContext(ctxWithHook, "commit")
		resCh <- err
	}()
	// tk1 must be blocked by the hook function.
	select {
	case err := <-resCh:
		require.Fail(t, "tk1 not blocked, result: "+fmt.Sprintf("%+q", err))
	case <-time.After(time.Millisecond * 50):
	}

	// tk2 conflicts with tk1 and rolls back tk1 by resolving locks.
	tk2.MustExec("update t set v = v + 1 where id = 2")
	tk2.MustExec("insert into t2 values (2, 11)")

	// tk1 must still be blocked
	select {
	case err := <-resCh:
		require.Fail(t, "tk1 not blocked, result: "+fmt.Sprintf("%+q", err))
	case <-time.After(time.Millisecond * 50):
	}

	// Signal tk1 to continue (retry the prewrite request and continue).
	close(continueCommittingSignalCh)

	var err error
	select {
	case err = <-resCh:
	case <-time.After(time.Second):
		require.Fail(t, "tk1 not resumed")
	}

	require.Error(t, err)
	require.Equal(t, errno.ErrWriteConflict, int(errors.Cause(err).(*errors.Error).Code()))
	tk2.MustQuery("select * from t order by id").Check(testkit.Rows("1 11", "2 21"))
	tk2.MustExec("admin check table t2")
	tk2.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 10", "2 11"))
}

func TestDMLWithAddForeignKey(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.AsyncCommit.SafeWindow = 10 * time.Second
		conf.TiKVClient.AsyncCommit.AllowedClockDrift = 500 * time.Millisecond
	})

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set global tidb_enable_1pc='OFF';")
	if kerneltype.IsNextGen() {
		t.Skip("The test requires disabling MDL. Skip it until it is rewritten")
	}
	tk.MustExec("set global tidb_enable_metadata_lock='OFF';")
	tk.MustExec("set global tidb_enable_async_commit='ON'")

	tkDML := testkit.NewTestKit(t, store)
	tkDML.MustExec("use test")

	tkDDL := testkit.NewTestKit(t, store)
	tkDDL.MustExec("use test")
	tkDDL.MustExec("create table parent (id int primary key, val int, index(val));")
	tkDDL.MustExec("create table child (id int primary key, val int, index(val));")

	// The fail path of this test is:
	// tk:     INSERT -> ... -> Wait                                       -> PreWrite -> ... -> Async Commit -> Wait    -> ... -> Success.
	// tkDDL:            DDL -> StateWriteOnly -> checkForeignKeyConstrain -> DDL                             -> Success
	// After fixing, either the `tkDDL` or `tk` will fail.
	testfailpoint.Enable(t, "tikvclient/beforePrewrite", "pause")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckForeignKeyConstrain", func() {
		require.NoError(t, failpoint.Disable("tikvclient/beforePrewrite"))
	})
	testfailpoint.Enable(t, "tikvclient/asyncCommitDoNothing", "pause")

	var wg sync.WaitGroup
	var errDML, errDDL error
	wg.Add(2)
	go func() {
		defer wg.Done()

		var rs sqlexec.RecordSet
		rs, errDML = tkDML.Exec("insert into child values (1, 1)")
		if rs != nil {
			rs.Close()
		}
	}()

	go func() {
		defer wg.Done()

		var rs sqlexec.RecordSet
		rs, errDDL = tkDDL.Exec("alter table child add foreign key fk(val) references parent (val);")
		if rs != nil {
			rs.Close()
		}
		require.NoError(t, failpoint.Disable("tikvclient/asyncCommitDoNothing"))
	}()

	wg.Wait()

	require.True(t, errDML != nil || errDDL != nil)
}

func TestLockKeysInDML(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int primary key);")
	tk.MustExec("create table t2 (id int primary key, foreign key fk (id) references t1(id));")

	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("BEGIN")
	tk.MustExec("INSERT INTO t2 VALUES (1)")
	var wg sync.WaitGroup
	var tk2CommitTime time.Time
	tk2StartTime := time.Now()
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("BEGIN")
		require.NotNil(t, tk2.ExecToErr("UPDATE t1 SET id = 2 WHERE id = 1"))
		tk2.MustExec("COMMIT")
		tk2CommitTime = time.Now()
	}()
	sleepDuration := 500 * time.Millisecond
	time.Sleep(sleepDuration)
	tk.MustExec("COMMIT")
	wg.Wait()
	require.Greater(t, tk2CommitTime.Sub(tk2StartTime), sleepDuration)
	tk.MustQuery("SELECT * FROM t1").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT * FROM t2").Check(testkit.Rows("1"))
}

func TestSelectForUpdateWriteConflict(t *testing.T) {
	// Arrange
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	tk1.MustExec("drop table if exists t")
	tk1.MustExec("create table t (id int primary key, val int)")
	tk1.MustExec("insert into t values (1, 100)")

	// Act
	// T1 uses "select for update" to lock key (creates lock-type mutation)
	tk1.MustExec("begin optimistic")
	tk1.MustQuery("select * from t where id = 1 for update")

	// T2 starts optimistic transaction and tries to modify the same key
	tk2.MustExec("begin optimistic")
	tk2.MustExec("update t set val = 200 where id = 1")

	// T1 commits (commits the lock-type mutation from select for update)
	tk1.MustExec("commit")

	// T2 tries to prewrite and should get write conflict
	t2err := tk2.ExecToErr("commit")

	// Assert
	require.Error(t, t2err)
	require.Contains(t, t2err.Error(), "Write conflict")
	tk1.MustQuery("select * from t where id = 1").Check(testkit.Rows("1 100"))
}

func TestIssue62775(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.PessimisticTxn.PessimisticAutoCommit.Store(true)
	})

	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	testForSetup := func(createTable string, prepare string, query string, expectedData [][]any) {
		tk.MustExec(createTable)
		defer tk.MustExec("drop table if exists t")
		tk.MustExec(prepare)

		s, err := session.CreateSession4Test(store)
		// Simulate session initializations of GC worker
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnGC)
		s.GetSessionVars().CommonGlobalLoaded = true
		s.GetSessionVars().InRestrictedSQL = true
		require.NoError(t, err)
		// The problem occurs in internal session.
		s.SetConnectionID(0)
		_, err = s.ExecuteInternal(ctx, "use test")
		require.NoError(t, err)

		require.Equal(t, uint64(0), s.GetSessionVars().LastCommitTS)

		recordSet, err := s.ExecuteInternal(ctx, query)
		require.NoError(t, err)
		require.NotNil(t, recordSet)
		rs := tk.ResultSetToResultWithCtx(ctx, recordSet, "failed to drain record set after query")
		rs.Check(expectedData)

		// Check the transaction is readonly, which can be inferred by commitTS == 0.
		require.Equal(t, uint64(0), s.GetSessionVars().LastCommitTS)

		// Verify that the LastCommitTS works for internal transaction, preventing the possibility that LastCommitTS
		// is not set and thus causes the previous check false-negative.
		_, err = s.ExecuteInternal(ctx, `update t set v = v + 1`)
		require.NoError(t, err)
		require.NotEqual(t, uint64(0), s.GetSessionVars().LastCommitTS)
	}

	// The following sub-cases covers the combination of:
	// * Where clause:
	//   * int PK (PKIsHandle == true)
	//   * varchar PK, clustered (PKIsHandle == false; IsCommonHandle == ture)
	//   * varchar PK, non-clustered
	//   * Scan
	// * Query:
	//   * Columns without parentheses
	//   * Columns with parentheses (affects the expression type)

	testForSetup(
		`create table t (id int primary key, v int)`,
		`insert into t values (1, 10)`,
		`select v from t where id = 1 for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id varchar(64) primary key clustered, v int)`,
		`insert into t values ("a", 10)`,
		`select v from t where id = "a" for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id varchar(64) primary key nonclustered, v int)`,
		`insert into t values ("a", 10)`,
		`select v from t where id = "a" for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id int primary key, v int)`,
		`insert into t values (1, 10), (2, 20)`,
		`select v from t for update`,
		testkit.Rows("10", "20"),
	)

	testForSetup(
		`create table t (id int primary key, v int)`,
		`insert into t values (1, 10)`,
		`select (v) from t where id = 1 for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id varchar(64) primary key clustered, v int)`,
		`insert into t values ("a", 10)`,
		`select (v) from t where id = "a" for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id varchar(64) primary key nonclustered, v int)`,
		`insert into t values ("a", 10)`,
		`select (v) from t where id = "a" for update`,
		testkit.Rows("10"),
	)

	testForSetup(
		`create table t (id int primary key, v int)`,
		`insert into t values (1, 10), (2, 20)`,
		`select (v) from t for update`,
		testkit.Rows("10", "20"),
	)
}

func TestAutocommitWriteRunawayLockCleanup(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) {
		conf.PessimisticTxn.PessimisticAutoCommit.Store(true)
	})
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	if domain.GetDomain(tk.Session()).GetRUVersion() != rmclient.RUVersionV1 {
		t.Skip("pre-commit write RU estimation requires RU v1")
	}
	tk.MustExec("use test")
	tk.MustExec("create table runaway_lock (id int primary key, v mediumblob, k int, key(k))")
	defer tk.MustExec("drop table runaway_lock")
	tk.MustExec("insert into runaway_lock values (1,'old',1)")
	tk.MustExec("create resource group runaway_lock_rg ru_per_sec=10000 query_limit=(ru=100 action=kill)")
	defer tk.MustExec("drop resource group runaway_lock_rg")
	tk.MustExec("set resource group runaway_lock_rg")
	defer tk.MustExec("set resource group default")
	tk.MustGetErrCode("update runaway_lock set v=repeat('x',1000000), k=2 where id=1", errno.ErrResourceGroupQueryRunawayInterrupted)
	other := testkit.NewTestKit(t, store)
	other.MustExec("begin pessimistic")
	other.MustQuery("select k,v from test.runaway_lock where id=1 for update nowait").Check(testkit.Rows("1 old"))
	other.MustQuery("select count(*) from test.runaway_lock use index(k) where k=2").Check(testkit.Rows("0"))
	other.MustExec("rollback")
}

// TestExpectedRowVersionCommit follows the row read by SQL through lock retries and prewrite.
func TestExpectedRowVersionCommit(t *testing.T) {
	if !kv.EnableExpectedRowVersion || !*realtikvtest.WithRealTiKV {
		t.Skip("requires classic TiKV with expected row versions")
	}
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	vars := tk.Session().GetSessionVars()
	tk.MustExec("create table rv_inputs (id int primary key, i int unique, v int, k int, index by_k(k))")
	key := tablecodec.EncodeRowKeyWithHandle(external.GetTableByName(t, tk, "test", "rv_inputs").Meta().ID, kv.IntHandle(1))
	checkConflict := func(t *testing.T, err error) {
		t.Helper()
		require.True(t, kv.ErrWriteConflict.Equal(err), "%v", err)
		require.True(t, kv.IsTxnRetryableError(err))
		require.ErrorContains(t, err, "ExpectedCommitTsMismatch")
	}

	tk.MustExec("create table rv_join (v int unique, flag int default 1)")
	tk.MustExec("insert into rv_join(v) values (5)")
	tk.MustExec("insert into rv_inputs values (1,11,10,1),(2,12,20,2),(3,13,30,3)")
	t.Run("ignored lock", func(t *testing.T) {
		rs, err := tk.Exec("select * from rv_join for update")
		require.NoError(t, err)
		defer func() { require.NoError(t, rs.Close()) }()
		require.NoError(t, rs.Next(context.Background(), rs.NewChunk(nil)))
		require.Nil(t, vars.StmtCtx.RowInput)
	})
	t.Run("ignored duplicates", func(t *testing.T) {
		tk.MustExec("begin optimistic")
		defer tk.MustExec("rollback")
		txn, err := tk.Session().Txn(true)
		require.NoError(t, err)
		before := txn.Mem()
		peak := before
		txn.SetMemoryFootprintChangeHook(func(n uint64) { peak = max(peak, n) })
		tk.MustExec("insert ignore into rv_inputs(id,i) values (1,14),(4,11)")
		require.Zero(t, tk.Session().AffectedRows())
		require.Equal(t, before, peak)
		// Both statements read the same old row. Unused candidate handles add no inputs.
		tk.MustExec("insert into rv_inputs(id,i) values (1,11) on duplicate key update v=v")
		one := peak
		tk.MustExec("insert into rv_inputs(id,i) values (4,11),(5,11) on duplicate key update v=v")
		require.Equal(t, one, peak)
	})
	t.Run("reopen lookup", func(t *testing.T) {
		tk.MustExec("set tidb_enable_parallel_apply=0, tidb_enable_chunk_rpc=0")
		defer tk.MustExec("set tidb_enable_parallel_apply=default, tidb_enable_chunk_rpc=default")
		tk.MustExec("begin pessimistic")
		defer tk.MustExec("rollback")
		const sql = "select o.id, (select /*+ no_decorrelate() index_lookup_pushdown(i, by_k) */ i.v " +
			"from rv_inputs i use index(by_k) where i.k=o.id for update) from rv_inputs o order by o.id"
		tk.MustHavePlan(sql, "LocalIndexLookUp")
		tk.MustQuery(sql).Check(testkit.Rows("1 10", "2 20", "3 30"))
	})
	t.Run("ordered partitions", func(t *testing.T) {
		tk.MustExec("create table rv_part(id int primary key clustered, v int) partition by hash(id) partitions 2")
		tk.MustExec("insert into rv_part values (1,0),(2,0)")
		tk.MustExec("update /*+ merge_join(p,i) */ rv_part p join rv_inputs i on p.id=i.id set p.v=p.v+i.v")
		tk.MustQuery("select * from rv_part order by id").Check(testkit.Rows("1 10", "2 20"))
	})
	tk.MustExec("set tidb_enable_shared_lock_promotion=1")
	const partial = "update rv_inputs set v=v+(id=1)"
	checkWrite := func(t *testing.T, mode, sql string, ts uint64) {
		t.Helper()
		trace := traceRow(t, tk, mode, key, "", kv.ValueEntry{})
		ctx := vars.TxnCtx
		if strings.Contains(sql, "use_index_merge") {
			tk.MustHavePlan(sql, "IndexMerge")
		}
		if strings.HasPrefix(sql, "select") {
			tk.MustQuery(sql).Check(testkit.Rows("1"))
		} else {
			tk.MustExec(sql)
		}
		if mode == "pessimistic" || sql == partial {
			require.Equal(t, 1, trace.inputs)
		}
		if mode != "autocommit" {
			tk.MustExec("commit")
		}
		require.Nil(t, ctx.RowVersions)
		if ts == 0 {
			require.Equal(t, &kvrpcpb.ExpectedRowVersion{}, trace.expected)
		} else {
			require.Equal(t, ts, trace.expected.GetCommitTs())
		}
	}
	for _, tc := range []struct{ mode, sql string }{
		{"optimistic", partial},
		{"optimistic", "update rv_inputs a set v=(select /*+ no_decorrelate() */ b.v from rv_inputs b where b.id=a.id+1 limit 1 for update) where a.v=5"},
		{"optimistic", "update rv_inputs set v=v+1 where id=1"},
		{"optimistic", "update rv_inputs set v=v+1 where id in (1,7)"},
		{"optimistic", "update rv_inputs set v=v+1 where id in (0,1,2) and v=5"},
		{"optimistic", "update rv_inputs set v=v+1 where i=11 and v=5"},
		{"optimistic", "update rv_inputs use index(i) set v=v+1 where i<12"},
		{"optimistic", "update /*+ use_index_merge(rv_inputs,primary,i) */ rv_inputs set v=v+1 where id=7 or i=11"},
		{"optimistic", "delete /*+ use_index_merge(rv_inputs,primary,i) */ from rv_inputs where id=7 or i=11"},
		{"optimistic", "delete from rv_inputs where v=5"},
		{"optimistic", "insert into rv_inputs(id,i,v) values(4,11,7) on duplicate key update v=v+1"},
		{"optimistic", "replace into rv_inputs(id,i,v) values(4,11,7)"},
		{"pessimistic", "update rv_inputs set v=v+1 where v=5"},
		{"pessimistic", "delete from rv_inputs where v=5"},
		{"pessimistic", "select id from rv_inputs where id=1 for update"},
		{"pessimistic", "select id from rv_inputs where v=5 for update"},
		{"pessimistic", "select id from rv_inputs join rv_join using(v) for update of rv_inputs"},
		{"pessimistic", "select /*+ use_index_merge(rv_inputs,primary,i) */ id from rv_inputs where id=7 or i=11 for update"},
		{"pessimistic", "select id from rv_inputs where v=5 for share"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tk.MustExec("replace into rv_inputs(id,i,v) values (1,11,4),(2,12,6)")
			// The table row now has a later commit TS than its unchanged unique index.
			tk.MustExec("update rv_inputs set v=5 where id=1")
			checkWrite(t, tc.mode, tc.sql, vars.LastCommitTS)
			tk.MustExec("admin check table rv_inputs")
		})
	}

	t.Run("savepoint", func(t *testing.T) {
		tk.MustExec("replace into rv_inputs(id,v) values(1,5)")
		tk.MustExec("begin optimistic")
		tk.MustExec("savepoint s")
		tk.MustExec("update rv_inputs set v=v+1 where id=1")
		tk.MustExec("savepoint inner_s")
		tk.MustExec("release savepoint inner_s")
		tk.MustExec("rollback to s")
		require.NoError(t, vars.TxnCtx.RowVersions.Observe(key, 0))
		tk.MustExec("rollback to s")
		tk.MustExec("update rv_inputs set v=v+1 where id=1")
		tk.MustExec("update rv_inputs set v=v+1 where id=1")
		txn, err := tk.Session().Txn(false)
		require.NoError(t, err)
		before := txn.Mem()
		tk.MustExec("release savepoint s")
		require.Less(t, txn.Mem(), before)
		tk.MustExec("commit")
		tk.MustQuery("select v from rv_inputs where id=1").Check(testkit.Rows("7"))
	})

	// RC batch reads and lock retries can return a different version of the same row.
	tk.MustExec("set session transaction isolation level read committed")
	tk.MustExec("delete from rv_inputs")
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
	for _, mode := range []string{"single", "covering", "retry-current", "retry-stale", "batch-stale"} {
		t.Run(mode, func(t *testing.T) {
			tk.MustExec("replace into rv_inputs(id,k) values (1,10)")
			old, err := store.GetSnapshot(kv.MaxVersion).Get(ctx, key, kv.WithReturnCommitTS())
			require.NoError(t, err)
			require.NotZero(t, old.CommitTS)
			tk.MustExec("update rv_inputs set k=20 where id=1")
			current := vars.LastCommitTS
			require.Greater(t, current, old.CommitTS)
			trace := traceRow(t, tk, "pessimistic", key, mode, old)
			// A 1PC commit at the next transaction's start TS is already visible.
			require.GreaterOrEqual(t, vars.TxnCtx.StartTS, current)
			where := "id=1"
			switch mode {
			case "batch-stale":
				where = "id in (1,2)"
			case "covering":
				tk.MustQuery("select id from rv_inputs where k=20 for update").Check(testkit.Rows("1"))
				require.Equal(t, 1, trace.locks)
				require.Zero(t, trace.inputs)
			case "retry-current", "retry-stale":
				want := "20"
				if mode == "retry-stale" {
					want = "10"
				}
				tk.MustQuery("select k from rv_inputs where id=1 for update").Check(testkit.Rows(want))
			}
			tk.MustExec("update rv_inputs set k=k+1 where " + where)
			want := "1 21"
			if mode == "retry-stale" {
				checkConflict(t, tk.ExecToErr("commit"))
				current, want = old.CommitTS, "1 20"
			} else {
				tk.MustExec("commit")
			}
			require.Equal(t, current, trace.expected.GetCommitTs())
			require.Equal(t, mode == "single", trace.expected.SkipIfLocked)
			require.Equal(t, mode == "batch-stale", trace.acquireConflict)
			if strings.HasPrefix(mode, "retry-") {
				require.Equal(t, 2, trace.locks, "UPDATE must reuse the held lock")
			}
			tk.MustQuery("select id,k from rv_inputs force index(by_k) where k>=0").Check(testkit.Rows(want))
			tk.MustExec("admin check table rv_inputs")
		})
	}
	t.Run("local conflict", func(t *testing.T) {
		tk.MustExec("replace into rv_inputs(id,k) values (1,10)")
		tk.MustExec("begin optimistic")
		txnCtx := vars.TxnCtx
		require.NoError(t, txnCtx.RowVersions.Observe(key, 0))
		checkConflict(t, tk.ExecToErr("update rv_inputs set k=k+1 where id=1"))
		require.NoError(t, txnCtx.RowVersions.Observe(key, 0))
		checkConflict(t, tk.QueryToErr("select v from rv_inputs where k=10 for update"))
		require.False(t, tk.Session().TxnInfo().BlockStartTime.Valid)
		tk.MustExec("rollback")
		require.Nil(t, txnCtx.RowVersions)
	})
	t.Run("move to proposed handle", func(t *testing.T) {
		tk.MustExec("delete from rv_inputs")
		tk.MustExec("insert into rv_inputs(id,i) values(2,12)")
		trace := traceRow(t, tk, "pessimistic", key, "", kv.ValueEntry{})
		tk.MustExec("insert into rv_inputs(id,i) values(1,12) on duplicate key update id=values(id)")
		tk.MustExec("commit")
		require.NotNil(t, trace.expected)
		require.Zero(t, trace.expected.CommitTs)
	})
	tk.MustExec("set tidb_constraint_check_in_place=1, tidb_txn_assertion_level='OFF'")
	for _, op := range []string{"insert", "insert ignore", "replace"} {
		t.Run(op+" missing row", func(t *testing.T) {
			tk.MustExec("delete from rv_inputs")
			sql := op + " into rv_inputs(id,k) values (1,11)"
			checkWrite(t, "optimistic", sql, 0)
			// A buffered deletion preserves the committed input of DELETE.
			tk.MustExec("begin optimistic")
			tk.MustExec("delete from rv_inputs where id=1")
			tk.MustExec(sql)
			tk.MustExec("commit")
			tk.MustExec("admin check table rv_inputs")
		})
	}
	t.Run("batch delete", func(t *testing.T) {
		tk.MustExec("set global tidb_enable_batch_dml=1")
		defer tk.MustExec("set global tidb_enable_batch_dml=0")
		tk.MustExec("set tidb_txn_mode='optimistic', tidb_batch_delete=1, tidb_dml_batch_size=1")
		tk.MustExec("replace into rv_inputs(id,v) values (0,1),(1,1)")
		// Committing id=0 replaces the transaction before id=1 consumes its input.
		checkWrite(t, "autocommit", "delete from rv_inputs where v=1 order by id", vars.LastCommitTS)
	})
	t.Run("foreign key cascade", func(t *testing.T) {
		tk.MustExec("delete from rv_inputs")
		tk.MustExec("alter table rv_inputs add foreign key(k) references rv_join(v) on delete cascade")
		tk.MustExec("insert into rv_join(v) with recursive s(n) as (select 6 union all select n+1 from s where n<261) select n from s")
		tk.MustExec("insert into rv_inputs(id,k) select v-4,v from rv_join")
		checkWrite(t, "optimistic", "delete from rv_join where v=5", vars.LastCommitTS)

		// LIMIT can start the cascade while the parent lookup is still reading.
		tk.MustExec("set tidb_txn_mode='optimistic', tidb_index_lookup_size=4, tidb_enable_adaptive_limit_scan=0, tidb_index_lookup_pushdown_policy='hint-only'")
		const sql = "delete /*+ use_index(rv_join,v) */ from rv_join where v>0 and flag=1 limit 1"
		tk.MustHavePlan(sql, "IndexLookUp")
		for range 8 {
			tk.MustExec(sql)
		}
		tk.MustQuery("select count(*) from rv_inputs").Check(testkit.Rows("248"))
	})
}

type rowTrace struct {
	kv.RowVersions
	inputs, locks   int
	expected        *kvrpcpb.ExpectedRowVersion
	acquireConflict bool
}

func (r *rowTrace) Observe(key []byte, ts uint64) error {
	r.inputs++
	return r.RowVersions.Observe(key, ts)
}

// RC BatchPointGet uses a separate statement snapshot. Observe it together
// with the transaction's lock and prewrite requests at the store.
func traceRow(t *testing.T, tk *testkit.TestKit, txnMode string, key kv.Key, mode string, old kv.ValueEntry) *rowTrace {
	t.Helper()
	trace := &rowTrace{}
	var startTS uint64
	if txnMode != "autocommit" {
		tk.MustExec("begin " + txnMode)
		txn, err := tk.Session().Txn(true)
		require.NoError(t, err)
		startTS = txn.StartTS()
		ctx := tk.Session().GetSessionVars().TxnCtx
		trace.RowVersions, ctx.RowVersions = ctx.RowVersions, trace
	}
	var mu sync.Mutex
	client := tk.Session().GetStore().(tikv.Storage)
	original := client.GetTiKVClient()
	t.Cleanup(func() { client.SetTiKVClient(original) })
	client.SetTiKVClient(&observeInsertLockClient{Client: original, onResponse: func(req *tikvrpc.Request, resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
		if err != nil || resp == nil || (startTS != 0 && req.Type != tikvrpc.CmdBatchGet && req.GetStartTS() != startTS) {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		switch r := req.Req.(type) {
		case *kvrpcpb.BatchGetRequest:
			for _, pair := range resp.Resp.(*kvrpcpb.BatchGetResponse).Pairs {
				if mode == "batch-stale" && bytes.Equal(pair.Key, key) {
					pair.Value, pair.CommitTs = old.Value, old.CommitTS
					mode = "" // Let the statement retry read the current row.
				}
			}
		case *kvrpcpb.PessimisticLockRequest:
			body := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
			for i, m := range r.Mutations {
				if !bytes.Equal(m.Key, key) {
					continue
				}
				trace.locks++
				for _, e := range body.Errors {
					if e.GetConflict().GetReason() == kvrpcpb.WriteConflict_ExpectedCommitTsMismatch {
						trace.acquireConflict = m.GetExpectedRowVersion().GetCommitTs() == old.CommitTS
					}
				}
				if len(body.Errors) == 0 && trace.locks == 1 && strings.HasPrefix(mode, "retry-") {
					return nil, context.DeadlineExceeded
				}
				if mode == "retry-stale" && trace.locks == 2 && r.ReturnValues {
					if len(body.Results) > i {
						body.Results[i].Value, body.Results[i].ValueCommitTs = old.Value, old.CommitTS
					} else {
						body.Values[i], body.ValueCommitTs[i] = old.Value, old.CommitTS
					}
				}
			}
		case *kvrpcpb.PrewriteRequest:
			for _, m := range r.Mutations {
				if bytes.Equal(m.Key, key) {
					trace.expected = m.ExpectedRowVersion
				}
			}
		}
		return resp, nil
	}})
	return trace
}
