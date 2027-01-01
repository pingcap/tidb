// Copyright 2023 PingCAP, Inc.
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

package indexmergetest

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/testutil"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAddIndexMergeProcess(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("create table t (c1 int primary key, c2 int, c3 int)")
	tk.MustExec("insert into t values (1, 2, 3), (4, 5, 6);")
	// Force onCreateIndex use the txn-merge process.
	ingest.LitInitialized = false

	var checkErr error
	var runDML, backfillDone bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if !runDML && job.Type == model.ActionAddIndex && job.SchemaState == model.StateWriteReorganization {
			idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
			if idx == nil || idx.BackfillState != model.BackfillStateRunning {
				return
			}
			if !backfillDone {
				// Wait another round so that the backfill range is determined(1-4).
				backfillDone = true
				return
			}
			runDML = true
			// Write record 7 to the temporary index.
			_, checkErr = tk2.Exec("insert into t values (7, 8, 9);")
		}
	})
	tk.MustExec("alter table t add index idx(c1);")
	require.True(t, backfillDone)
	require.True(t, runDML)
	require.NoError(t, checkErr)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t use index (idx);").Check(testkit.Rows("1 2 3", "4 5 6", "7 8 9"))
	tk.MustQuery("select * from t ignore index (idx);").Check(testkit.Rows("1 2 3", "4 5 6", "7 8 9"))
}

func TestAddPrimaryKeyMergeProcess(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, time.Second)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("create table t (c1 int, c2 int, c3 int)")
	tk.MustExec("insert into t values (1, 2, 3), (4, 5, 6);")
	// Force onCreateIndex use the backfill-merge process.
	ingest.LitInitialized = false

	var checkErr error
	var runDML, backfillDone bool
	// only trigger reload when schema version changed
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload", "return(true)")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
		if !runDML && job.Type == model.ActionAddPrimaryKey && job.SchemaState == model.StateWriteReorganization {
			idx := testutil.FindIdxInfo(dom, "test", "t", "primary")
			if idx == nil {
				return
			}
			if !backfillDone && idx.BackfillState == model.BackfillStateReadyToMerge {
				// The backfill phase just completed and the state transitioned to ReadyToMerge.
				// Wait one more round for it to enter Merging state.
				backfillDone = true
				return
			}
			if backfillDone && !runDML && idx.BackfillState == model.BackfillStateMerging {
				// The merge phase is starting. Delete record 4 to test merge correctness.
				runDML = true
				_, checkErr = tk2.Exec("delete from t where c1 = 4;")
			}
		}
	})
	tk.MustExec("alter table t add primary key idx(c1);")
	require.True(t, backfillDone)
	require.True(t, runDML)
	require.NoError(t, checkErr)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t use index (primary);").Check(testkit.Rows("1 2 3"))
	tk.MustQuery("select * from t ignore index (primary);").Check(testkit.Rows("1 2 3"))
}

func TestAddIndexMergeVersionIndexValue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("create table t (c1 int);")
	tk.MustExec("insert into t values (1);")
	// Force onCreateIndex use the txn-merge process.
	ingest.LitInitialized = false

	var checkErr error
	var runDML bool
	var tblID, idxID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if !runDML && job.Type == model.ActionAddIndex && job.SchemaState == model.StateWriteReorganization {
			idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
			if idx == nil || idx.BackfillState != model.BackfillStateReadyToMerge {
				return
			}
			runDML = true
			tblID = job.TableID
			idxID = idx.ID
			_, checkErr = tk2.Exec("insert into t values (2);")
		}
	})
	tk.MustExec("alter table t add unique index idx(c1);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	require.True(t, runDML)
	require.NoError(t, checkErr)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t use index (idx);").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select * from t ignore index (idx);").Check(testkit.Rows("1", "2"))

	snap := store.GetSnapshot(kv.MaxVersion)
	iter, err := snap.Iter(tablecodec.GetTableIndexKeyRange(tblID, idxID))
	require.NoError(t, err)
	require.True(t, iter.Valid())
	// The origin index value should not have 'm' version appended.
	require.Equal(t, []byte{0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1}, iter.Value())
}

func TestAddIndexMergeIndexUntouchedValue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec(`create table t (
    	id int not null auto_increment,
		k int not null default '0',
		c char(120) not null default '',
		pad char(60) not null default '',
		primary key (id) clustered,
		key k_1(k));`)
	tk.MustExec("insert into t values (1, 1, 'a', 'a')")
	// Force onCreateIndex use the txn-merge process.
	ingest.LitInitialized = false

	var checkErrs []error
	var runInsert bool
	var runUpdate bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionAddIndex || job.SchemaState != model.StateWriteReorganization {
			return
		}
		idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
		if idx == nil {
			return
		}
		if !runInsert {
			if idx.BackfillState != model.BackfillStateRunning || job.SnapshotVer == 0 {
				return
			}
			runInsert = true
			_, err := tk2.Exec("insert into t values (100, 1, 'a', 'a');")
			checkErrs = append(checkErrs, err)
		}
		if !runUpdate {
			if idx.BackfillState != model.BackfillStateReadyToMerge {
				return
			}
			runUpdate = true
			_, err := tk2.Exec("begin;")
			checkErrs = append(checkErrs, err)
			_, err = tk2.Exec("update t set k=k+1 where id = 100;")
			checkErrs = append(checkErrs, err)
			_, err = tk2.Exec("commit;")
			checkErrs = append(checkErrs, err)
		}
	})
	tk.MustExec("alter table t add index idx(c);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	require.True(t, runUpdate)
	for _, err := range checkErrs {
		require.NoError(t, err)
	}
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t use index (idx);").Check(testkit.Rows("1 1 a a", "100 2 a a"))
	tk.MustQuery("select * from t ignore index (idx);").Check(testkit.Rows("1 1 a a", "100 2 a a"))
}

// TestCreateUniqueIndexKeyExist this case will test below things:
// Create one unique index idx((a*b+1));
// insert (0, 6) and delete it;
// insert (0, 9), it should be successful;
// Should check temp key exist and skip deleted mark
// The error returned below:
// Error:      	Received unexpected error:
//
//	[kv:1062]Duplicate entry '1' for key 't.idx'
func TestCreateUniqueIndexKeyExist(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int default 0, b int default 0)")
	tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3), (4, 4)")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	stateDeleteOnlySQLs := []string{"insert into t values (5, 5)", "begin pessimistic;", "insert into t select * from t", "rollback", "insert into t set b = 6", "update t set b = 7 where a = 1", "delete from t where b = 4"}

	// If waitReorg timeout, the worker may enter writeReorg more than 2 times.
	reorgTime := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		var err error
		switch job.SchemaState {
		case model.StateDeleteOnly:
			for _, sql := range stateDeleteOnlySQLs {
				_, err = tk1.Exec(sql)
				assert.NoError(t, err)
			}
			// (1, 7), (2, 2), (3, 3), (5, 5), (0, 6)
		case model.StateWriteOnly:
			_, err = tk1.Exec("insert into t values (8, 8)")
			assert.NoError(t, err)
			_, err = tk1.Exec("update t set b = 7 where a = 2")
			assert.NoError(t, err)
			_, err = tk1.Exec("delete from t where b = 3")
			assert.NoError(t, err)
			// (1, 7), (2, 7), (5, 5), (0, 6), (8, 8)
		case model.StateWriteReorganization:
			if reorgTime >= 1 {
				return
			}
			reorgTime++
			_, err = tk1.Exec("insert into t values (10, 10)")
			assert.NoError(t, err)
			_, err = tk1.Exec("delete from t where b = 6")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t set b = 9")
			assert.NoError(t, err)
			_, err = tk1.Exec("update t set b = 7 where a = 5")
			assert.NoError(t, err)
			// (1, 7), (2, 7), (5, 7), (8, 8), (10, 10), (0, 9)
		}
	})
	tk.MustExec("alter table t add unique index idx((a*b+1))")
	tk.MustExec("admin check table t")
	tk.MustQuery("select * from t order by a, b").Check(testkit.Rows("0 9", "1 7", "2 7", "5 7", "8 8", "10 10"))
}

func TestAddIndexMergeIndexUpdateOnDeleteOnly(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec(`CREATE TABLE t (a DATE NULL DEFAULT '1619-01-18', b BOOL NULL DEFAULT '0') CHARACTER SET 'utf8mb4' COLLATE 'utf8mb4_bin';`)
	tk.MustExec(`INSERT INTO t SET b = '1';`)

	updateSQLs := []string{
		"UPDATE t SET a = '9432-05-10', b = '0';",
		"UPDATE t SET a = '9432-05-10', b = '1';",
	}

	// Force onCreateIndex use the txn-merge process.
	ingest.LitInitialized = false
	tk.MustExec("set @@global.tidb_enable_mutation_checker = 1;")
	tk.MustExec("set @@global.tidb_txn_assertion_level = 'STRICT';")

	var checkErrs []error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.SchemaState == model.StateDeleteOnly {
			for _, sql := range updateSQLs {
				_, err := tk2.Exec(sql)
				if err != nil {
					checkErrs = append(checkErrs, err)
				}
			}
		}
	})
	tk.MustExec("alter table t add index idx(b);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	for _, err := range checkErrs {
		require.NoError(t, err)
	}
	tk.MustExec("admin check table t;")
}

func TestAddIndexMergeDeleteUniqueOnWriteOnly(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int default 0, b int default 0);")
	tk.MustExec("insert into t values (1, 1), (2, 2), (3, 3), (4, 4);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		var err error
		switch job.SchemaState {
		case model.StateDeleteOnly:
			_, err = tk1.Exec("insert into t values (5, 5);")
			assert.NoError(t, err)
		case model.StateWriteOnly:
			_, err = tk1.Exec("insert into t values (5, 7);")
			assert.NoError(t, err)
			_, err = tk1.Exec("delete from t where b = 7;")
			assert.NoError(t, err)
			// The delete of (1, 1) must not hide the pending insert of (1, 8).
			_, err = tk1.Exec("insert into t values (1, 8)")
			assert.NoError(t, err)
			_, err = tk1.Exec("delete from t where b = 1")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert ignore into t values (1, 9)")
			assert.NoError(t, err)
			assert.Zero(t, tk1.Session().AffectedRows())
		}
	})
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustQuery("select b from t where a = 1").Check(testkit.Rows("8"))
	tk.MustExec("admin check table t;")
}

func TestAddIndexMergeDeleteNullUnique(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a int default 0);")
	tk.MustExec("insert into t values (1, 1), (2, null);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("delete from t where id = 2;")
		assert.NoError(t, err)
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustQuery("select count(1) from t;").Check(testkit.Rows("1"))
	tk.MustExec("admin check table t;")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
}

func TestAddIndexMergeDoubleDelete(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a int default 0);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		switch job.SchemaState {
		case model.StateWriteOnly:
			_, err := tk1.Exec("insert into t values (1, 1);")
			assert.NoError(t, err)
		}
	})

	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("delete from t where id = 1;")
		assert.NoError(t, err)
		_, err = tk1.Exec("insert into t values (2, 1);")
		assert.NoError(t, err)
		_, err = tk1.Exec("delete from t where id = 2;")
		assert.NoError(t, err)
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustQuery("select count(1) from t;").Check(testkit.Rows("0"))
	tk.MustExec("admin check table t;")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
}

func TestAddIndexMergeConflictWithPessimistic(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled and read only in nextgen")
	}
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec(`CREATE TABLE t (id int primary key, a int);`)
	tk.MustExec(`INSERT INTO t VALUES (1, 1);`)

	// Make shorten the conversion time from ReorgTypeLitMerge to BackfillStateReadyToMerge.
	interval := ddl.CheckBackfillJobFinishInterval
	ddl.CheckBackfillJobFinishInterval = 50 * time.Millisecond
	defer func() { ddl.CheckBackfillJobFinishInterval = interval }()

	// Force onCreateIndex use the txn-merge process.
	ingest.LitInitialized = false
	tk.MustExec("set @@global.tidb_enable_metadata_lock = 0;")

	wroteTempIdx := false
	runPessimisticTxn := false
	afterPessDML := make(chan struct{}, 1)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if t.Failed() {
			return
		}
		if job.SchemaState == model.StateWriteReorganization {
			idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
			if idx == nil {
				return
			}
			if !wroteTempIdx && idx.BackfillState == model.BackfillStateRunning {
				wroteTempIdx = true
				// Write a replayable record to the temp index.
				_, err := tk2.Exec("update t set a = 2 where id = 1;")
				assert.NoError(t, err)
				return
			}
			if !runPessimisticTxn && idx.BackfillState == model.BackfillStateReadyToMerge {
				runPessimisticTxn = true
				_, err := tk2.Exec("begin pessimistic;")
				assert.NoError(t, err)
				_, err = tk2.Exec("update t set a = 3 where id = 1;")
				assert.NoError(t, err)
				afterPessDML <- struct{}{}
			}
		}
	})
	afterCommit := make(chan struct{}, 1)
	go func() {
		tk.MustExec("alter table t add index idx(a);")
		afterCommit <- struct{}{}
	}()
	timer := time.NewTimer(300 * time.Millisecond)
	select {
	case <-timer.C:
		break
	case <-afterCommit:
		require.Fail(t, "should be blocked by the pessimistic txn")
	}
	<-afterPessDML
	tk2.MustExec("rollback;")
	<-afterCommit
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2"))
}

func TestNextGenPessimisticTxnNotFailWithTempIndex(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("only meaningful when next-gen kernel enforces temp index locking")
	}
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_pess")
	tk.MustExec("create table t_pess (id int primary key, b int);")
	tk.MustExec("insert into t_pess values (1, 1);")

	origLit := ingest.LitInitialized
	ingest.LitInitialized = false
	t.Cleanup(func() { ingest.LitInitialized = origLit })

	txnReady := make(chan struct{})
	txnDone := make(chan error, 1)
	var startTxnOnce sync.Once
	var txnStarted atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() || job.Type != model.ActionAddIndex || job.SchemaState != model.StateWriteReorganization {
			return
		}
		idx := testutil.FindIdxInfo(dom, "test", "t_pess", "idx_b")
		if idx == nil || idx.BackfillState != model.BackfillStateRunning {
			return
		}
		triggered := false
		startTxnOnce.Do(func() {
			triggered = true
			txnStarted.Store(true)
			// let the user transaction acquire pessimistic lock first
			go func() {
				tk2 := testkit.NewTestKit(t, store)
				tk2.MustExec("use test")
				tk2.MustExec("begin pessimistic")
				tk2.MustExec("update t_pess set b = b + 10 where id = 1")
				txnReady <- struct{}{}
				time.Sleep(200 * time.Millisecond)
				txnDone <- tk2.ExecToErr("commit")
			}()
		})
		// Wait for the txn to hold the pessimistic lock
		if triggered {
			<-txnReady
		}
	})

	// Assert: both user transaction and DDL will succeed, and data are consistent
	tk.MustExec("alter table t_pess add index idx_b(b);")
	require.True(t, txnStarted.Load())
	require.NoError(t, <-txnDone)
	tk.MustExec("admin check table t_pess")
	tk.MustQuery("select * from t_pess").Check(testkit.Rows("1 11"))
}

func TestAddIndexMergeInsertOnMerging(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int default 0, b int default 0)")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		var err error
		switch job.SchemaState {
		case model.StateDeleteOnly:
			_, err = tk1.Exec("insert into t values (5, 5)")
			assert.NoError(t, err)
		case model.StateWriteOnly:
			_, err = tk1.Exec("insert into t values (5, 7)")
			assert.NoError(t, err)
			_, err = tk1.Exec("delete from t where b = 7")
			assert.NoError(t, err)
		}
	})

	insertOnce := sync.Once{}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr", func(allIndexInfos []*model.IndexInfo) {
		if allIndexInfos[0].BackfillState == model.BackfillStateMerging {
			insertOnce.Do(func() {
				_, err := tk1.Exec("insert into t values (5, 8);")
				assert.Error(t, err) // [kv:1062]Duplicate entry '5' for key 't.idx'
				_, err = tk1.Exec("insert into t values (5, 8) on duplicate key update a = 6;")
				assert.NoError(t, err) // The row should be normally updated to (6, 5).
			})
		}
	})
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("6 5"))
}

func TestAddIndexMergeReplaceOnMerging(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int default 0, b int default 0);")
	tk.MustExec("insert into t values (5, 5);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("delete from t where b = 5;")
		assert.NoError(t, err)
	}

	insertOnce := sync.Once{}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr", func(allIndexInfos []*model.IndexInfo) {
		if allIndexInfos[0].BackfillState == model.BackfillStateMerging {
			insertOnce.Do(func() {
				_, err := tk1.Exec("replace into t values (5, 8);")
				assert.NoError(t, err)
			})
		}
	})

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("5 8"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
}

func TestAddIndexMergeDeletedIntermediateOwner(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	originalLitInitialized := ingest.LitInitialized
	ingest.LitInitialized = false
	t.Cleanup(func() { ingest.LitInitialized = originalLitInitialized })
	for _, insert := range []string{"insert", "insert ignore"} {
		for _, deleteState := range []model.BackfillState{model.BackfillStateRunning, model.BackfillStateReadyToMerge} {
			t.Run(insert+"/"+deleteState.String(), func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("drop table if exists t")
				tk.MustExec("create table t(id int primary key clustered, b int, c int)")
				tk.MustExec("insert into t values (1, 10, 0)")
				tkDML := testkit.NewTestKit(t, store)
				tkDML.MustExec("use test")
				execDML := func(sql string) error {
					rs, err := tkDML.Exec(sql)
					if rs != nil {
						if closeErr := rs.Close(); err == nil {
							err = closeErr
						}
					}
					return err
				}

				var callbackErr error
				var ranDML, reachedReady, checked bool
				originalMockDML := ddl.MockDMLExecution
				t.Cleanup(func() { ddl.MockDMLExecution = originalMockDML })
				ddl.MockDMLExecution = func() {
					ranDML = true
					idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
					if idx == nil || idx.BackfillState != model.BackfillStateRunning {
						callbackErr = errors.New("expected Running DML after backfill")
						return
					}
					// Backfill has committed b=10 -> handle 1. Keep that row alive at b=20,
					// then let handle 2 temporarily own b=10 before deleting it.
					sqls := []string{"update t set b = 20 where id = 1", insert + " into t values (2, 10, 0)"}
					if deleteState == model.BackfillStateRunning {
						sqls = append(sqls, "delete from t where id = 2")
					}
					for _, sql := range sqls {
						if callbackErr = execDML(sql); callbackErr != nil {
							return
						}
					}
				}
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)")
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeBackfillMerge", func() {
					if reachedReady || callbackErr != nil {
						return
					}
					reachedReady = true
					if deleteState == model.BackfillStateReadyToMerge {
						callbackErr = execDML("delete from t where id = 2")
					}
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr", func(indexes []*model.IndexInfo) {
					if indexes[0].BackfillState != model.BackfillStateMerging || checked || callbackErr != nil {
						return
					}
					checked = true
					// The surviving handle 1 no longer owns b=10. The latest delete for
					// handle 2 must not hide the earlier delete for handle 1.
					callbackErr = execDML("insert into t values (3, 10, 9) on duplicate key update c = c + 1")
				})
				tk.MustExec("alter table t add unique index idx(b)")
				require.NoError(t, callbackErr)
				require.True(t, ranDML)
				require.True(t, reachedReady)
				require.True(t, checked)
				tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 20 0", "3 10 9"))
				tk.MustExec("admin check table t")
			})
		}
	}
}

func TestAddIndexMergeInsertToDeletedTempIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int default 0, b int default 0)")
	tk.MustExec("insert into t values (5, 5);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		var err error
		switch job.SchemaState {
		case model.StateWriteOnly:
			_, err = tk1.Exec("delete from t where b = 5")
			assert.NoError(t, err)
			_, err := tk1.Exec("set @@tidb_constraint_check_in_place = true;")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t values (5, 8);")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t values (5, 8);")
			assert.Error(t, err)
			_, err = tk1.Exec("set @@tidb_constraint_check_in_place = false;")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t values (5, 8);")
			assert.Error(t, err)
		}
	})

	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("5 8"))
}

func TestAddIndexMergeReplaceDelete(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a int default 0);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	// Don't skip merging temp index, otherwise MockDMLExecutionMerging will not execute.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/skipReorgWorkForTempIndex", "return(false)")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		switch job.SchemaState {
		case model.StateDeleteOnly:
			_, err := tk1.Exec("insert into t values (1, 1);")
			assert.NoError(t, err)
		}
	})

	ddl.MockDMLExecutionMerging = func() {
		_, err := tk1.Exec("replace into t values (2, 1);")
		assert.NoError(t, err)
		_, err = tk1.Exec("delete from t where id = 2;")
		assert.NoError(t, err)
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMerging", "1*return(true)->return(false)"))
	tk.MustExec("alter table t add unique index idx(a);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows())
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMerging"))
}

func TestAddIndexMergeDeleteDifferentHandle(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, c char(10));")
	tk.MustExec("insert into t values (1, 'a');")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	runDML := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() || runDML {
			return
		}
		if job.SnapshotVer == 0 {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			_, err := tk1.Exec("insert into t values (2, 'a');")
			assert.NoError(t, err)
			_, err = tk1.Exec("replace into t values (3, 'a');")
			assert.NoError(t, err)
			runDML = true
		}
	})

	ddl.MockDMLExecution = func() {
		// It is too late to remove the duplicated index value.
		_, err := tk1.Exec("delete from t where id = 1;")
		assert.NoError(t, err)
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
	tk.MustGetErrCode("alter table t add unique index idx(c);", errno.ErrDupEntry)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("3 a"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
}

func TestAddIndexDecodeTempIndexCommonHandle(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id_a bigint, id_b char(20), c char(20), primary key (id_a, id_b));")
	tk.MustExec("insert into t values (1, 'id_1', 'char_1');")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	runDML := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() || runDML {
			return
		}
		if job.SnapshotVer == 0 {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			_, err := tk1.Exec("insert into t values (2, 'id_2', 'char_2');")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t values (3, 'id_3', 'char_3');")
			assert.NoError(t, err)
			runDML = true
		}
	})

	tk.MustExec("alter table t add unique index idx(c);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 id_1 char_1", "2 id_2 char_2", "3 id_3 char_3"))
}

func TestAddIndexInsertIgnoreOnBackfill(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, b int);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	runDML := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() || runDML {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			_, err := tk1.Exec("insert ignore into t values (1, 1);")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert ignore into t values (2, 2);")
			assert.NoError(t, err)
			_, err = tk1.Exec("update t set b = null where id = 1;")
			assert.NoError(t, err)
			runDML = true
		}
	})

	tk.MustExec("alter table t add unique index idx(b);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 <nil>", "2 2"))
}

func TestAddIndexMultipleDelete(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, b int);")
	tk.MustExec("insert into t values (1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (6, 1);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if t.Failed() {
			return
		}
		switch job.SchemaState {
		case model.StateDeleteOnly:
			_, err := tk1.Exec("delete from t where id in (4, 5, 6);")
			assert.NoError(t, err)
		case model.StateWriteOnly:
			_, err := tk1.Exec("delete from t where id in (2, 3);")
			assert.NoError(t, err)
		}
	})

	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("delete from t where id = 1;")
		assert.NoError(t, err)
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)"))
	tk.MustExec("alter table t add unique index idx(b);")
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows())
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDMLExecution"))
}

func TestAddIndexDuplicateAndWriteConflict(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, b int);")
	tk.MustExec("insert into t values (1, 1);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	var runCancel bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if t.Failed() || runCancel {
			return
		}
		switch job.SchemaState {
		case model.StateWriteOnly:
			_, err := tk1.Exec("insert into t values (2, 1);")
			assert.NoError(t, err)
		}
		if job.State == model.JobStateRollingback {
			_, err := tk1.Exec("admin cancel ddl jobs " + strconv.FormatInt(job.ID, 10))
			assert.NoError(t, err)
			runCancel = true
		}
	})

	tk.MustGetErrCode("alter table t add unique index idx(b);", errno.ErrCancelledDDLJob)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 1", "2 1"))
}

func TestAddIndexUpdateUntouchedValues(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, b int, k int);")
	tk.MustExec("insert into t values (1, 1, 1);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")

	var runDML bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if t.Failed() || runDML {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			_, err := tk1.Exec("begin;")
			assert.NoError(t, err)
			_, err = tk1.Exec("update t set k=k+1 where id = 1;")
			assert.NoError(t, err)
			_, err = tk1.Exec("insert into t values (2, 1, 2);")
			// Should not report "invalid temp index value".
			assert.NoError(t, err)
			_, err = tk1.Exec("commit;")
			assert.NoError(t, err)
			runDML = true
		}
	})

	tk.MustGetErrCode("alter table t add unique index idx(b);", errno.ErrDupEntry)
	tk.MustExec("admin check table t;")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 1 2", "2 1 2"))
}

func TestAddUniqueIndexFalsePositiveDuplicate(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t(a bigint DEFAULT '-13202',
        b varchar(221) NOT NULL DEFAULT 'dup',
        unique key exist_idx(b),
        PRIMARY KEY (a));`)
	tk.MustExec("INSERT INTO t VALUES (1,'1'), (2,'dup');")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	ddl.MockDMLExecution = func() {
		_, err := tk1.Exec("replace into `t` values (3, 'dup');")
		assert.NoError(t, err)
	}
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockDMLExecution", "1*return(true)->return(false)")

	tk.MustExec("alter table t add unique index idx(b);")
	tk.MustExec("admin check table t;")
}

func TestAddIndexSkipReorgCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int);")

	skipTableReorg := false
	skipTempIdxReorg := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip", func() {
		skipTableReorg = true
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTempIndexReorgCanSkip", func() {
		skipTempIdxReorg = true
	})
	tk.MustExec("alter table t add index idx1(a);")
	require.True(t, skipTableReorg)
	require.True(t, skipTempIdxReorg)

	skipTableReorg = false
	skipTempIdxReorg = false
	tk.MustExec("insert into t values (1);")
	tk.MustExec("alter table t add index idx2(a);")
	require.False(t, skipTableReorg)
	require.True(t, skipTempIdxReorg)

	skipTableReorg = false
	skipTempIdxReorg = false
	var runDML bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if t.Failed() || runDML {
			return
		}
		switch job.SchemaState {
		case model.StateWriteReorganization:
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			tk2.MustExec("insert into t values (2);")
			runDML = true
		}
	})
	tk.MustExec("alter table t add index idx3(a);")
	require.False(t, skipTableReorg)
	require.False(t, skipTempIdxReorg)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1", "2"))
	tk.MustExec("admin check table t;")
}

func TestAddIndexInsertAfterReorgSkipCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int);")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("insert into t values (1);")
	})
	tk.MustExec("alter table t add index idx(a);")
	tk.MustQuery("select * from t;").Check(testkit.Rows("1"))
	tk.MustExec("admin check table t;")
	err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip")
	require.NoError(t, err)

	tk.MustExec("truncate table t;")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTempIndexReorgCanSkip", func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("insert into t values (2);")
	})
	tk.MustExec("alter table t add index idx2(a);")
	tk.MustQuery("select * from t;").Check(testkit.Rows("2"))
	tk.MustExec("admin check table t;")
}

func TestAddIndexMergeSkippedDeleteHandleReuse(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	originalLitInitialized := ingest.LitInitialized
	ingest.LitInitialized = false
	t.Cleanup(func() { ingest.LitInitialized = originalLitInitialized })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int, v int, primary key(id) clustered)")
	tk.MustExec("insert into t values (1, 10), (2, 10)")
	tkNew := testkit.NewTestKit(t, store)
	tkNew.MustExec("use test")
	tkOld := testkit.NewTestKit(t, store)
	tkOld.MustExec("use test")

	// Drain locking reads as well as executing DML, and report hook errors on the test goroutine.
	execSQL := func(tk *testkit.TestKit, sql string) error {
		rs, err := tk.Exec(sql)
		if rs != nil {
			chk := rs.NewChunk(nil)
			for err == nil {
				err = rs.Next(context.Background(), chk)
				if chk.NumRows() == 0 {
					break
				}
			}
			if closeErr := rs.Close(); err == nil {
				err = closeErr
			}
		}
		return err
	}
	var callbackErr, insertErr error
	var deleted, started, checked, tempSurvived bool
	var tempKey kv.Key
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionAddIndex || callbackErr != nil {
			return
		}
		idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
		if idx == nil || job.SchemaState != model.StateWriteReorganization {
			return
		}
		if idx.BackfillState == model.BackfillStateRunning && !deleted {
			deleted = true
			callbackErr = func() error {
				if job.SnapshotVer != 0 {
					return errors.New("Running deletion must precede the first backfill snapshot")
				}
				// Backfill sees only handle 2, while the temp key records bDelete(1).
				if err := execSQL(tkNew, "delete from t where id = 1"); err != nil {
					return err
				}
				iter, err := store.GetSnapshot(kv.MaxVersion).Iter(tablecodec.GetTableIndexKeyRange(job.TableID, tablecodec.TempIndexPrefix|idx.ID))
				if err != nil {
					return err
				}
				defer iter.Close()
				if !iter.Valid() {
					return errors.New("expected a Running delete marker")
				}
				tempKey = iter.Key().Clone()
				value, err := tablecodec.DecodeTempIndexValue(iter.Value())
				if err != nil {
					return err
				}
				elem := value.Current()
				if !elem.Delete || elem.KeyVer != tablecodec.TempIndexKeyTypeBackfill || !elem.Handle.Equal(kv.IntHandle(1)) {
					return errors.New("expected bDelete for handle 1")
				}
				return nil
			}()
		}
		if idx.BackfillState == model.BackfillStateMerging && !started {
			started = true
			if callbackErr = execSQL(tkOld, "begin pessimistic"); callbackErr == nil {
				callbackErr = execSQL(tkOld, "select * from t")
			}
			if callbackErr != nil {
				_ = execSQL(tkOld, "rollback")
			}
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
		if job.Type != model.ActionAddIndex || !started || checked {
			return
		}
		tbl, err := dom.GetSnapshotMeta(kv.MaxVersion.Ver).GetTable(job.SchemaID, job.TableID)
		if err != nil {
			callbackErr = err
			_ = execSQL(tkOld, "rollback")
			return
		}
		idx := tbl.FindIndexByName("idx")
		if idx == nil || idx.BackfillState != model.BackfillStateInapplicable {
			return
		}
		checked = true
		defer func() { _ = execSQL(tkOld, "rollback") }()
		if callbackErr != nil {
			return
		}
		callbackErr = func() error {
			_, err := store.GetSnapshot(kv.MaxVersion).Get(context.Background(), tempKey)
			tempSurvived = err == nil
			if err != nil && !kv.IsErrNotFound(err) {
				return err
			}
			if err := dom.Reload(); err != nil {
				return err
			}
			// Inapplicable changes only the normal index, so it cannot replace an old bDelete.
			for _, sql := range []string{"delete from t where id = 2", "insert into t values (1, 10)"} {
				if err := execSQL(tkNew, sql); err != nil {
					return err
				}
			}
			version, err := store.CurrentVersion(kv.GlobalTxnScope)
			if err != nil {
				return err
			}
			// INSERT can reuse an older timestamp. Refresh it while retaining the Merging schema.
			if err := execSQL(tkOld, "select * from t for update"); err != nil {
				return err
			}
			if tkOld.Session().GetSessionVars().TxnCtx.GetForUpdateTS() <= version.Ver {
				return errors.New("locking read did not refresh the current-read timestamp")
			}
			insertErr = execSQL(tkOld, "insert into t values (3, 10)")
			return execSQL(tkOld, "commit")
		}()
	})
	tk.MustExec("alter table t add unique index idx(v)")
	require.NoError(t, callbackErr)
	require.True(t, deleted)
	require.True(t, started)
	require.True(t, checked)
	require.ErrorContains(t, insertErr, "Duplicate entry '10' for key 't.idx'")
	require.False(t, tempSurvived, "merge must retire a skipped bDelete")
	tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 10"))
	tk.MustExec("admin check table t")
}

func TestAddIndexStaleTempInsertAfterMerge(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	execSQL := func(tk *testkit.TestKit, sql string) error {
		rs, err := tk.Exec(sql)
		if rs != nil {
			for err == nil {
				chk := rs.NewChunk(nil)
				err = rs.Next(context.Background(), chk)
				if chk.NumRows() == 0 {
					break
				}
			}
			if closeErr := rs.Close(); err == nil {
				err = closeErr
			}
		}
		return err
	}
	for _, insertState := range []model.SchemaState{model.StateWriteOnly, model.StateWriteReorganization} {
		for _, tc := range []struct {
			name         string
			changeOwner  bool
			oldSQL       string
			expectedRows []string
		}{
			{"on-duplicate-new-owner", true, "insert into t values (3, 10, 9) on duplicate key update c = c + 1", []string{"1 20 0", "2 10 1"}},
			{"on-duplicate-free-value", false, "insert into t values (3, 10, 9) on duplicate key update c = c + 1", []string{"1 20 0", "2 30 0", "3 10 9"}},
			{"ignore-free-value", false, "insert ignore into t values (3, 10, 9)", []string{"1 20 0", "2 30 0", "3 10 9"}},
			{"insert-free-value", false, "insert into t values (3, 10, 9)", []string{"1 20 0", "2 30 0", "3 10 9"}},
		} {
			t.Run(insertState.String()+"/"+tc.name, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("drop table if exists t")
				tk.MustExec("create table t(id int primary key, v int, c int)")
				tk.MustExec("insert into t values (2, 30, 0)")
				tkNew := testkit.NewTestKit(t, store)
				tkNew.MustExec("use test")
				tkOld := testkit.NewTestKit(t, store)
				tkOld.MustExec("use test")

				var callbackErr error
				var inserted, started, checked bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
					if job.Type != model.ActionAddIndex || callbackErr != nil {
						return
					}
					idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
					if idx == nil {
						return
					}
					if !inserted && job.SchemaState == insertState &&
						(insertState == model.StateWriteOnly || idx.BackfillState == model.BackfillStateMerging) {
						inserted = true
						callbackErr = execSQL(tkNew, "insert into t values (1, 10, 0)")
					}
					if callbackErr == nil && idx.BackfillState == model.BackfillStateMerging && !started {
						started = true
						if callbackErr = execSQL(tkOld, "begin pessimistic"); callbackErr == nil {
							callbackErr = execSQL(tkOld, "select * from t")
						}
					}
				})
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
					if job.Type != model.ActionAddIndex || !started || checked {
						return
					}
					tbl, err := dom.GetSnapshotMeta(kv.MaxVersion.Ver).GetTable(job.SchemaID, job.TableID)
					if err != nil {
						callbackErr = err
						return
					}
					idx := tbl.FindIndexByName("idx")
					if idx == nil || idx.BackfillState != model.BackfillStateInapplicable {
						return
					}
					checked = true
					defer func() { _ = execSQL(tkOld, "rollback") }()
					if callbackErr != nil {
						return
					}
					callbackErr = func() error {
						iter, err := store.GetSnapshot(kv.MaxVersion).Iter(tablecodec.GetTableIndexKeyRange(job.TableID, tablecodec.TempIndexPrefix|idx.ID))
						if err != nil {
							return err
						}
						defer iter.Close()
						if !iter.Valid() {
							return errors.New("temporary INSERT did not survive merge")
						}
						value, err := tablecodec.DecodeTempIndexValue(iter.Value())
						if err != nil {
							return err
						}
						keyVer := tablecodec.TempIndexKeyTypeMerge
						if insertState == model.StateWriteOnly {
							keyVer = tablecodec.TempIndexKeyTypeDelete
						}
						elem := value.Current()
						if elem.Delete || elem.KeyVer != keyVer {
							return errors.New("expected the original temporary INSERT for handle 1")
						}
						handle, err := tablecodec.DecodeHandleInIndexValue(elem.Value)
						if err != nil {
							return err
						}
						if !handle.Equal(kv.IntHandle(1)) {
							return errors.New("expected the original temporary INSERT for handle 1")
						}
						if err := dom.Reload(); err != nil {
							return err
						}
						// The new schema updates only the normal index, leaving the old INSERT.
						if err := execSQL(tkNew, "update t set v = 20 where id = 1"); err != nil {
							return err
						}
						if tc.changeOwner {
							if err := execSQL(tkNew, "update t set v = 10 where id = 2"); err != nil {
								return err
							}
						}
						version, err := store.CurrentVersion(kv.GlobalTxnScope)
						if err != nil {
							return err
						}
						// Keep the Merging schema while reading the new normal-index contents.
						if err := execSQL(tkOld, "select * from t for update"); err != nil {
							return err
						}
						if tkOld.Session().GetSessionVars().TxnCtx.GetForUpdateTS() <= version.Ver {
							return errors.New("locking read did not refresh the current-read timestamp")
						}
						if err := execSQL(tkOld, tc.oldSQL); err != nil {
							return err
						}
						return execSQL(tkOld, "commit")
					}()
				})
				tk.MustExec("alter table t add unique index idx(v)")
				require.NoError(t, callbackErr)
				require.True(t, inserted)
				require.True(t, started)
				require.True(t, checked)
				tk.MustQuery("select * from t order by id").Check(testkit.Rows(tc.expectedRows...))
				tk.MustExec("admin check table t")
			})
		}
	}
}

func TestAddIndexDeleteOnlyReinsertAfterWriteOnlyDelete(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	execSQL := func(tk *testkit.TestKit, sql string) error {
		rs, err := tk.Exec(sql)
		if rs != nil {
			if closeErr := rs.Close(); err == nil {
				err = closeErr
			}
		}
		return err
	}

	runRace := func(
		t *testing.T,
		addIndexSQL, writeOnlySQL, deleteOnlySQL string,
		expectErrCode int,
		onWriteReorg func(job *model.Job, tkX *testkit.TestKit) error,
	) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tkX := testkit.NewTestKit(t, store)
		tkX.MustExec("use test")
		tkY := testkit.NewTestKit(t, store)
		tkY.MustExec("use test")

		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(a int primary key, b int)")
		tk.MustExec("insert into t values (1, 1), (2, 2)")

		var (
			mu          sync.Mutex
			callbackErr error
			raced       bool
			tkYOpen     bool
		)
		recordErr := func(err error) {
			if err == nil {
				return
			}
			mu.Lock()
			if callbackErr == nil {
				callbackErr = err
			}
			mu.Unlock()
		}
		rollbackY := func() {
			if tkYOpen {
				_ = execSQL(tkY, "rollback")
				tkYOpen = false
			}
		}

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
			if job.SchemaState == model.StateDeleteOnly && !raced {
				if err := execSQL(tkY, "begin pessimistic"); err != nil {
					recordErr(err)
					return
				}
				tkYOpen = true
				if err := execSQL(tkY, "select * from t"); err != nil {
					rollbackY()
					recordErr(err)
				}
				return
			}
			if job.SchemaState == model.StateWriteReorganization && onWriteReorg != nil {
				recordErr(onWriteReorg(job, tkX))
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
			if job.SchemaState == model.StateWriteOnly && !raced {
				raced = true
				defer rollbackY()
				if err := dom.Reload(); err != nil {
					recordErr(err)
					return
				}
				if err := execSQL(tkX, writeOnlySQL); err != nil {
					recordErr(err)
					return
				}
				if err := execSQL(tkY, deleteOnlySQL); err != nil {
					recordErr(err)
					return
				}
				if err := execSQL(tkY, "commit"); err != nil {
					recordErr(err)
					return
				}
				tkYOpen = false
			}
		})

		if expectErrCode == 0 {
			tk.MustExec(addIndexSQL)
		} else {
			tk.MustGetErrCode(addIndexSQL, expectErrCode)
		}
		mu.Lock()
		err := callbackErr
		mu.Unlock()
		require.NoError(t, err)
		require.True(t, raced)
		return tk
	}

	const (
		writeOnlyDelete = "delete from t where a = 1"
		deleteOnlyIns   = "insert into t values (1, 1)"
		writeOnlyUpdate = "update t set b = 9 where a = 1"
		deleteOnlyUpd   = "update t set b = 1 where a = 1"
	)

	t.Run("non-unique-delete-insert", func(t *testing.T) {
		tk := runRace(t, "alter table t add index idx(b)", writeOnlyDelete, deleteOnlyIns, 0, nil)
		tk.MustQuery("select b from t use index (idx) order by b").Check(testkit.Rows("1", "2"))
		tk.MustExec("admin check table t")
	})
	t.Run("unique-delete-insert", func(t *testing.T) {
		tk := runRace(t, "alter table t add unique index idx(b)", writeOnlyDelete, deleteOnlyIns, 0, nil)
		tk.MustQuery("select b from t use index (idx) order by b").Check(testkit.Rows("1", "2"))
		tk.MustExec("admin check table t")
	})
	t.Run("non-unique-update-update", func(t *testing.T) {
		tk := runRace(t, "alter table t add index idx(b)", writeOnlyUpdate, deleteOnlyUpd, 0, nil)
		tk.MustQuery("select b from t use index (idx) order by b").Check(testkit.Rows("1", "2"))
		tk.MustExec("admin check table t")
	})
	t.Run("unique-update-update", func(t *testing.T) {
		tk := runRace(t, "alter table t add unique index idx(b)", writeOnlyUpdate, deleteOnlyUpd, 0, nil)
		tk.MustQuery("select b from t use index (idx) order by b").Check(testkit.Rows("1", "2"))
		tk.MustExec("admin check table t")
	})
	t.Run("unique-concurrent-dup-insert", func(t *testing.T) {
		var insertedDup atomic.Bool
		tk := runRace(t, "alter table t add unique index idx(b)", writeOnlyDelete, deleteOnlyIns, errno.ErrDupEntry, func(job *model.Job, tkX *testkit.TestKit) error {
			if insertedDup.Load() {
				return nil
			}
			idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
			if idx != nil && idx.BackfillState == model.BackfillStateRunning && job.SnapshotVer != 0 {
				insertedDup.Store(true)
				return execSQL(tkX, "insert into t values (3, 1)")
			}
			return nil
		})
		require.True(t, insertedDup.Load())
		tk.MustExec("admin check table t")
	})
	for _, tc := range []struct {
		name         string
		deleteState  model.SchemaState
		deleteSQL    string
		reinsert     bool
		oldSQL       string
		commitOld    bool
		expectedRows []string
	}{
		{"delete-only-tombstone-after-merge", model.StateDeleteOnly, "delete from t where a = 1", true, "insert into t values (3, 1)", false, []string{"1 1", "2 2"}},
		{"write-only-tombstone-after-merge", model.StateWriteOnly, "delete from t where a = 1", true, "insert into t values (3, 1)", false, []string{"1 1", "2 2"}},
		{"delete-only-update-frees-value", model.StateDeleteOnly, "update t set b = 9 where a = 1", false, "insert into t values (3, 1)", true, []string{"1 9", "2 2", "3 1"}},
		{"delete-only-tombstone-insert-ignore", model.StateDeleteOnly, "delete from t where a = 1", true, "insert ignore into t values (3, 1)", true, []string{"1 1", "2 2"}},
		{"delete-only-tombstone-on-duplicate-update", model.StateDeleteOnly, "delete from t where a = 1", true, "insert into t values (3, 1) on duplicate key update b = 3", true, []string{"1 3", "2 2"}},
		{"delete-only-tombstone-replace", model.StateDeleteOnly, "delete from t where a = 1", true, "replace into t values (3, 1)", true, []string{"2 2", "3 1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t(a int primary key, b int)")
			tk.MustExec("insert into t values (1, 1), (2, 2)")
			tkNew := testkit.NewTestKit(t, store)
			tkNew.MustExec("use test")
			tkOld := testkit.NewTestKit(t, store)
			tkOld.MustExec("use test")

			var callbackErr, insertErr error
			var deleted, started, checked bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
				if job.Type != model.ActionAddIndex || callbackErr != nil {
					return
				}
				if job.SchemaState == tc.deleteState && !deleted {
					deleted = true
					callbackErr = execSQL(tkNew, tc.deleteSQL)
					return
				}
				idx := testutil.FindIdxInfo(dom, "test", "t", "idx")
				if idx == nil || idx.BackfillState != model.BackfillStateMerging || started {
					return
				}
				// Keep the Merging schema until the next schema has stopped double-writing.
				started = true
				if callbackErr = execSQL(tkOld, "begin pessimistic"); callbackErr == nil {
					callbackErr = execSQL(tkOld, "select * from t")
				}
				if callbackErr != nil {
					_ = execSQL(tkOld, "rollback")
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
				if job.Type != model.ActionAddIndex || !started || checked {
					return
				}
				tbl, err := dom.GetSnapshotMeta(kv.MaxVersion.Ver).GetTable(job.SchemaID, job.TableID)
				if err != nil {
					callbackErr = err
					_ = execSQL(tkOld, "rollback")
					return
				}
				idx := tbl.FindIndexByName("idx")
				if idx == nil || idx.BackfillState != model.BackfillStateInapplicable {
					return
				}
				checked = true
				defer func() { _ = execSQL(tkOld, "rollback") }()
				if callbackErr != nil {
					return
				}
				callbackErr = func() error {
					// Merge ignores pre-reorg deletes but leaves their temporary tombstones.
					iter, err := store.GetSnapshot(kv.MaxVersion).Iter(tablecodec.GetTableIndexKeyRange(job.TableID, tablecodec.TempIndexPrefix|idx.ID))
					if err != nil {
						return err
					}
					defer iter.Close()
					if !iter.Valid() {
						return errors.New("pre-reorg tombstone did not survive merge")
					}
					value, err := tablecodec.DecodeTempIndexValue(iter.Value())
					if err != nil {
						return err
					}
					elem := value.Current()
					if !elem.Delete || elem.KeyVer != tablecodec.TempIndexKeyTypeDelete || !elem.Handle.Equal(kv.IntHandle(1)) {
						return errors.New("expected a pre-reorg delete tombstone for handle 1")
					}
					if err := dom.Reload(); err != nil {
						return err
					}
					if tc.reinsert {
						// The new schema writes only the normal index, leaving the old d tombstone.
						if err := execSQL(tkNew, "insert into t values (1, 1)"); err != nil {
							return err
						}
					}
					insertErr = execSQL(tkOld, tc.oldSQL)
					if insertErr == nil && tc.commitOld {
						return execSQL(tkOld, "commit")
					}
					return nil
				}()
			})
			tk.MustExec("alter table t add unique index idx(b)")
			require.NoError(t, callbackErr)
			require.True(t, deleted)
			require.True(t, started)
			require.True(t, checked)
			if tc.reinsert {
				if !tc.commitOld {
					require.ErrorContains(t, insertErr, "Duplicate entry '1' for key 't.idx'")
				} else {
					require.NoError(t, insertErr)
				}
			} else {
				require.NoError(t, insertErr)
			}
			tk.MustQuery("select * from t order by a").Check(testkit.Rows(tc.expectedRows...))
			tk.MustExec("admin check table t")
		})
	}
	t.Run("mdl-off-write-only-insert-on-empty-table", func(t *testing.T) {
		if kerneltype.IsNextGen() {
			t.Skip("setting tidb_enable_metadata_lock is not supported in next-gen")
		}
		restoreCfg := config.RestoreFunc()
		defer restoreCfg()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.TiKVClient.AsyncCommit.SafeWindow = time.Second
		})

		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tkX := testkit.NewTestKit(t, store)
		tkX.MustExec("use test")
		tkX.MustExec("set @@tidb_enable_async_commit = 1")
		tkX.MustExec("set @@tidb_enable_1pc = 1")
		tk.MustExec("set @@global.tidb_enable_metadata_lock = 0")
		defer tk.MustExec("set @@global.tidb_enable_metadata_lock = 1")

		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(a int primary key, b int)")
		tblID, err := strconv.ParseInt(
			tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'").Rows()[0][0].(string),
			10, 64,
		)
		require.NoError(t, err)

		var (
			mu                sync.Mutex
			callbackErr       error
			started           atomic.Bool
			commitStarted     atomic.Bool
			released          atomic.Bool
			skipped           atomic.Bool
			schemaCheckedOnce sync.Once
			schemaChecked     = make(chan struct{})
			commitDone        = make(chan error, 1)
		)
		setErr := func(err error) {
			if err == nil {
				return
			}
			mu.Lock()
			if callbackErr == nil {
				callbackErr = err
			}
			mu.Unlock()
		}
		defer func() {
			_ = failpoint.Disable("tikvclient/beforePrewrite")
			if commitStarted.Load() && !released.Load() {
				select {
				case <-commitDone:
				case <-time.After(10 * time.Second):
				}
			}
		}()
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip", func() {
			skipped.Store(true)
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/afterSchemaCheckSucc", func(tableIDs []int64) {
			if commitStarted.Load() && slices.Contains(tableIDs, tblID) {
				schemaCheckedOnce.Do(func() {
					close(schemaChecked)
				})
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
			if job.SchemaState != model.StateWriteOnly || started.Swap(true) {
				return
			}
			if err := dom.Reload(); err != nil {
				setErr(err)
				return
			}
			if err := execSQL(tkX, "begin"); err != nil {
				setErr(err)
				return
			}
			if err := execSQL(tkX, "insert into t values (1, 1)"); err != nil {
				setErr(err)
				return
			}
			if err := failpoint.Enable("tikvclient/beforePrewrite", "pause"); err != nil {
				setErr(err)
				return
			}
			commitStarted.Store(true)
			go func() {
				commitDone <- execSQL(tkX, "commit")
			}()
			select {
			case <-schemaChecked:
			case <-time.After(10 * time.Second):
				setErr(errors.New("timed out waiting for WriteOnly commit schema check"))
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDelayForAsyncCommitInSkipCheck", func() {
			if released.Swap(true) {
				return
			}
			// Release and finish the in-flight WriteOnly commit only after the first
			// empty-table probe has returned empty, so the second probe after
			// delayForAsyncCommit() is required to observe the row.
			if err := failpoint.Disable("tikvclient/beforePrewrite"); err != nil {
				setErr(err)
				return
			}
			select {
			case err := <-commitDone:
				setErr(err)
			case <-time.After(10 * time.Second):
				setErr(errors.New("timed out waiting for WriteOnly commit"))
			}
		})
		tk.MustExec("alter table t add index idx(b)")
		mu.Lock()
		err = callbackErr
		mu.Unlock()
		require.NoError(t, err)
		require.True(t, commitStarted.Load())
		require.True(t, released.Load())
		require.False(t, skipped.Load())
		tk.MustQuery("select b from t use index (idx)").Check(testkit.Rows("1"))
		tk.MustExec("admin check table t")
	})
}
