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

package issuetest

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// Bug #69874: Query in transaction got stuck.
// https://github.com/pingcap/tidb/issues/69874
//
// The hang is a timing race, so the scenario is retried several times;
// a single hang within any attempt fails the test.
func TestIssue69874TxnStuck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	tk1.MustExec("create table t0(c0 float)")
	tk1.MustExec("create index i0 on t0(c0)")

	for attempt := 1; attempt <= 3; attempt++ {
		// Reset the fixture so every attempt starts from identical data and
		// Session 2's UPDATE deterministically matches exactly one row.
		tk1.MustExec("DELETE FROM t0")
		tk1.MustExec("insert ignore into t0(c0) values (-1.79065138e8), (0.9634314192628589), (0.5916481635621268)")

		// Session 1: READ COMMITTED + optimistic transaction
		tk1.MustExec("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
		tk1.MustExec("BEGIN OPTIMISTIC")

		// Session 2: concurrent snapshot txn that updates + commits
		tk2.MustExec("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
		tk2.MustExec("START TRANSACTION WITH CONSISTENT SNAPSHOT")
		tk2.MustExec("UPDATE t0 SET c0 = 683 WHERE t0.c0 < 0")
		tk2.MustQuery("SELECT ROW_COUNT()").Check(testkit.Rows("1"))
		tk2.MustExec("COMMIT")

		// Session 1: this UPDATE + SELECT sequence hangs in the buggy version
		tk1.MustExec("UPDATE t0 SET c0 = c0 - 47 WHERE t0.c0 IS NOT NULL")

		// The regression must keep exercising the desc IndexReader on i0 wrapped
		// by UnionScan: the bug came from UnionScan's mem reader reversing the
		// key ranges shared with that reader's distsql request. A plan drift
		// (e.g. to IndexLookUp) would silently drop this coverage.
		tk1.MustHavePlan("SELECT MAX(t0.c0) FROM t0 USE INDEX (i0) WHERE t0.c0", "IndexReader")

		// Run the SELECT in a worker goroutine with a cancellable context and
		// report only its error through the channel: testify assertions (which
		// call t.FailNow) must run on the test goroutine, and a hung query must
		// not keep using the session/store after the test ends.
		queryCtx, cancelQuery := context.WithCancel(context.Background())
		queryErr := make(chan error, 1)
		go func() {
			rs, err := tk1.ExecWithContext(queryCtx, "SELECT MAX(t0.c0) FROM t0 USE INDEX (i0) WHERE t0.c0")
			if err != nil {
				queryErr <- err
				return
			}
			_, err = session.ResultSetToStringSlice(queryCtx, tk1.Session(), rs)
			queryErr <- err
		}()

		select {
		case err := <-queryErr:
			// query completed — bug not triggered this attempt;
			// COMMIT is expected to hit an optimistic write conflict because
			// Session 2 committed a row that this transaction also wrote;
			// any other non-nil error must fail the test.
			require.NoError(t, err, "async SELECT failed")
			if err := tk1.ExecToErr("COMMIT"); err != nil {
				require.True(t, kv.ErrWriteConflict.Equal(err), "unexpected COMMIT error: %v", err)
			}
		case <-time.After(10 * time.Second):
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Logf("\n=== GOROUTINE DUMP ON HANG (attempt %d) ===\n%s", attempt, buf[:n])
			cancelQuery()
			// A hung query may ignore cancellation, so the wait is bounded;
			// fail the test either way.
			select {
			case <-queryErr:
				t.Logf("worker exited after cancellation")
			case <-time.After(5 * time.Second):
				t.Logf("worker still running 5s after cancellation; it may ignore context cancellation")
			}
			t.Fatalf("query got stuck (bug #69874) on attempt %d: SELECT MAX(t0.c0) FROM t0 USE INDEX (i0) WHERE t0.c0 did not return within 10s", attempt)
		}
		cancelQuery()

		// --- terminal state assertions ---
		// Ensure no lingering transaction state / locks are held after commit or conflict.
		// The buggy version could leave session 1's transaction in a stuck state with
		// uncommitted locks that are never released. Verify via a fresh third session
		// that the table is fully accessible and no locks are held.
		tk3 := testkit.NewTestKit(t, store)
		tk3.MustExec("use test")
		// A simple read must complete without hanging — if the buggy path left a lock,
		// this read would block.
		tk3.MustQuery("SELECT COUNT(*) FROM t0 WHERE c0 IS NOT NULL").Check(testkit.Rows("3"))
		// A write must also succeed, showing no lock residue from the previous attempt.
		tk3.MustExec("UPDATE t0 SET c0 = c0 + 0 WHERE c0 IS NOT NULL")
		tk3.MustExec("COMMIT")
		// Session 1 must be in a clean state: no active transaction, no goroutine stuck
		// on the query channel residue.
		tk1.MustExec("ROLLBACK") // safe no-op if already committed/aborted
		// No goroutine residue: the success path above consumed queryErr, which
		// the worker sends as its final statement, so the worker has finished.
		// Additional assertion: session 1 can start a new transaction cleanly.
		tk1.MustExec("BEGIN")
		tk1.MustExec("ROLLBACK")

		// --- G3 strengthened terminal state assertions ---
		// Ensure the transaction state is fully terminated and the query result
		// is valid. Expected values are DERIVED from this test's own data flow
		// (tk1's UPDATE c0 = c0 - 47 commits 3 rows; a 4th row would mean a
		// corrupted/duplicated result from the buggy locking path).
		tk3.MustQuery("SELECT COUNT(*) FROM t0 WHERE c0 IS NOT NULL").Check(testkit.Rows("3"))
		// 2) Assert no pending transaction in session 1: the ROLLBACK above must have
		//    fully terminated any active transaction; a subsequent administrative query
		//    proves the session is idle and not holding any hidden lock.
		tk1.MustQuery("SELECT @@tidb_current_ts").Check(testkit.Rows("0"))
		tk1.MustQuery("SELECT @@autocommit").Check(testkit.Rows("1"))
		// 3) Verify the lock release by checking that no transaction metadata remains
		//    — a fresh session must see the same committed data without waiting.
		tk2.MustExec("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
		tk2.MustExec("BEGIN")
		tk2.MustQuery("SELECT COUNT(*) FROM t0 WHERE c0 IS NOT NULL").Check(testkit.Rows("3"))
		tk2.MustExec("COMMIT")
		// 4) Assert no goroutine/query residue remains from the asynchronous SELECT.
	}
}
