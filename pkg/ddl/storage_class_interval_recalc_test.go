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

package ddl_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

const storageClassIntervalTable = `CREATE TABLE t (id INT, dt DATE)
ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (
	PARTITION p202310 VALUES LESS THAN ('2023-10-01'),
	PARTITION p202311 VALUES LESS THAN ('2023-11-01'),
	PARTITION p202312 VALUES LESS THAN ('2023-12-01'),
	PARTITION pmax VALUES LESS THAN (MAXVALUE))`

func storageClassPartitionTiers(t *testing.T, tk *testkit.TestKit, table string) map[string]string {
	tiers := make(map[string]string)
	for _, def := range external.GetTableByName(t, tk, "test", table).Meta().Partition.Definitions {
		tiers[def.Name.L] = def.StorageClassTier
	}
	return tiers
}

func mockStorageClassIntervalNow(t *testing.T) *atomic.Pointer[time.Time] {
	var now atomic.Pointer[time.Time]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalNow", func(current *time.Time) {
		if mocked := now.Load(); mocked != nil {
			*current = *mocked
		}
	})
	return &now
}

func setMockStorageClassIntervalNow(now *atomic.Pointer[time.Time], s string) {
	tm, err := time.Parse(time.DateTime, s)
	if err != nil {
		panic(err)
	}
	now.Store(&tm)
}

func TestStorageClassIntervalSelector(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	now := mockStorageClassIntervalNow(t)
	setMockStorageClassIntervalNow(now, "2026-10-31 18:00:00")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	// The DDL owner's recalculation would otherwise move partitions under the test.
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = 0")

	tk.MustExec(storageClassIntervalTable)
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "STANDARD", "p202312": "STANDARD", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))

	// ADD PARTITION evaluates new partitions at the current time.
	setMockStorageClassIntervalNow(now, "2026-12-01 00:00:00")
	tk.MustExec("ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))")
	tiers := storageClassPartitionTiers(t, tk, "t")
	require.Equal(t, "STANDARD", tiers["p202401"])
	require.Equal(t, "STANDARD", tiers["p202311"], "existing partitions keep their tier until recalculated")

	// ALTER evaluates the whole table at the current time.
	tk.MustExec(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "IA", "p202312": "IA", "p202401": "STANDARD", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))

	tk.MustExec(`CREATE TABLE days (dt DATE) PARTITION BY RANGE (TO_DAYS(dt)) (
	PARTITION p0 VALUES LESS THAN (TO_DAYS('2023-11-01')), PARTITION p1 VALUES LESS THAN (TO_DAYS('2023-12-02')))`)
	tk.MustExec(`ALTER TABLE days ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	require.Equal(t, map[string]string{"p0": "IA", "p1": "STANDARD"}, storageClassPartitionTiers(t, tk, "days"))

	// UNIX_TIMESTAMP boundaries are fixed in the session time zone at CREATE time
	// and compared with the less_than time as absolute seconds.
	tk.MustExec("SET time_zone = '+00:00'")
	tk.MustExec(`CREATE TABLE seconds (ts TIMESTAMP) PARTITION BY RANGE (UNIX_TIMESTAMP(ts)) (
	PARTITION p0 VALUES LESS THAN (UNIX_TIMESTAMP('2023-12-01 00:00:00')), PARTITION p1 VALUES LESS THAN (UNIX_TIMESTAMP('2023-12-01 00:00:01')))`)
	tk.MustExec(`ALTER TABLE seconds ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 36 MONTH"}}'`)
	require.Equal(t, map[string]string{"p0": "IA", "p1": "STANDARD"}, storageClassPartitionTiers(t, tk, "seconds"))

	tk.MustExec("CREATE TABLE ints (id INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10))")
	tk.MustExec("CREATE TABLE strs (s VARCHAR(10)) PARTITION BY RANGE COLUMNS (s) (PARTITION p0 VALUES LESS THAN ('2023-01-01'))")
	tk.MustExec("CREATE TABLE plain (dt DATE)")
	invalid := []struct {
		table, storageClass, msg string
	}{
		{"t", `{"tier": "STANDARD", "less_than": "INTERVAL 3 YEAR"}`, "only supports tier 'IA'"},
		{"t", `{"tier": "IA", "less_than": "INTERVAL 3 YEAR", "transitions": [{"tier": "IA", "after_days": 1}]}`, "transition"},
		{"t", `{"tier": "IA", "less_than": "INTERVAL 3 HOUR"}`, "invalid 'less_than' interval"},
		{"t", `{"tier": "IA", "less_than": "INTERVAL 0 DAY"}`, "invalid 'less_than' interval"},
		{"t", `{"tier": "IA", "less_than": "INTERVAL 1 DAY + INTERVAL 1 DAY"}`, "invalid 'less_than' interval"},
		{"t", `{"tier": "IA", "less_than": "INTERVAL @n DAY"}`, "invalid 'less_than' interval"},
		{"ints", `{"tier": "IA", "less_than": "INTERVAL 3 YEAR"}`, "only supports RANGE COLUMNS"},
		{"strs", `{"tier": "IA", "less_than": "INTERVAL 3 YEAR"}`, "only supports RANGE COLUMNS"},
	}
	tiersBefore := storageClassPartitionTiers(t, tk, "t")
	for _, c := range invalid {
		err := tk.ExecToErr("ALTER TABLE " + c.table + ` ENGINE_ATTRIBUTE = '{"storage_class": ` + c.storageClass + `}'`)
		require.Error(t, err, c.storageClass)
		require.ErrorContains(t, err, c.msg, c.storageClass)
	}
	require.Equal(t, tiersBefore, storageClassPartitionTiers(t, tk, "t"))
	// A nonpartitioned table ignores partition selectors, so SHOW CREATE TABLE
	// after REMOVE PARTITIONING can be replayed.
	tk.MustExec(`ALTER TABLE plain ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	tk.MustExec(`CREATE TABLE nonpartitioned (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	tk.MustExec(`ALTER TABLE days ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "739215"}}'`)

	// ALTER TABLE ... PARTITION BY checks the rules against the new key: an
	// interval cannot move to a string key, and a rule a nonpartitioned table
	// ignored cannot take effect unchecked.
	tk.MustExec(`CREATE TABLE t_ds (dt DATE, ds VARCHAR(20)) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE t_ds PARTITION BY RANGE COLUMNS (ds) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`),
		"interval only supports")
	tk.MustExec(`CREATE TABLE plain_std (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "STANDARD", "less_than": "INTERVAL 1 YEAR"}}'`)
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE plain_std PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`),
		"only supports tier 'IA'")
	// The rules can change after the SQL node checked them for the new key, so
	// the owner checks them again: here an ALTER that sets an interval rule runs
	// first while PARTITION BY onto a string key waits behind it.
	tk.MustExec(`CREATE TABLE t_race (dt DATE, ds VARCHAR(20)) PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	releaseAlter := make(chan struct{})
	var releaseAlterOnce sync.Once
	release := func() { releaseAlterOnce.Do(func() { close(releaseAlter) }) }
	// Release the blocked DDL worker even if an assertion below fails.
	t.Cleanup(release)
	var alterBlocked atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionModifyEngineAttribute && job.TableName == "t_race" && alterBlocked.CompareAndSwap(false, true) {
			<-releaseAlter
		}
	})
	tkAlter, tkRepartition := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	tkAlter.MustExec("USE test")
	tkRepartition.MustExec("USE test")
	alterErr, repartitionErr := make(chan error, 1), make(chan error, 1)
	go func() {
		alterErr <- tkAlter.ExecToErr(`ALTER TABLE t_race ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	}()
	require.Eventually(t, alterBlocked.Load, 10*time.Second, time.Millisecond)
	go func() {
		repartitionErr <- tkRepartition.ExecToErr(`ALTER TABLE t_race PARTITION BY RANGE COLUMNS (ds) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	}()
	require.Eventually(t, func() bool {
		return tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Rows()[0][0] == "2"
	}, 10*time.Second, 10*time.Millisecond)
	release()
	require.NoError(t, <-alterErr)
	require.ErrorContains(t, <-repartitionErr, "interval only supports")
	// An out-of-range interval is rejected even when no partition reaches it.
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": [{"tier": "STANDARD", "names_in": ["p202310", "p202311", "p202312", "p202401", "pmax"]}, {"tier": "IA", "less_than": "INTERVAL 400 YEAR"}]}'`),
		"out of range")

	// CREATE TABLE ... LIKE copies the interval rule.
	tk.MustExec("CREATE TABLE t_like LIKE t")
	require.Equal(t, tiersBefore["p202310"], storageClassPartitionTiers(t, tk, "t_like")["p202310"])

	// While a TiDB node does not support interval selectors, new interval rules
	// are rejected and literal rules are not.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"new\":{\"storage_class_interval\":true},\"old\":{}}`)")
	const notUpgraded = "some TiDB nodes do not support storage class interval selectors"
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 2 YEAR"}}'`), notUpgraded)
	require.ErrorContains(t, tk.ExecToErr(`CREATE TABLE mixed (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2023-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`), notUpgraded)
	tk.MustExec(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "2023-10-01"}}'`)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo")
	// PARTITION BY onto a key that activates a stored interval rule is gated too.
	tk.MustExec(`CREATE TABLE plain_interval (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"new\":{\"storage_class_interval\":true},\"old\":{}}`)")
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE plain_interval PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`), notUpgraded)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo")
	tk.MustExec(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 2 YEAR"}}'`)

	// A job an older SQL node submits skips admission; the owner repeats the
	// check. Here the node set changes after admission passed.
	var enableErr atomic.Pointer[error]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionModifyEngineAttribute {
			// This runs on a DDL worker, which must not call FailNow.
			if err := failpoint.Enable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
				"return(`{\"new\":{\"storage_class_interval\":true},\"old\":{}}`)"); err != nil {
				enableErr.Store(&err)
			}
		}
	})
	require.ErrorContains(t, tk.ExecToErr(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 1 YEAR"}}'`), notUpgraded)
	require.Nil(t, enableErr.Load())
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo"))
	require.Contains(t, external.GetTableByName(t, tk, "test", "t").Meta().EngineAttribute, "INTERVAL 2 YEAR")
}

func TestStorageClassIntervalRecalcPeriodVariable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("24h0m0s"))
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = '0s'")
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("0s"))
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = '1m'")
	tk.MustQuery("SHOW WARNINGS").CheckContain("Truncated incorrect tidb_storage_class_interval_recalc_period")
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("10m0s"))
	require.Equal(t, 10*time.Minute, time.Duration(vardef.StorageClassIntervalRecalcPeriod.Load()))
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = '400h'")
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("400h0m0s"))
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = '9000h'")
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("8760h0m0s"))
	tk.MustGetErrCode("SET SESSION tidb_storage_class_interval_recalc_period = '1h'", 1229)
	tk.MustGetErrCode("SET GLOBAL tidb_storage_class_interval_recalc_period = 'abc'", 1232)
	tk.MustGetErrCode("SET GLOBAL tidb_storage_class_interval_recalc_period = '-1h'", 1231)
	tk.MustQuery("SELECT @@global.tidb_storage_class_interval_recalc_period").Check(testkit.Rows("8760h0m0s"))
	require.Equal(t, 8760*time.Hour, time.Duration(vardef.StorageClassIntervalRecalcPeriod.Load()))
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = DEFAULT")
	require.Equal(t, vardef.DefTiDBStorageClassIntervalRecalcPeriod, time.Duration(vardef.StorageClassIntervalRecalcPeriod.Load()))
}

// storageClassIntervalRecalcHooks drives the DDL owner's recalculation loop:
// checks run every 10ms, and the period defaults to 1ms so each check runs a
// round. They must be enabled before the store starts, as the owner reads the
// check interval when its loop starts.
type storageClassIntervalRecalcHooks struct {
	now       *atomic.Pointer[time.Time]
	ticks     atomic.Int64
	period    atomic.Int64
	submitted atomic.Int64
	rounds    chan struct{}
	// beforeSubmit runs once, before the next job is submitted.
	beforeSubmit atomic.Pointer[func()]
}

func enableStorageClassIntervalRecalcHooks(t *testing.T) *storageClassIntervalRecalcHooks {
	h := &storageClassIntervalRecalcHooks{now: mockStorageClassIntervalNow(t), rounds: make(chan struct{}, 100000)}
	setMockStorageClassIntervalNow(h.now, "2026-10-31 18:00:00")
	h.period.Store(int64(time.Millisecond))
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalRecalcCheckInterval", func(interval *time.Duration) {
		h.ticks.Add(1)
		*interval = 10 * time.Millisecond
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalRecalcPeriod", func(p *time.Duration) {
		if overridden := time.Duration(h.period.Load()); overridden >= 0 {
			*p = overridden
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterStorageClassIntervalRecalcRound", func() {
		h.rounds <- struct{}{}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeStorageClassIntervalRecalcSubmit", func(int64) {
		h.submitted.Add(1)
		if fn := h.beforeSubmit.Swap(nil); fn != nil {
			(*fn)()
		}
	})
	return h
}

// waitFreshRounds waits for n rounds that start after the call.
func (h *storageClassIntervalRecalcHooks) waitFreshRounds(t *testing.T, n int) {
	for len(h.rounds) > 0 {
		<-h.rounds
	}
	// A round may be in progress; it does not count.
	n++
	for range n {
		select {
		case <-h.rounds:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "storage class interval recalculation round did not run")
		}
	}
}

// waitTicks waits for n checks of the period. A round in progress when it is
// called has finished when it returns.
func (h *storageClassIntervalRecalcHooks) waitTicks(t *testing.T, n int64) {
	ticksBefore := h.ticks.Load()
	require.Eventually(t, func() bool { return h.ticks.Load() >= ticksBefore+n }, 10*time.Second, time.Millisecond)
}

// waitTicksWithoutRounds waits for several checks of the period and requires
// that none of them started a round.
func (h *storageClassIntervalRecalcHooks) waitTicksWithoutRounds(t *testing.T) {
	h.waitTicks(t, 1)
	for len(h.rounds) > 0 {
		<-h.rounds
	}
	submittedBefore := h.submitted.Load()
	h.waitTicks(t, 5)
	require.Empty(t, h.rounds)
	require.Equal(t, submittedBefore, h.submitted.Load())
}

func waitStorageClassJobsDone(t *testing.T, tk *testkit.TestKit) {
	require.Eventually(t, func() bool {
		return tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Rows()[0][0] == "0"
	}, 10*time.Second, 10*time.Millisecond)
}

// storageClassTransitionCount counts staged TiKV transitions, which exist only
// in the next-gen kernel.
func storageClassTransitionCount(t *testing.T, tk *testkit.TestKit) int {
	if !kerneltype.IsNextGen() {
		return 0
	}
	count, err := strconv.Atoi(tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_storage_class_transition_history").Rows()[0][0].(string))
	require.NoError(t, err)
	return count
}

func TestStorageClassIntervalRecalc(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)

	// Nothing crossed the less_than time, so nothing is submitted.
	h.waitFreshRounds(t, 2)
	require.Zero(t, h.submitted.Load())
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])

	// p202311 crosses the less_than time at 2026-11-01 UTC.
	transitionsBefore := storageClassTransitionCount(t, tk)
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "IA", "p202312": "STANDARD", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))
	if kerneltype.IsNextGen() {
		require.NotEqual(t, transitionsBefore, storageClassTransitionCount(t, tk), "the job must stage a TiKV transition")
	}
	// The job has its own type and no query, so an older owner cancels it and
	// BR incremental restore does not replay it.
	tk.MustQuery("SELECT job_type, query FROM information_schema.ddl_jobs WHERE table_name = 't' ORDER BY job_id DESC LIMIT 1").
		Check(testkit.Rows("recalculate storage class interval "))

	// The clock moves backwards: partitions would leave IA, so nothing is submitted.
	h.submitted.Store(0)
	setMockStorageClassIntervalNow(h.now, "2026-01-01 00:00:00")
	h.waitFreshRounds(t, 3)
	require.Zero(t, h.submitted.Load())
	require.Equal(t, "IA", storageClassPartitionTiers(t, tk, "t")["p202311"])

	// While DDL execution is blocked, later rounds skip the table that already
	// has a pending job, so only one job is queued for it.
	releaseJobs := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseJobs) }) }
	// Release the blocked DDL workers even if an assertion below fails.
	t.Cleanup(release)
	// beforeJobStep runs before each DDL job step; later steps of the test
	// replace it.
	var beforeJobStep atomic.Pointer[func(*model.Job)]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if fn := beforeJobStep.Load(); fn != nil {
			(*fn)(job)
		}
	})
	blockJobs := func(*model.Job) { <-releaseJobs }
	beforeJobStep.Store(&blockJobs)
	h.submitted.Store(0)
	schemaVerBefore := dom.InfoSchema().SchemaMetaVersion()
	transitionsBefore = storageClassTransitionCount(t, tk)
	setMockStorageClassIntervalNow(h.now, "2026-12-01 00:00:00")
	require.Eventually(t, func() bool { return h.submitted.Load() == 1 }, 10*time.Second, time.Millisecond)
	h.waitFreshRounds(t, 3)
	require.EqualValues(t, 1, h.submitted.Load())
	release()
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, "IA", storageClassPartitionTiers(t, tk, "t")["p202312"])
	require.Equal(t, schemaVerBefore+1, dom.InfoSchema().SchemaMetaVersion())
	if kerneltype.IsNextGen() {
		require.Equal(t, transitionsBefore+1, storageClassTransitionCount(t, tk))
	}

	// The user changes the rule after the round read it: the queued job is a
	// no-op. The new owner runs a round right away despite the 1h period.
	tk.MustExec(`ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	h.period.Store(int64(time.Hour))
	h.waitTicks(t, 2)
	setMockStorageClassIntervalNow(h.now, "2027-01-01 00:00:00")
	newRule := `{"storage_class": {"tier": "IA", "names_in": ["p202310"]}}`
	var userAlterErr atomic.Pointer[error]
	hook := func() {
		err := testkit.NewTestKit(t, store).ExecToErr("ALTER TABLE test.t ENGINE_ATTRIBUTE = '" + newRule + "'")
		userAlterErr.Store(&err)
	}
	h.beforeSubmit.Store(&hook)
	schemaVerBefore = dom.InfoSchema().SchemaMetaVersion()
	require.NoError(t, dom.DDL().OwnerManager().ResignOwner(context.Background()))
	require.Eventually(t, func() bool { return userAlterErr.Load() != nil }, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)
	require.NoError(t, *userAlterErr.Load())
	require.Equal(t, newRule, external.GetTableByName(t, tk, "test", "t").Meta().EngineAttribute)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202401"])
	// Only the user's ALTER bumped the schema version.
	require.Equal(t, schemaVerBefore+1, dom.InfoSchema().SchemaMetaVersion())

	// Start over with the interval rule.
	h.period.Store(int64(time.Millisecond))
	setMockStorageClassIntervalNow(h.now, "2026-10-31 18:00:00")
	tk.MustExec("DROP TABLE t")
	tk.MustExec(storageClassIntervalTable)
	h.waitFreshRounds(t, 2)
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "STANDARD", "p202312": "STANDARD", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))

	// A cancelled recalculation job releases the table, so a later round
	// submits it again.
	tkCancel := testkit.NewTestKit(t, store)
	var cancelled atomic.Bool
	cancelJob := func(job *model.Job) {
		if job.Type == model.ActionRecalculateStorageClassInterval && cancelled.CompareAndSwap(false, true) {
			tkCancel.MustQuery("ADMIN CANCEL DDL JOBS " + strconv.FormatInt(job.ID, 10))
		}
	}
	beforeJobStep.Store(&cancelJob)
	h.submitted.Store(0)
	setMockStorageClassIntervalNow(h.now, "2026-12-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202312"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
	require.True(t, cancelled.Load())
	require.GreaterOrEqual(t, h.submitted.Load(), int64(2))
	waitStorageClassJobsDone(t, tk)

	// The partition a round wants to move is dropped before the job is
	// submitted: the job finds no change and does nothing.
	tk.MustExec(`ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202401"])
	var verAfterDrop atomic.Int64
	dropHook := func() {
		testkit.NewTestKit(t, store).MustExec("ALTER TABLE test.t DROP PARTITION p202401")
		verAfterDrop.Store(dom.InfoSchema().SchemaMetaVersion())
	}
	h.beforeSubmit.Store(&dropHook)
	h.submitted.Store(0)
	setMockStorageClassIntervalNow(h.now, "2027-01-01 00:00:00")
	require.Eventually(t, func() bool { return verAfterDrop.Load() != 0 }, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)
	h.waitFreshRounds(t, 2)
	require.EqualValues(t, 1, h.submitted.Load())
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "IA", "p202312": "IA", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))
	require.Equal(t, verAfterDrop.Load(), dom.InfoSchema().SchemaMetaVersion())
}

// A recalculation job that fails while staging the TiKV transition must leave
// durable metadata unchanged, so its retry still sees the Standard→IA change.
func TestStorageClassIntervalRecalcStagingErrorRetry(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	if !kerneltype.IsNextGen() {
		t.Skip("storage class transition history is NextGen-only")
	}
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	// Moving the table to IA and then applying the interval rule leaves a
	// RUNNING TO_STANDARD operation on p202311. The recalculation supersedes it
	// before inserting its own history, and that UPDATE releases the TableInfo
	// write from the statement buffer, so Reset alone cannot discard the step.
	tk.MustExec(`CREATE TABLE t (id INT, dt DATE) PARTITION BY RANGE COLUMNS (dt) (
		PARTITION p202310 VALUES LESS THAN ('2023-10-01'),
		PARTITION p202311 VALUES LESS THAN ('2023-11-01'),
		PARTITION p202312 VALUES LESS THAN ('2023-12-01'),
		PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	tk.MustExec("ALTER TABLE t STORAGE_CLASS IA")
	tk.MustExec(`ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'`)
	h.waitFreshRounds(t, 2)
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])
	tk.MustQuery(`SELECT direction FROM mysql.tidb_storage_class_transition_history
		WHERE table_name = 't' AND state = 'RUNNING' ORDER BY direction`).Check(testkit.Rows("TO_IA", "TO_STANDARD"))

	// Read durable metadata before the failed step is retried.
	checkTK := testkit.NewTestKit(t, store)
	var retryTier atomic.Pointer[string]
	var retryErr atomic.Pointer[error]
	var retrySchemaVersion int64
	var retryHistory [][]any
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionRecalculateStorageClassInterval || job.ErrorCount != 1 || retryTier.Load() != nil {
			return
		}
		txn, err := store.Begin()
		if err != nil {
			retryErr.Store(&err)
			return
		}
		defer func() { _ = txn.Rollback() }()
		tbl, err := meta.NewMutator(txn).GetTable(job.SchemaID, job.TableID)
		if err != nil {
			retryErr.Store(&err)
			return
		}
		retrySchemaVersion = job.LastSchemaVersion
		retryHistory = checkTK.MustQuery(`SELECT direction FROM mysql.tidb_storage_class_transition_history
			WHERE table_name = 't' AND state = 'RUNNING' ORDER BY direction`).Rows()
		for _, def := range tbl.Partition.Definitions {
			if def.Name.L == "p202311" {
				tier := def.StorageClassTier
				retryTier.Store(&tier)
			}
		}
	})
	transitionsBefore := storageClassTransitionCount(t, tk)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockInsertStorageClassTransitionError", "1*return(true)")
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)

	if err := retryErr.Load(); err != nil {
		require.NoError(t, *err)
	}
	require.NotNil(t, retryTier.Load(), "the recalculation job must be retried after the staging error")
	require.Equal(t, "STANDARD", *retryTier.Load())
	require.Zero(t, retrySchemaVersion)
	require.Equal(t, testkit.Rows("TO_IA", "TO_STANDARD"), retryHistory)
	// The retry supersedes the TO_STANDARD operation and restarts its other
	// partitions, so it stages one operation for each direction.
	require.Equal(t, transitionsBefore+2, storageClassTransitionCount(t, tk), "the retry must stage the TiKV transition")
	tk.MustQuery(`SELECT direction, state, COUNT(*) FROM mysql.tidb_storage_class_transition_history
		WHERE table_name = 't' GROUP BY direction, state ORDER BY direction, state`).Check(testkit.Rows(
		"TO_IA RUNNING 2", "TO_IA SUPERSEDED 1", "TO_STANDARD RUNNING 1", "TO_STANDARD SUPERSEDED 1"))
}

func TestStorageClassIntervalRecalcDisabled(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)

	// With storage class disabled, no round runs although p202311 crossed.
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = false
	})
	h.waitTicks(t, 1)
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	h.waitTicksWithoutRounds(t)

	// A period of 0 disables recalculation.
	h.period.Store(-1)
	tk.MustExec("SET GLOBAL tidb_storage_class_interval_recalc_period = 0")
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h.waitTicksWithoutRounds(t)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])
}

// TestStorageClassIntervalRecalcUnreachableInvalidLessThan checks that a rule an
// older version stored with an invalid less_than that no partition reaches does
// not cancel the recalculation job. User DDL rejects such a rule, so the test
// writes it to the table meta directly.
func TestStorageClassIntervalRecalcUnreachableInvalidLessThan(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)

	tbl := external.GetTableByName(t, tk, "test", "t")
	tblInfo := tbl.Meta().Clone()
	tblInfo.EngineAttribute = `{"storage_class": [{"tier": "IA", "less_than": "INTERVAL 3 YEAR"}, {"tier": "STANDARD", "less_than": "MAXVALUE"}, {"tier": "IA", "less_than": "abc"}]}`
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		return meta.NewMutator(txn).UpdateTable(tblInfo.DBID, tblInfo)
	}))
	// A DDL that keeps the engine attribute makes the info schema load the meta.
	tk.MustExec("ALTER TABLE t COMMENT = 'reload'")
	require.Contains(t, external.GetTableByName(t, tk, "test", "t").Meta().EngineAttribute, "abc")
	tk.MustGetErrMsg("ALTER TABLE t ENGINE_ATTRIBUTE = '"+tblInfo.EngineAttribute+"'",
		"[ddl:8271]Invalid storage class: invalid 'less_than' value: 'abc'")
	// Partition maintenance keeps using the stored rule.
	tk.MustExec("ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))")

	// p202311 crosses the less_than time at 2026-11-01 UTC.
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, map[string]string{"p202310": "IA", "p202311": "IA", "p202312": "STANDARD", "p202401": "STANDARD", "pmax": "STANDARD"},
		storageClassPartitionTiers(t, tk, "t"))
}

// The recalculation waits until the global system variable cache is loaded, so
// a new owner does not run with the default period instead of the saved one.
func TestStorageClassIntervalRecalcWaitsForSysVarCache(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)

	vardef.SysVarCacheLoaded.Store(false)
	t.Cleanup(func() { vardef.SysVarCacheLoaded.Store(true) })
	h.waitTicks(t, 1)
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	h.waitTicksWithoutRounds(t)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])

	// The cache is published, with a saved period of zero, right after the loop
	// read a nonzero period: no round runs on that stale period.
	savedPeriod := vardef.StorageClassIntervalRecalcPeriod.Load()
	t.Cleanup(func() { vardef.StorageClassIntervalRecalcPeriod.Store(savedPeriod) })
	var published atomic.Bool
	submittedBefore := h.submitted.Load()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalRecalcPeriod", func(p *time.Duration) {
		if published.CompareAndSwap(false, true) {
			// The loop read a nonzero period before the saved zero was stored.
			*p = time.Millisecond
			vardef.StorageClassIntervalRecalcPeriod.Store(0)
			vardef.SysVarCacheLoaded.Store(true)
		}
	})
	h.waitTicks(t, 5)
	require.True(t, published.Load())
	require.Equal(t, submittedBefore, h.submitted.Load())
	waitStorageClassJobsDone(t, tk)
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])

	// A nonzero period after the cache is loaded runs a round.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockStorageClassIntervalRecalcPeriod", func(p *time.Duration) {
		*p = time.Millisecond
	})
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
}

// A job that finishes without closing its done channel is found in the DDL
// history, so the table is not skipped for good.
func TestStorageClassIntervalRecalcFindsFinishedJobsInHistory(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)

	var lostOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterStorageClassIntervalRecalcSubmit", func(done *chan struct{}) {
		lostOnce.Do(func() { *done = make(chan struct{}) })
	})
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
	waitStorageClassJobsDone(t, tk)

	setMockStorageClassIntervalNow(h.now, "2026-12-01 00:00:00")
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202312"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
}

func TestStorageClassIntervalRecalcSkipsTablesNotInNormalMode(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)
	tblInfo := external.GetTableByName(t, tk, "test", "t").Meta()
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)

	// Rounds skip a table in restore mode.
	require.NoError(t, ddl.AlterTableMode(dom.DDLExecutor(), tk.Session(), model.TableModeRestore, dbInfo.ID, tblInfo.ID))
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	h.waitFreshRounds(t, 3)
	require.Zero(t, h.submitted.Load())

	// A log restore switches the table to restore mode after the round read it,
	// so the queued job finds the table in restore mode and leaves it alone.
	// The metadata is written directly, as the restore does, so the
	// information schema still shows the table in normal mode.
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	setTableModeInMeta := func(mode model.TableMode) error {
		return kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			info, err := m.GetTable(dbInfo.ID, tblInfo.ID)
			if err != nil {
				return err
			}
			info.Mode = mode
			return m.UpdateTable(dbInfo.ID, info)
		})
	}
	var setRestoreModeErr error
	var schemaVerBefore int64
	restoreModeSet := make(chan struct{})
	setRestoreMode := func() {
		schemaVerBefore = dom.InfoSchema().SchemaMetaVersion()
		setRestoreModeErr = setTableModeInMeta(model.TableModeRestore)
		close(restoreModeSet)
	}
	h.beforeSubmit.Store(&setRestoreMode)
	require.NoError(t, ddl.AlterTableMode(dom.DDLExecutor(), tk.Session(), model.TableModeNormal, dbInfo.ID, tblInfo.ID))
	select {
	case <-restoreModeSet:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no recalculation job was submitted")
	}
	require.NoError(t, setRestoreModeErr)
	// Wait for the job submitted after the mode change to finish.
	require.Eventually(t, func() bool {
		var finished bool
		require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
			jobs, err := ddl.GetLastNHistoryDDLJobs(meta.NewReader(txn), 10)
			for _, job := range jobs {
				finished = finished || job.Type == model.ActionRecalculateStorageClassInterval
			}
			return err
		}))
		return finished
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, schemaVerBefore, dom.InfoSchema().SchemaMetaVersion())
	require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		info, err := meta.NewMutator(txn).GetTable(dbInfo.ID, tblInfo.ID)
		require.NoError(t, err)
		require.Equal(t, model.TableModeRestore, info.Mode)
		tiers := make(map[string]string)
		for _, def := range info.Partition.Definitions {
			tiers[def.Name.L] = def.StorageClassTier
		}
		require.Equal(t, "STANDARD", tiers["p202311"])
		return nil
	}))

	// Once the restore ends, a job moves the partition.
	require.NoError(t, setTableModeInMeta(model.TableModeNormal))
	require.Eventually(t, func() bool {
		return storageClassPartitionTiers(t, tk, "t")["p202311"] == "IA"
	}, 10*time.Second, 10*time.Millisecond)
}
func TestStorageClassIntervalRecalcDeniedByBDRDoesNotFailOtherDDL(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	h := enableStorageClassIntervalRecalcHooks(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(storageClassIntervalTable)
	tk.MustExec("ADMIN SET BDR ROLE PRIMARY")
	defer tk.MustExec("ADMIN UNSET BDR ROLE")

	// The submitter takes a recalculation job and a CREATE TABLE in one batch.
	var batching atomic.Bool
	batching.Store(true)
	var batched atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", func(ch chan *ddl.JobWrapper) {
		if !batching.CompareAndSwap(true, false) {
			return
		}
		deadline := time.Now().Add(10 * time.Second)
		for len(ch) == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		batched.Store(len(ch) > 0)
	})
	setMockStorageClassIntervalNow(h.now, "2026-11-01 00:00:00")
	require.Eventually(t, func() bool { return h.submitted.Load() >= 1 }, 10*time.Second, time.Millisecond)
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("CREATE TABLE test.t2 (id INT)")
	require.True(t, batched.Load())
	require.Equal(t, "STANDARD", storageClassPartitionTiers(t, tk, "t")["p202311"])
}
