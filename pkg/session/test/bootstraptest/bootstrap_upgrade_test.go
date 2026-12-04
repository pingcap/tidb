// Copyright 2022 PingCAP, Inc.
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

package bootstraptest

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/server/handler"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/structure"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testenv"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	atomicutil "go.uber.org/atomic"
)

func TestUpgradeVersion83AndVersion84(t *testing.T) {
	ctx := context.Background()
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	ver, err := session.GetBootstrapVersion(tk.Session())
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)

	statsHistoryTblFields := []struct {
		field string
		tp    string
	}{
		{"table_id", "bigint(64)"},
		{"stats_data", "longblob"},
		{"seq_no", "bigint(64)"},
		{"version", "bigint(64)"},
		{"create_time", "datetime(6)"},
	}
	rStatsHistoryTbl, err := tk.Exec(`desc mysql.stats_history`)
	require.NoError(t, err)
	req := rStatsHistoryTbl.NewChunk(nil)
	require.NoError(t, rStatsHistoryTbl.Next(ctx, req))
	require.Equal(t, 5, req.NumRows())
	for i := range 5 {
		row := req.GetRow(i)
		require.Equal(t, statsHistoryTblFields[i].field, strings.ToLower(row.GetString(0)))
		require.Equal(t, statsHistoryTblFields[i].tp, strings.ToLower(row.GetString(1)))
	}

	statsMetaHistoryTblFields := []struct {
		field string
		tp    string
	}{
		{"table_id", "bigint(64)"},
		{"modify_count", "bigint(64)"},
		{"count", "bigint(64)"},
		{"version", "bigint(64)"},
		{"source", "varchar(40)"},
		{"create_time", "datetime(6)"},
	}
	rStatsMetaHistoryTbl, err := tk.Exec(`desc mysql.stats_meta_history`)
	require.NoError(t, err)
	req = rStatsMetaHistoryTbl.NewChunk(nil)
	require.NoError(t, rStatsMetaHistoryTbl.Next(ctx, req))
	require.Equal(t, 6, req.NumRows())
	for i := range 6 {
		row := req.GetRow(i)
		require.Equal(t, statsMetaHistoryTblFields[i].field, strings.ToLower(row.GetString(0)))
		require.Equal(t, statsMetaHistoryTblFields[i].tp, strings.ToLower(row.GetString(1)))
	}
}

// TestMysqlTablesWithoutClusteredPK pins the `mysql` base tables without a clustered
// PRIMARY KEY. A diff flags a regression or a new table whose PK type was not
// considered; the list also serves as a reference for future clustered-PK work.
//
// The classic and next-gen kernels bootstrap system tables through different paths
// (DDL statements vs. direct meta KV writes). The next-gen path clusters every table
// that has a PRIMARY KEY, while the classic path leaves composite and non-integer PKs
// non-clustered, so the expected set differs by kernel.
func TestMysqlTablesWithoutClusteredPK(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	expected := []string{
		"advisory_locks",
		"bind_info",
		"columns_priv",
		"db",
		"default_roles",
		"dist_framework_meta",
		"expr_pushdown_blacklist",
		"gc_delete_range",
		"gc_delete_range_done",
		"global_grants",
		"global_priv",
		"global_variables",
		"opt_rule_blacklist",
		"password_history",
		"plan_replayer_status",
		"plan_replayer_task",
		"request_unit_by_group",
		"role_edges",
		"stats_extended",
		"stats_feedback",
		"stats_top_n",
		"tables_priv",
		"tidb",
		"tidb_ddl_reorg",
		"tidb_kernel_options",
		"tidb_pitr_id_map",
		"tidb_runaway_queries",
		"tidb_ttl_job_history",
		"tidb_ttl_task",
		"user",
	}
	if kerneltype.IsNextGen() {
		expected = []string{
			"bind_info",
			"expr_pushdown_blacklist",
			"gc_delete_range",
			"gc_delete_range_done",
			"opt_rule_blacklist",
			"plan_replayer_status",
			"stats_feedback",
			"stats_top_n",
			"tidb_ddl_reorg",
			"tidb_runaway_queries",
		}
	}
	tk.MustQuery(
		"SELECT table_name FROM information_schema.tables " +
			"WHERE table_schema = 'mysql' AND table_type = 'BASE TABLE' " +
			"AND tidb_pk_type <> 'CLUSTERED' ORDER BY table_name",
	).Check(testkit.Rows(expected...))
}

func revertVersionAndVariables(t *testing.T, se sessionapi.Session, ver int) {
	session.MustExec(t, se, fmt.Sprintf("update mysql.tidb set variable_value='%d' where variable_name='tidb_server_version'", ver))
	if ver <= 195 {
		// for version <= version195, tidb_enable_dist_task should be disabled before upgrade
		session.MustExec(t, se, "update mysql.global_variables set variable_value='off' where variable_name='tidb_enable_dist_task'")
	}
	if ver < 212 && ver >= 172 {
		// for version < version212, revert column changes related to function `upgradeToVer212`.
		// related tables created after version172.
		session.MustExec(t, se, "ALTER TABLE mysql.tidb_runaway_queries RENAME COLUMN `start_time` TO `time`")
		session.MustExec(t, se, "ALTER TABLE mysql.tidb_runaway_queries RENAME COLUMN `sample_sql` TO `original_sql`")
	}
}

func TestUpgradeVersion66(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	seV65 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(65))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV65, 65)
	session.MustExec(t, seV65, "set @@global.tidb_track_aggregate_memory_usage = 0")
	session.MustExec(t, seV65, "commit")
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV65)
	require.NoError(t, err)
	require.Equal(t, int64(65), ver)
	dom.Close()
	domV66, err := session.BootstrapSession(store)
	require.NoError(t, err)

	seV66 := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seV66)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	r := session.MustExecToRecodeSet(t, seV66, `select @@global.tidb_track_aggregate_memory_usage, @@session.tidb_track_aggregate_memory_usage`)
	req := r.NewChunk(nil)
	require.NoError(t, r.Next(ctx, req))
	require.Equal(t, 1, req.NumRows())
	row := req.GetRow(0)
	require.Equal(t, int64(1), row.GetInt64(0))
	require.Equal(t, int64(1), row.GetInt64(1))
	domV66.Close()
}

func TestUpgradeVersion74(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()

	cases := []struct {
		oldValue int
		newValue int
	}{
		{200, 3000},
		{3000, 3000},
		{3001, 3001},
	}

	for _, ca := range cases {
		func() {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()

			seV73 := session.CreateSessionAndSetID(t, store)
			txn, err := store.Begin()
			require.NoError(t, err)
			m := meta.NewMutator(txn)
			err = m.FinishBootstrap(int64(73))
			require.NoError(t, err)
			err = txn.Commit(context.Background())
			require.NoError(t, err)
			revertVersionAndVariables(t, seV73, 72)
			session.MustExec(t, seV73, "set @@global.tidb_stmt_summary_max_stmt_count = "+strconv.Itoa(ca.oldValue))
			session.MustExec(t, seV73, "commit")
			store.SetOption(session.StoreBootstrappedKey, nil)
			ver, err := session.GetBootstrapVersion(seV73)
			require.NoError(t, err)
			require.Equal(t, int64(72), ver)
			dom.Close()
			domV74, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer domV74.Close()
			seV74 := session.CreateSessionAndSetID(t, store)
			ver, err = session.GetBootstrapVersion(seV74)
			require.NoError(t, err)
			require.Equal(t, session.CurrentBootstrapVersion, ver)
			r := session.MustExecToRecodeSet(t, seV74, `SELECT @@global.tidb_stmt_summary_max_stmt_count`)
			req := r.NewChunk(nil)
			require.NoError(t, r.Next(ctx, req))
			require.Equal(t, 1, req.NumRows())
			row := req.GetRow(0)
			require.Equal(t, strconv.Itoa(ca.newValue), row.GetString(0))
		}()
	}
}

func TestUpgradeVersion75(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}
	ctx := context.Background()

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV74 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(74))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV74, 74)
	session.MustExec(t, seV74, "commit")
	session.MustExec(t, seV74, "ALTER TABLE mysql.user DROP PRIMARY KEY")
	session.MustExec(t, seV74, "ALTER TABLE mysql.user MODIFY COLUMN Host CHAR(64)")
	session.MustExec(t, seV74, "ALTER TABLE mysql.user ADD PRIMARY KEY(Host, User)")
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV74)
	require.NoError(t, err)
	require.Equal(t, int64(74), ver)
	r := session.MustExecToRecodeSet(t, seV74, `desc mysql.user`)
	req := r.NewChunk(nil)
	row := req.GetRow(0)
	require.NoError(t, r.Next(ctx, req))
	require.Equal(t, "host", strings.ToLower(row.GetString(0)))
	require.Equal(t, "char(64)", strings.ToLower(row.GetString(1)))
	dom.Close()
	domV75, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domV75.Close()
	seV75 := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seV75)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	r = session.MustExecToRecodeSet(t, seV75, `desc mysql.user`)
	req = r.NewChunk(nil)
	row = req.GetRow(0)
	require.NoError(t, r.Next(ctx, req))
	require.Equal(t, "host", strings.ToLower(row.GetString(0)))
	require.Equal(t, "char(255)", strings.ToLower(row.GetString(1)))
}

func probeFirstMDLSchedulerDispatch(t *testing.T) func(bool) {
	t.Helper()
	original := vardef.IsMDLEnabled()
	vardef.SetEnableMDL(false)
	t.Cleanup(func() { vardef.SetEnableMDL(original) })
	observed := make(chan bool, 1)
	var first sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
		first.Do(func() { observed <- vardef.IsMDLEnabled() })
	})
	return func(expected bool) {
		t.Helper()
		select {
		case enabled := <-observed:
			require.Equal(t, expected, enabled, "MDL state at first scheduler dispatch")
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the DDL scheduler did not dispatch")
		}
	}
}

func testBootstrapMDLBeforeScheduler(t *testing.T) {
	assertFirstDispatch := probeFirstMDLSchedulerDispatch(t)
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	defer dom.Close()
	assertFirstDispatch(true)
}

func testUpgradeMDLStartupState(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Legacy MDL migration only applies to the classic kernel")
	}
	originalMockUpgrade := session.WithMockUpgrade
	session.WithMockUpgrade = nil
	t.Cleanup(func() { session.WithMockUpgrade = originalMockUpgrade })
	originalMDL := vardef.IsMDLEnabled()
	t.Cleanup(func() { vardef.SetEnableMDL(originalMDL) })
	for _, state := range []string{"enabled", "disabled", "missing"} {
		t.Run(state, func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			se := session.CreateSessionAndSetID(t, store)
			defer se.Close()
			version := session.CurrentBootstrapVersion - 1
			revertVersionAndVariables(t, se, int(version))
			if state == "missing" {
				session.MustExec(t, se, "delete from mysql.global_variables where variable_name='tidb_enable_metadata_lock'")
			} else {
				value := "0"
				if state == "enabled" {
					value = "1"
				}
				session.MustExec(t, se, fmt.Sprintf("update mysql.global_variables set variable_value='%s' where variable_name='tidb_enable_metadata_lock'", value))
			}
			dom.Close()
			txn, err := store.Begin()
			require.NoError(t, err)
			m := meta.NewMutator(txn)
			require.NoError(t, m.FinishBootstrap(version))
			if state == "missing" {
				// Reproduce the absent meta key of pre-MDL clusters without replaying
				// unrelated historical schema migrations.
				require.NoError(t, structure.NewStructure(txn, txn, []byte("m")).Clear([]byte("metadataLock")))
			} else {
				require.NoError(t, m.SetMetadataLock(state == "enabled"))
			}
			require.NoError(t, txn.Commit(context.Background()))
			store.SetOption(session.StoreBootstrappedKey, nil)
			vardef.SetEnableMDL(state != "enabled")

			type observation struct {
				mode    ddl.StartMode
				enabled bool
			}
			starts := make(chan observation, 2)
			dispatches := make(chan observation, 2)
			var mu sync.Mutex
			var mode ddl.StartMode
			seen := make(map[ddl.StartMode]bool)
			// Observe startup as well as first dispatch so the later sysvar-cache
			// reconciliation cannot hide a stale runtime setting.
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeDDLStart", func(startMode ddl.StartMode) {
				mu.Lock()
				defer mu.Unlock()
				mode = startMode
				starts <- observation{mode, vardef.IsMDLEnabled()}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
				mu.Lock()
				defer mu.Unlock()
				if !seen[mode] {
					seen[mode] = true
					dispatches <- observation{mode, vardef.IsMDLEnabled()}
				}
			})
			upgraded, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer upgraded.Close()
			for _, observations := range []chan observation{starts, dispatches} {
				for _, expected := range []observation{{ddl.Upgrade, state == "enabled"}, {ddl.Normal, state != "disabled"}} {
					select {
					case actual := <-observations:
						require.Equal(t, expected, actual)
					case <-time.After(10 * time.Second):
						require.FailNow(t, "the DDL scheduler did not start or dispatch")
					}
				}
			}
			txn, err = store.Begin()
			require.NoError(t, err)
			enabled, missing, err := meta.NewMutator(txn).GetMetadataLock()
			require.NoError(t, err)
			require.NoError(t, txn.Rollback())
			require.False(t, missing)
			require.Equal(t, state != "disabled", enabled)
			value := "1"
			if state == "disabled" {
				value = "0"
			}
			testkit.NewTestKit(t, store).MustQuery("select variable_value from mysql.global_variables where variable_name='tidb_enable_metadata_lock'").Check(testkit.Rows(value))
		})
	}
}

func TestUpgradeVersionMockLatest(t *testing.T) {
	t.Run("fresh bootstrap", testBootstrapMDLBeforeScheduler)
	t.Run("MDL startup state", testUpgradeMDLStartupState)
	t.Run("version upgrade", testUpgradeVersionMockLatest)
}

func testUpgradeVersionMockLatest(t *testing.T) {
	mock := true
	session.WithMockUpgrade = &mock

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.CurrentBootstrapVersion - 1)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.CurrentBootstrapVersion-1))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion-1, ver)
	startUpgrade(store)
	dom.Close()
	assertFirstDispatch := probeFirstMDLSchedulerDispatch(t)
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	assertFirstDispatch(true)

	finishUpgrade(store)

	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion+1, ver)

	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("show create table mysql.mock_sys_t").Check(testkit.Rows(
		"mock_sys_t CREATE TABLE `mock_sys_t` (\n" +
			"  `c1` int(11) DEFAULT NULL,\n" +
			"  `c2` int(11) NOT NULL,\n" +
			"  `c11` char(10) DEFAULT NULL,\n" +
			"  `c4` bigint(20) DEFAULT NULL,\n" +
			"  `mayNullCol` bigint(20) NOT NULL DEFAULT '1',\n" +
			"  KEY `fk_c1` (`c1`),\n" +
			"  UNIQUE KEY `idx_uc2` (`c2`),\n" +
			"  KEY `idx_c2` (`c2`),\n" +
			"  KEY `idx_v` (`c1`) /*!80000 INVISIBLE */,\n" +
			"  KEY `rename_idx2` (`c1`)\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("show create table mysql.mock_sys_partition").Check(testkit.Rows(
		"mock_sys_partition CREATE TABLE `mock_sys_partition` (\n" +
			"  `c1` int(11) NOT NULL,\n" +
			"  `c2` int(11) DEFAULT NULL,\n" +
			"  `c3` int(11) DEFAULT NULL,\n" +
			"  UNIQUE KEY `c3_index` (`c1`),\n" +
			"  PRIMARY KEY (`c1`) /*T![clustered_index] NONCLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\n" +
			"PARTITION BY RANGE (`c1`)\n" +
			"(PARTITION `p0` VALUES LESS THAN (1024),\n" +
			" PARTITION `p1` VALUES LESS THAN (2048),\n" +
			" PARTITION `p2` VALUES LESS THAN (3072),\n" +
			" PARTITION `p3` VALUES LESS THAN (4096),\n" +
			" PARTITION `p4` VALUES LESS THAN (7096))"))
}

// TestUpgradeVersionWithUpgradeHTTPOp tests SupportUpgradeHTTPOpVer upgrade SupportUpgradeHTTPOpVer++ with HTTP op.
func TestUpgradeVersionWithUpgradeHTTPOp(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	mock := true
	session.WithMockUpgrade = &mock
	session.MockUpgradeToVerLatestKind = session.MockSimpleUpgradeToVerLatest

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.SupportUpgradeHTTPOpVer)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.SupportUpgradeHTTPOpVer))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.SupportUpgradeHTTPOpVer, ver)

	// Start the upgrade test.
	// Current cluster state is normal.
	isUpgrading, err := session.IsUpgradingClusterState(seV)
	require.NoError(t, err)
	require.Equal(t, false, isUpgrading)
	upgradeHandler := handler.NewClusterUpgradeHandler(store)
	upgradeHandler.StartUpgrade()

	dom.Close()
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion+1, ver)
	// Current cluster state is upgrading.
	isUpgrading, err = session.IsUpgradingClusterState(seLatestV)
	require.NoError(t, err)
	require.Equal(t, true, isUpgrading)
	upgradeHandler.FinishUpgrade()
	// Upgrading is finished and current cluster state is normal.
	isUpgrading, err = session.IsUpgradingClusterState(seV)
	require.NoError(t, err)
	require.Equal(t, false, isUpgrading)
}

// TestUpgradeVersionWithoutUpgradeHTTPOp tests SupportUpgradeHTTPOpVer upgrade SupportUpgradeHTTPOpVer++ without HTTP op.
func TestUpgradeVersionWithoutUpgradeHTTPOp(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	mock := true
	session.WithMockUpgrade = &mock
	session.MockUpgradeToVerLatestKind = session.MockSimpleUpgradeToVerLatest

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.SupportUpgradeHTTPOpVer)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.SupportUpgradeHTTPOpVer))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.SupportUpgradeHTTPOpVer, ver)
	dom.Close()

	// Start the upgrade test.
	// Current cluster state is normal.
	isUpgrading, err := session.IsUpgradingClusterState(seV)
	require.NoError(t, err)
	require.Equal(t, false, isUpgrading)
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion+1, ver)
	// Current cluster state is upgrading.
	isUpgrading, err = session.IsUpgradingClusterState(seLatestV)
	require.NoError(t, err)
	require.Equal(t, false, isUpgrading)
	upgradeHandler := handler.NewClusterUpgradeHandler(store)
	upgradeHandler.FinishUpgrade()
	// Upgrading is finished and current cluster state is normal.
	isUpgrading, err = session.IsUpgradingClusterState(seV)
	require.NoError(t, err)
	require.Equal(t, false, isUpgrading)
}

func TestUpgradeVersionForPausedJob(t *testing.T) {
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.CurrentBootstrapVersion - 1)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.CurrentBootstrapVersion-1))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion-1, ver)

	// Add a paused DDL job before upgrade.
	session.MustExec(t, seV, "create table test.upgrade_tbl(a int)")
	ch := make(chan struct{})
	var jobID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly {
			se := session.CreateSessionAndSetID(t, store)
			session.MustExec(t, se, fmt.Sprintf("admin pause ddl jobs %d", job.ID))
			ch <- struct{}{}
			jobID = job.ID
		}
	})
	go func() {
		_, err = execute(context.Background(), seV, "alter table test.upgrade_tbl add index idx(a)")
	}()

	<-ch
	// Make sure upgrade is successful.
	startUpgrade(store)
	dom.Close()
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep")
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)

	finishUpgrade(store)

	// Resume the DDL job, then add index operation can be executed successfully.
	session.MustExec(t, seLatestV, fmt.Sprintf("admin resume ddl jobs %d", jobID))
	checkDDLJobExecSucc(t, seLatestV, jobID)
}

// checkDDLJobExecSucc is used to make sure the DDL operation is successful.
func checkDDLJobExecSucc(t *testing.T, se sessionapi.Session, jobID int64) {
	sql := fmt.Sprintf(" admin show ddl jobs 20 where job_id=%d", jobID)
	suc := false
	for range 20 {
		rows, err := execute(context.Background(), se, sql)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, rows[0].GetString(2), "upgrade_tbl")

		state := rows[0].GetString(11)
		if state == "synced" {
			suc = true
			break
		}
		time.Sleep(time.Millisecond * 200)
	}
	require.True(t, suc)
}

// TestUpgradeVersionForSystemPausedJob tests mock the first upgrade failed, and it has a mock system DDL in queue.
// Then we do re-upgrade(This operation will pause all DDL jobs by the system).
func TestUpgradeVersionForSystemPausedJob(t *testing.T) {
	resetMemUpgradeState(t)
	t.Cleanup(func() {
		resetMemUpgradeState(t)
	})

	// Mock a general and a reorg job in bootstrap.
	mock := true
	session.WithMockUpgrade = &mock
	session.MockUpgradeToVerLatestKind = session.MockSimpleUpgradeToVerLatest

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.CurrentBootstrapVersion - 1)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.CurrentBootstrapVersion-1))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion-1, ver)

	// Add a paused DDL job before upgrade.
	session.MustExec(t, seV, "create table mysql.upgrade_tbl(a int)")
	ch := make(chan struct{})
	var jobID int64
	var pauseOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob", func(job *model.Job) {
		if job.SchemaState == model.StateDeleteOnly {
			pauseOnce.Do(func() {
				se := session.CreateSessionAndSetID(t, store)
				session.MustExec(t, se, fmt.Sprintf("admin pause ddl jobs %d", job.ID))
			})
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.State == model.JobStatePaused && jobID == 0 {
			// Mock pause the ddl job by system.
			job.AdminOperator = model.AdminCommandBySystem
			jobID = job.ID
		}
	})
	var once sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDeliveryJob", func(job *model.JobW) {
		if job != nil && job.ID == jobID {
			once.Do(func() { ch <- struct{}{} })
		}
	})
	go func() {
		_, err = execute(context.Background(), seV, "alter table mysql.upgrade_tbl add column b int")
	}()

	<-ch
	// Make sure upgrade is successful.
	startUpgrade(store)
	dom.Close()
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep")
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion+1, ver)

	finishUpgrade(store)

	checkDDLJobExecSucc(t, seLatestV, jobID)
}

func TestUpgradeVersionForResumeJob(t *testing.T) {
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.CurrentBootstrapVersion - 1)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.CurrentBootstrapVersion-1))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion-1, ver)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/mockResumeAllJobsFailed", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/session/mockResumeAllJobsFailed")

	// Add a paused DDL job before upgrade.
	session.MustExec(t, seV, "create table test.upgrade_tbl(a int, b int)")
	session.MustExec(t, seV, "create table test.upgrade_tbl1(a int, b int)")
	ch := make(chan struct{})
	var jobID int64
	wg := sync.WaitGroup{}
	wg.Add(1)
	times := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly && times == 0 {
			ch <- struct{}{}
			jobID = job.ID
			times = 1
		}
		if job.ID == jobID && job.State == model.JobStateDone && job.SchemaState == model.StatePublic {
			wg.Done()
		}
	})

	go func() {
		// This "add index" job will be paused when upgrading.
		_, _ = execute(context.Background(), seV, "alter table test.upgrade_tbl add index idx(a)")
	}()

	<-ch
	// Make sure upgrade is successful.
	startUpgrade(store)
	dom.Close()
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()
	finishUpgrade(store)
	seLatestV := session.CreateSessionAndSetID(t, store)
	// Add a new DDL (an "add index" job uses a different table than the previous DDL job) to the DDL table.
	session.MustExec(t, seLatestV, "alter table test.upgrade_tbl1 add index idx2(a)")
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)

	wg.Wait()
	// Make sure the second add index operation is successful.
	sql := fmt.Sprintf("select job_meta from mysql.tidb_ddl_history where job_id >=%d and table_name in ('upgrade_tbl', 'upgrade_tbl1') order by job_id", jobID)
	rows, err := execute(context.Background(), seLatestV, sql)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(rows), 2)
	var idxFinishTS uint64
	for i, row := range rows {
		jobBinary := row.GetBytes(0)
		runJob := model.Job{}
		err := runJob.Decode(jobBinary)
		require.NoError(t, err)
		require.Equal(t, model.JobStateSynced.String(), runJob.State.String())
		if i == 0 {
			// The first add index op.
			idxFinishTS = runJob.BinlogInfo.FinishedTS
		} else {
			// The second add index op.
			if strings.Contains(runJob.TableName, "upgrade_tbl") {
				require.Greater(t, runJob.BinlogInfo.FinishedTS, idxFinishTS)
			} else {
				// The upgrade DDL ops. These jobs' finishedTS must less than add index ops.
				require.Less(t, runJob.BinlogInfo.FinishedTS, idxFinishTS)
			}
		}
	}
}

func execute(ctx context.Context, s sessionctx.Context, query string) ([]chunk.Row, error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	rs, err := s.GetSQLExecutor().ExecuteInternal(ctx, query)
	if err != nil {
		return nil, errors.Trace(err)
	}

	if rs == nil {
		return nil, nil
	}
	var rows []chunk.Row
	defer terror.Call(rs.Close)
	if rows, err = sqlexec.DrainRecordSet(ctx, rs, 8); err != nil {
		return nil, errors.Trace(err)
	}
	return rows, nil
}

func startUpgrade(store kv.Storage) {
	upgradeHandler := handler.NewClusterUpgradeHandler(store)
	upgradeHandler.StartUpgrade()
}

func finishUpgrade(store kv.Storage) {
	upgradeHandler := handler.NewClusterUpgradeHandler(store)
	upgradeHandler.FinishUpgrade()
}

func resetMemUpgradeState(t *testing.T) {
	stateSyncer := serverstate.NewMemSyncer()
	require.NoError(t, stateSyncer.Init(context.Background()))
	require.NoError(t, stateSyncer.UpdateGlobalState(context.Background(), serverstate.NewStateInfo(serverstate.StateNormalRunning)))
}

// TestUpgradeWithPauseDDL adds a user and a system DB's DDL operations, before every test bootstrap(DDL operation). It tests:
//
//	1.Before and after each test bootstrap, the DDL of the user DB is paused, but the DDL of the system DB is not paused.
//	2.Check user DDLs are handled after system DDLs.
func TestUpgradeWithPauseDDL(t *testing.T) {
	session.SupportUpgradeHTTPOpVer--
	ddl.SetWaitTimeWhenErrorOccurred(1 * time.Microsecond)
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	_, err = execute(context.Background(), se, "create table test.pause_user_ddl_t(a int, b int)")
	require.NoError(t, err)
	_, err = execute(context.Background(), se, "create table mysql.pause_user_ddl_t(a int, b int)")
	require.NoError(t, err)
	_, err = execute(context.Background(), se, "create table test.pause_user_ddl_t1(a int, b int)")
	require.NoError(t, err)
	_, err = execute(context.Background(), se, "create table mysql.pause_user_ddl_t1(a int, b int)")
	require.NoError(t, err)

	tc := session.TestCallback{Cnt: atomicutil.NewInt32(0)}
	sql := "select job_meta, processing from mysql.tidb_ddl_job where job_id in (select min(job_id) from mysql.tidb_ddl_job group by schema_ids, table_ids, processing) order by processing desc, job_id"
	tc.OnBootstrapBeforeExported = func(s sessionapi.Session) {
		rows, err := execute(context.Background(), s, sql)
		require.NoError(t, err)
		require.Len(t, rows, 0)
	}

	wg := sync.WaitGroup{}
	execDDL := func(query string) {
		tk := testkit.NewTestKit(t, store)
		tk.Session().SetValue(sessionctx.Initing, true)
		tk.MustExec("use test")
		_, err := tk.ExecWithContext(context.Background(), query)
		require.NoError(t, err)
	}
	asyncExecDDL := func(query string) {
		ch := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch <- struct{}{}
			tk := testkit.NewTestKit(t, store)
			// we are running DDL on user table, it's not possible in normal
			// upgrade process, we only use it to mock that another instance
			// submits a DDL job on user table.
			// we have to set sessionctx.Initing to avoid nextgen calculate resource
			// params for this DDL.
			tk.Session().SetValue(sessionctx.Initing, true)
			tk.MustExec("use test")
			_, err := tk.ExecWithContext(context.Background(), query)
			if err != nil {
				// Maybe the bootstrap domain is closed.
				require.Equal(t, err.Error(), context.Canceled.Error())
			}
		}()
		<-ch
	}
	checkDDLJobState := func(s sessionapi.Session) {
		rows, err := execute(context.Background(), s, sql)
		require.NoError(t, err)
		for _, row := range rows {
			jobBinary := row.GetBytes(0)
			runJob := model.Job{}
			err := runJob.Decode(jobBinary)
			require.NoError(t, err)
			cmt := fmt.Sprintf("job: %s", runJob.String())
			isPause := runJob.IsPausedBySystem() || runJob.IsPausing()
			if metadef.IsSystemRelatedDB(runJob.SchemaName) {
				require.False(t, isPause, cmt)
			} else {
				require.True(t, isPause, cmt)
			}
		}
	}
	// Before every test bootstrap(DDL operation), we add a user and a system DB's DDL operations.
	tc.OnBootstrapExported = func(s sessionapi.Session) {
		var query1, query2 string
		switch tc.Cnt.Load() % 2 {
		case 0:
			query1 = fmt.Sprintf("alter table mysql.pause_user_ddl_t add index idx_%d(a)", tc.Cnt.Load())
			query2 = fmt.Sprintf("alter table test.pause_user_ddl_t add column c_%d int", tc.Cnt.Load())
		case 1:
			// Make sure case0 and case1 use different table ID. Then case1's table won't be filtered because they use the same table ID.
			query1 = fmt.Sprintf("alter table mysql.pause_user_ddl_t1 add column c_%d int", tc.Cnt.Load())
			query2 = fmt.Sprintf("alter table test.pause_user_ddl_t1 add index idx_%d(a)", tc.Cnt.Load())
		}
		tc.Cnt.Add(1)
		execDDL(query1)      // System table DDLs should not be blocked.
		asyncExecDDL(query2) // User table DDLs should be blocked.

		checkDDLJobState(s)
	}

	tc.OnBootstrapAfterExported = func(s sessionapi.Session) {
		checkDDLJobState(s)
	}
	session.TestHook = tc

	mock := true
	session.WithMockUpgrade = &mock
	seV := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(session.CurrentBootstrapVersion - 1)
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV, int(session.CurrentBootstrapVersion-1))
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion-1, ver)
	startUpgrade(store)
	dom.Close()
	domLatestV, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domLatestV.Close()

	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion+1, ver)

	wg.Wait()
	finishUpgrade(store)

	tk := testkit.NewTestKit(t, store)
	var rows []chunk.Row

	// Make sure all DDLs are done.
	for range 50 {
		sql = "select count(1) from mysql.tidb_ddl_job"
		rows, err = execute(context.Background(), tk.Session(), sql)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		if rows[0].GetInt64(0) == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	require.Equal(t, int64(0), rows[0].GetInt64(0))

	// Check user DDLs are handled after system DDLs.
	sql = fmt.Sprintf("select job_meta from mysql.tidb_ddl_history order by job_id desc limit %d", tc.Cnt.Load()*2)
	rows, err = execute(context.Background(), tk.Session(), sql)
	require.NoError(t, err)
	require.Len(t, rows, int(tc.Cnt.Load()*2))
	type info struct {
		ts    uint64
		jobID int64
		sql   string
	}
	mysqlOpInfos := make([]info, 0, len(rows))
	testOpInfos := make([]info, 0, len(rows))
	for _, row := range rows {
		jobBinary := row.GetBytes(0)
		runJob := model.Job{}
		err := runJob.Decode(jobBinary)
		require.NoError(t, err)
		if strings.EqualFold(runJob.SchemaName, "mysql") {
			mysqlOpInfos = append(mysqlOpInfos, info{runJob.BinlogInfo.FinishedTS, runJob.ID, runJob.Query})
		} else {
			testOpInfos = append(testOpInfos, info{runJob.BinlogInfo.FinishedTS, runJob.ID, runJob.Query})
		}
	}
	for _, mysqlInfo := range mysqlOpInfos {
		for _, testInfo := range testOpInfos {
			cmt := fmt.Sprintf("test sql:%s, ts:%v, jobID: %d, mysql sql:%s, ts:%v, jobID: %d",
				testInfo.sql, testInfo.ts, testInfo.jobID, mysqlInfo.sql, mysqlInfo.ts, mysqlInfo.jobID)
			require.Greater(t, testInfo.ts, mysqlInfo.ts, cmt)
		}
	}
	// Check system schema in mock bootstrap.
	tk.MustQuery("show create table mysql.mock_sys_t").Check(testkit.Rows(
		"mock_sys_t CREATE TABLE `mock_sys_t` (\n" +
			"  `c1` int(11) DEFAULT NULL,\n" +
			"  `c2` int(11) NOT NULL,\n" +
			"  `c11` char(10) DEFAULT NULL,\n" +
			"  `c4` bigint(20) DEFAULT NULL,\n" +
			"  `mayNullCol` bigint(20) NOT NULL DEFAULT '1',\n" +
			"  KEY `fk_c1` (`c1`),\n" +
			"  UNIQUE KEY `idx_uc2` (`c2`),\n" +
			"  KEY `idx_c2` (`c2`),\n" +
			"  KEY `idx_v` (`c1`) /*!80000 INVISIBLE */,\n" +
			"  KEY `rename_idx2` (`c1`)\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("show create table mysql.mock_sys_partition").Check(testkit.Rows(
		"mock_sys_partition CREATE TABLE `mock_sys_partition` (\n" +
			"  `c1` int(11) NOT NULL,\n" +
			"  `c2` int(11) DEFAULT NULL,\n" +
			"  `c3` int(11) DEFAULT NULL,\n" +
			"  UNIQUE KEY `c3_index` (`c1`),\n" +
			"  PRIMARY KEY (`c1`) /*T![clustered_index] NONCLUSTERED */\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\n" +
			"PARTITION BY RANGE (`c1`)\n" +
			"(PARTITION `p0` VALUES LESS THAN (1024),\n" +
			" PARTITION `p1` VALUES LESS THAN (2048),\n" +
			" PARTITION `p2` VALUES LESS THAN (3072),\n" +
			" PARTITION `p3` VALUES LESS THAN (4096),\n" +
			" PARTITION `p4` VALUES LESS THAN (7096))"))
}

func TestUpgradeWithCrossJoinDisabled(t *testing.T) {
	session.SupportUpgradeHTTPOpVer--
	ddl.SetWaitTimeWhenErrorOccurred(1 * time.Microsecond)
	backup := plannercore.AllowCartesianProduct.Load()
	t.Cleanup(func() {
		plannercore.AllowCartesianProduct.Store(backup)
	})
	plannercore.AllowCartesianProduct.Store(false)

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() {
		dom.Close()
		require.NoError(t, store.Close())
	}()
}

func TestUpgradeBDRPrimary(t *testing.T) {
	fromVersion := 244
	if kerneltype.IsNextGen() {
		fromVersion = 250
	}
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	seVLow := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(fromVersion))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	revertVersionAndVariables(t, seVLow, fromVersion)
	require.NoError(t, err)
	session.MustExec(t, seVLow, "ADMIN SET BDR ROLE PRIMARY")
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seVLow)
	require.NoError(t, err)
	require.Equal(t, int64(fromVersion), ver)
	dom.Close()
	newVer, err := session.BootstrapSession(store)
	require.NoError(t, err)
	ver, err = session.GetBootstrapVersion(seVLow)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	newVer.Close()
}

func TestUpgradeBDRSecondary(t *testing.T) {
	fromVersion := 244
	if kerneltype.IsNextGen() {
		fromVersion = 250
	}
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	seV244 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(fromVersion))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	revertVersionAndVariables(t, seV244, fromVersion)
	require.NoError(t, err)
	session.MustExec(t, seV244, "ADMIN SET BDR ROLE SECONDARY")
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV244)
	require.NoError(t, err)
	require.Equal(t, int64(fromVersion), ver)
	dom.Close()
	newVer, err := session.BootstrapSession(store)
	require.NoError(t, err)
	ver, err = session.GetBootstrapVersion(seV244)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	newVer.Close()
}

func TestUpgradeBindInfo(t *testing.T) {
	fromVersion := 251
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	seV251 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(fromVersion))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	revertVersionAndVariables(t, seV251, fromVersion)
	require.NoError(t, err)
	session.MustExec(t, seV251, "ADMIN RELOAD BINDINGS;")
	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV251)
	require.NoError(t, err)
	require.Equal(t, int64(fromVersion), ver)
	dom.Close()
	newVer, err := session.BootstrapSession(store)
	require.NoError(t, err)
	seLatestV := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seLatestV)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	session.MustExec(t, seLatestV, "ADMIN RELOAD BINDINGS;")
	newVer.Close()
	seLatestV.Close()
}

func checkTiDBMaskingPolicyTableSchema(t *testing.T, tk *testkit.TestKit) {
	tk.MustQuery("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='mysql' AND table_name='tidb_masking_policy'").Check(testkit.Rows("1"))
	tk.MustQuery(`
SELECT column_name, LOWER(column_type), is_nullable
FROM information_schema.columns
WHERE table_schema='mysql' AND table_name='tidb_masking_policy'
ORDER BY ordinal_position`).Check(testkit.Rows(
		"policy_id bigint(64) NO",
		"policy_name varchar(64) NO",
		"db_name varchar(64) NO",
		"table_name varchar(64) NO",
		"table_id bigint(64) NO",
		"column_name varchar(64) NO",
		"column_id bigint(64) NO",
		"expression text NO",
		"status varchar(16) NO",
		"masking_type varchar(32) NO",
		"restrict_on varchar(256) NO",
		"created_at datetime(6) NO",
		"updated_at datetime(6) NO",
		"created_by varchar(288) NO",
	))
	tk.MustQuery(`
SELECT index_name, non_unique, seq_in_index, column_name
FROM information_schema.statistics
WHERE table_schema='mysql' AND table_name='tidb_masking_policy'
ORDER BY index_name, seq_in_index`).Check(testkit.Rows(
		"PRIMARY 0 1 policy_id",
		"uk_table_column 0 1 table_id",
		"uk_table_column 0 2 column_id",
		"uk_table_policy 0 1 table_id",
		"uk_table_policy 0 2 policy_name",
	))
}

func TestUpgradeVersion280MaskingPolicy(t *testing.T) {
	t.Run("system_table_recovery", testUpgradeVersion280MaskingPolicy)
	t.Run("legacy_versions", testMaskingPolicyUpgrade)
	t.Run("retry_after_init_failure", testBootstrapRetriesUpgradeAfterInitFailure)
}

func testUpgradeVersion280MaskingPolicy(t *testing.T) {
	fromVersions := []int{251, 254}
	if kerneltype.IsNextGen() {
		originalMode := deploymode.Get()
		require.NoError(t, deploymode.Set(deploymode.Starter))
		t.Cleanup(func() { require.NoError(t, deploymode.Set(originalMode)) })
	} else {
		fromVersions = append(fromVersions, 189)
	}
	for _, fromVersion := range fromVersions {
		t.Run(fmt.Sprintf("from_version_%d", fromVersion), func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()

			se := session.CreateSessionAndSetID(t, store)
			txn, err := store.Begin()
			require.NoError(t, err)
			m := meta.NewMutator(txn)
			err = m.FinishBootstrap(int64(fromVersion))
			require.NoError(t, err)
			err = txn.Commit(context.Background())
			require.NoError(t, err)
			revertVersionAndVariables(t, se, fromVersion)
			if fromVersion < 252 {
				// Ensure upgrade252 performs a column change, rather than a no-op.
				session.MustExec(t, se, "SET SESSION sql_mode = ''")
				session.MustExec(t, se, "ALTER TABLE mysql.bind_info CHANGE create_time create_time TIMESTAMP")
				session.MustExec(t, se, "ALTER TABLE mysql.bind_info CHANGE update_time update_time TIMESTAMP")
			}

			is := dom.InfoSchema()
			policyTbl, err := is.TableByName(context.Background(), ast.NewCIStr("mysql"), ast.NewCIStr("tidb_masking_policy"))
			require.NoError(t, err)
			policyDBID := policyTbl.Meta().DBID
			policyTblID := policyTbl.Meta().ID
			require.Equal(t, kerneltype.IsNextGen(), metadef.IsReservedID(policyTblID))

			txn, err = store.Begin()
			require.NoError(t, err)
			m = meta.NewMutator(txn)
			err = m.DropTableOrView(policyDBID, policyTblID)
			require.NoError(t, err)
			exists, err := m.CheckTableExists(policyDBID, policyTblID)
			require.NoError(t, err)
			require.False(t, exists)
			err = txn.Commit(context.Background())
			require.NoError(t, err)

			store.SetOption(session.StoreBootstrappedKey, nil)
			ver, err := session.GetBootstrapVersion(se)
			require.NoError(t, err)
			require.Equal(t, int64(fromVersion), ver)
			dom.Close()

			if kerneltype.IsNextGen() {
				// Model the legacy mysql layout while preserving physical
				// table IDs so the existing rows remain readable after the move.
				txn, err := store.Begin()
				require.NoError(t, err)
				m := meta.NewMutator(txn)
				tables, err := m.ListTables(context.Background(), policyDBID)
				require.NoError(t, err)
				require.NoError(t, m.CreateSysDatabaseByID("mysql", 1))
				for _, tbl := range tables {
					require.NoError(t, m.CreateTableOrView(1, tbl))
				}
				require.NoError(t, m.DropDatabase(policyDBID))
				require.NoError(t, txn.Commit(context.Background()))
			}

			newVer, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer newVer.Close()

			seLatestV := session.CreateSessionAndSetID(t, store)
			ver, err = session.GetBootstrapVersion(seLatestV)
			require.NoError(t, err)
			require.Equal(t, session.CurrentBootstrapVersion, ver)

			upgradedPolicyTbl, err := newVer.InfoSchema().TableByName(
				context.Background(), ast.NewCIStr("mysql"), ast.NewCIStr("tidb_masking_policy"))
			require.NoError(t, err)
			if kerneltype.IsNextGen() {
				require.Equal(t, int64(1), upgradedPolicyTbl.Meta().DBID)
				_, exists := newVer.InfoSchema().SchemaByID(metadef.SystemDatabaseID)
				require.False(t, exists, "upgrade must preserve the legacy mysql database")
			}
			require.False(t, metadef.IsReservedID(upgradedPolicyTbl.Meta().ID),
				"legacy upgrade should allocate a global table ID")
			require.NotEqual(t, policyTblID, upgradedPolicyTbl.Meta().ID,
				"recreating the table must not reuse a dropped physical table ID")

			tk := testkit.NewTestKit(t, store)
			checkTiDBMaskingPolicyTableSchema(t, tk)
		})
	}

	if kerneltype.IsNextGen() {
		return // NextGen forbids renaming built-in system tables.
	}

	for _, tc := range []struct {
		name                      string
		simulateConcurrentUpgrade bool
	}{
		{name: "normal_restart_after_system_table_rename"},
		{name: "upgrade_completed_after_initial_version_read", simulateConcurrentUpgrade: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()

			tk := testkit.NewTestKit(t, store)
			tk.MustExec("RENAME TABLE mysql.tidb_masking_policy TO mysql.tidb_masking_policy_bak")
			dom.Close()

			if tc.simulateConcurrentUpgrade {
				txn, err := store.Begin()
				require.NoError(t, err)
				require.NoError(t, meta.NewMutator(txn).FinishBootstrap(189))
				require.NoError(t, txn.Commit(context.Background()))

				// Simulate another TiDB completing the upgrade after this TiDB reads
				// the old bootstrap version but before it acquires the upgrade lock.
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterGetStoreBootstrapVersion", func(ver int64) {
					require.Equal(t, int64(189), ver)
					txn, err := store.Begin()
					require.NoError(t, err)
					require.NoError(t, meta.NewMutator(txn).FinishBootstrap(session.CurrentBootstrapVersion))
					require.NoError(t, txn.Commit(context.Background()))
				})
			}
			store.SetOption(session.StoreBootstrappedKey, nil)

			restartedDom, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer restartedDom.Close()

			tk = testkit.NewTestKit(t, store)
			tk.MustQuery("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='mysql' AND table_name='tidb_masking_policy'").
				Check(testkit.Rows("0"))
			tk.MustQuery("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='mysql' AND table_name='tidb_masking_policy_bak'").
				Check(testkit.Rows("1"))
		})
	}
}

func TestUpgradeMaterializedViewBootstrap(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	for _, previousVersion := range []int{315, 320} {
		t.Run(fmt.Sprintf("from_%d", previousVersion), func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()

			tk := testkit.NewTestKit(t, store)
			tables := []string{"tidb_mview_fast_refresh_source_info"}
			if previousVersion < 316 {
				tables = append(tables,
					"tidb_mview_refresh_info",
					"tidb_mlog_purge_info",
					"tidb_mview_refresh_hist",
					"tidb_mview_refresh_alert",
					"tidb_mlog_purge_hist",
				)
			}
			for _, tableName := range tables {
				tk.MustExec("DROP TABLE mysql." + tableName)
			}

			se := session.CreateSessionAndSetID(t, store)
			txn, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, meta.NewMutator(txn).FinishBootstrap(int64(previousVersion)))
			require.NoError(t, txn.Commit(context.Background()))
			revertVersionAndVariables(t, se, previousVersion)
			store.SetOption(session.StoreBootstrappedKey, nil)
			ver, err := session.GetBootstrapVersion(se)
			require.NoError(t, err)
			require.EqualValues(t, previousVersion, ver)

			dom.Close()
			newDom, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer newDom.Close()

			tk = testkit.NewTestKit(t, store)
			ver, err = session.GetBootstrapVersion(tk.Session())
			require.NoError(t, err)
			require.Equal(t, session.CurrentBootstrapVersion, ver)
			checkMaterializedViewBootstrapSchema(t, tk)
			tk.MustQuery("SELECT MVIEW_ID, MLOG_ID FROM mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows())
		})
	}
}

func TestUpgradeVersion317OperateViewPrivilege(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("ALTER TABLE mysql.user DROP COLUMN Operate_view_priv")
	tk.MustExec("ALTER TABLE mysql.db DROP COLUMN Operate_view_priv")
	tk.MustExec("ALTER TABLE mysql.tables_priv MODIFY COLUMN Table_priv SET('Select','Insert','Update','Delete','Create','Drop','Grant','Index','Alter','Create View','Show View','Trigger','References')")

	se := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).FinishBootstrap(317-1))
	require.NoError(t, txn.Commit(context.Background()))
	revertVersionAndVariables(t, se, 317-1)
	store.SetOption(session.StoreBootstrappedKey, nil)

	dom.Close()
	newDom, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer newDom.Close()

	tk = testkit.NewTestKit(t, store)
	ver, err := session.GetBootstrapVersion(tk.Session())
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
	checkOperateViewPrivilegeBootstrapSchema(t, tk)
}

func TestUpgradeWithAnalyzeColumnOptions(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}
	ctx := context.Background()

	// Test case 1: Pre-8.3.0 cluster (version 209) upgrading to current
	// The variable should be set to "ALL" by upgradeToVer210 and remain "ALL"
	t.Run("Pre-8.3.0 upgrade", func(t *testing.T) {
		store, dom := session.CreateStoreAndBootstrap(t)
		defer func() { require.NoError(t, store.Close()) }()

		seV209 := session.CreateSessionAndSetID(t, store)
		txn, err := store.Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		err = m.FinishBootstrap(int64(209))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		revertVersionAndVariables(t, seV209, 209)

		// Delete the variable to simulate pre-8.3.0 state where it didn't exist
		session.MustExec(t, seV209, "DELETE FROM mysql.global_variables WHERE variable_name='tidb_analyze_column_options'")
		session.MustExec(t, seV209, "commit")

		store.SetOption(session.StoreBootstrappedKey, nil)
		ver, err := session.GetBootstrapVersion(seV209)
		require.NoError(t, err)
		require.Equal(t, int64(209), ver)
		dom.Close()

		domCurrent, err := session.BootstrapSession(store)
		require.NoError(t, err)
		defer domCurrent.Close()

		seCurrent := session.CreateSessionAndSetID(t, store)
		ver, err = session.GetBootstrapVersion(seCurrent)
		require.NoError(t, err)
		require.Equal(t, session.CurrentBootstrapVersion, ver)

		// Check that the variable is set to "ALL" (by upgradeToVer210)
		r := session.MustExecToRecodeSet(t, seCurrent, "SELECT variable_value FROM mysql.global_variables WHERE variable_name='tidb_analyze_column_options'")
		req := r.NewChunk(nil)
		require.NoError(t, r.Next(ctx, req))
		require.Equal(t, 1, req.NumRows())
		row := req.GetRow(0)
		require.Equal(t, "ALL", row.GetString(0))
	})

	// Test case 2: Fresh 8.3.0 cluster (version 210) without explicit setting
	// After upgrade, should be set to "PREDICATE" to preserve 8.3.0 behavior
	t.Run("Fresh 8.3.0 upgrade without setting", func(t *testing.T) {
		store, dom := session.CreateStoreAndBootstrap(t)
		defer func() { require.NoError(t, store.Close()) }()

		seV210 := session.CreateSessionAndSetID(t, store)
		txn, err := store.Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		err = m.FinishBootstrap(int64(210))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		revertVersionAndVariables(t, seV210, 210)

		// Set the variable to "PREDICATE" to simulate the default 8.3.0 state
		// NOTE: When TiDB starts for the first time, it will insert the default value into mysql.global_variables.
		session.MustExec(t, seV210, "REPLACE INTO mysql.global_variables VALUES ('tidb_analyze_column_options', 'PREDICATE')")
		session.MustExec(t, seV210, "commit")

		store.SetOption(session.StoreBootstrappedKey, nil)
		ver, err := session.GetBootstrapVersion(seV210)
		require.NoError(t, err)
		require.Equal(t, int64(210), ver)
		dom.Close()

		domCurrent, err := session.BootstrapSession(store)
		require.NoError(t, err)
		defer domCurrent.Close()

		seCurrent := session.CreateSessionAndSetID(t, store)
		ver, err = session.GetBootstrapVersion(seCurrent)
		require.NoError(t, err)
		require.Equal(t, session.CurrentBootstrapVersion, ver)

		// Check that the variable is kept as "PREDICATE" after upgrade
		r := session.MustExecToRecodeSet(t, seCurrent, "SELECT variable_value FROM mysql.global_variables WHERE variable_name='tidb_analyze_column_options'")
		req := r.NewChunk(nil)
		require.NoError(t, r.Next(ctx, req))
		require.Equal(t, 1, req.NumRows())
		row := req.GetRow(0)
		require.Equal(t, "PREDICATE", row.GetString(0))
	})

	// Test case 3: 8.3.0 cluster with explicit "ALL" setting
	// The variable exists with value "ALL" (user explicitly set it)
	// Should remain "ALL" after upgrade
	t.Run("8.3.0 upgrade with explicit ALL setting", func(t *testing.T) {
		store, dom := session.CreateStoreAndBootstrap(t)
		defer func() { require.NoError(t, store.Close()) }()

		seV210 := session.CreateSessionAndSetID(t, store)
		txn, err := store.Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		err = m.FinishBootstrap(int64(210))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		revertVersionAndVariables(t, seV210, 210)

		// Set the variable to "ALL" to simulate user explicitly setting it
		session.MustExec(t, seV210, "REPLACE INTO mysql.global_variables VALUES ('tidb_analyze_column_options', 'ALL')")
		session.MustExec(t, seV210, "commit")

		store.SetOption(session.StoreBootstrappedKey, nil)
		ver, err := session.GetBootstrapVersion(seV210)
		require.NoError(t, err)
		require.Equal(t, int64(210), ver)
		dom.Close()

		domCurrent, err := session.BootstrapSession(store)
		require.NoError(t, err)
		defer domCurrent.Close()

		seCurrent := session.CreateSessionAndSetID(t, store)
		ver, err = session.GetBootstrapVersion(seCurrent)
		require.NoError(t, err)
		require.Equal(t, session.CurrentBootstrapVersion, ver)

		// Check that the variable remains "ALL" (unchanged)
		r := session.MustExecToRecodeSet(t, seCurrent, "SELECT variable_value FROM mysql.global_variables WHERE variable_name='tidb_analyze_column_options'")
		req := r.NewChunk(nil)
		require.NoError(t, r.Next(ctx, req))
		require.Equal(t, 1, req.NumRows())
		row := req.GetRow(0)
		require.Equal(t, "ALL", row.GetString(0))
	})

	// Test case 4: 8.3.0 cluster with explicit "PREDICATE" setting
	// The variable exists with value "PREDICATE" (user explicitly set it)
	// Should remain "PREDICATE" after upgrade
	t.Run("8.3.0 upgrade with explicit PREDICATE setting", func(t *testing.T) {
		store, dom := session.CreateStoreAndBootstrap(t)
		defer func() { require.NoError(t, store.Close()) }()

		seV210 := session.CreateSessionAndSetID(t, store)
		txn, err := store.Begin()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		err = m.FinishBootstrap(int64(210))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
		revertVersionAndVariables(t, seV210, 210)

		// Set the variable to "PREDICATE" to simulate user explicitly setting it
		session.MustExec(t, seV210, "REPLACE INTO mysql.global_variables VALUES ('tidb_analyze_column_options', 'PREDICATE')")
		session.MustExec(t, seV210, "commit")

		store.SetOption(session.StoreBootstrappedKey, nil)
		ver, err := session.GetBootstrapVersion(seV210)
		require.NoError(t, err)
		require.Equal(t, int64(210), ver)
		dom.Close()

		domCurrent, err := session.BootstrapSession(store)
		require.NoError(t, err)
		defer domCurrent.Close()

		seCurrent := session.CreateSessionAndSetID(t, store)
		ver, err = session.GetBootstrapVersion(seCurrent)
		require.NoError(t, err)
		require.Equal(t, session.CurrentBootstrapVersion, ver)

		// Check that the variable remains "PREDICATE" (unchanged)
		r := session.MustExecToRecodeSet(t, seCurrent, "SELECT variable_value FROM mysql.global_variables WHERE variable_name='tidb_analyze_column_options'")
		req := r.NewChunk(nil)
		require.NoError(t, r.Next(ctx, req))
		require.Equal(t, 1, req.NumRows())
		row := req.GetRow(0)
		require.Equal(t, "PREDICATE", row.GetString(0))
	})
}

func TestAnalyzeDistsqlConcurrencyByUpgrade750To850(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}
	ctx := context.Background()
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	// Upgrade from 7.5.0 to 8.5+ or above.
	ver750 := 180
	seV7 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(ver750))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV7, ver750)
	session.MustExec(t, seV7, fmt.Sprintf("delete from mysql.GLOBAL_VARIABLES where variable_name='%s'", vardef.TiDBAnalyzeDistSQLScanConcurrency))
	session.MustExec(t, seV7, "commit")
	store.SetOption(session.StoreBootstrappedKey, nil)

	// We are now in 7.5.0, check tidb_analyze_distsql_scan_concurrency should not exist.
	res := session.MustExecToRecodeSet(t, seV7, fmt.Sprintf("select * from mysql.GLOBAL_VARIABLES where variable_name='%s'", vardef.TiDBAnalyzeDistSQLScanConcurrency))
	chk := res.NewChunk(nil)
	err = res.Next(ctx, chk)
	require.NoError(t, err)
	require.Equal(t, 0, chk.NumRows())

	// Change the global variable tidb_distsql_scan_concurrency to 32.
	session.MustExec(t, seV7, "set @@global.tidb_distsql_scan_concurrency = 32")

	dom.Close()
	domCurVer, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domCurVer.Close()

	seCurVer := session.CreateSessionAndSetID(t, store)
	// We are now in version no lower than 8.5, tidb_analyze_distsql_scan_concurrency should be 32.
	res = session.MustExecToRecodeSet(t, seCurVer, "select @@global.tidb_analyze_distsql_scan_concurrency")
	chk = res.NewChunk(nil)
	err = res.Next(ctx, chk)
	require.NoError(t, err)
	require.Equal(t, 1, chk.NumRows())
	row := chk.GetRow(0)
	require.Equal(t, 1, row.Len())
	require.Equal(t, int64(32), row.GetInt64(0))
}

func TestAutoAnalyzeConcurrencyDefaultOnlyAffectsFreshBootstrap(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("select variable_value from mysql.global_variables where variable_name='tidb_auto_analyze_concurrency'").Check(testkit.Rows(strconv.Itoa(vardef.DefTiDBAutoAnalyzeConcurrency)))

	upgradeFromVersion := session.CurrentBootstrapVersion - 1
	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).FinishBootstrap(upgradeFromVersion))
	require.NoError(t, txn.Commit(context.Background()))
	revertVersionAndVariables(t, tk.Session(), int(upgradeFromVersion))
	tk.MustExec("update mysql.global_variables set variable_value='8' where variable_name='tidb_auto_analyze_concurrency'")
	store.SetOption(session.StoreBootstrappedKey, nil)
	dom.Close()

	domUpgraded, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domUpgraded.Close()

	testkit.NewTestKit(t, store).MustQuery("select variable_value from mysql.global_variables where variable_name='tidb_auto_analyze_concurrency'").Check(testkit.Rows("8"))
}

func TestBootstrapInNextGenInvalidSystemTable(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("this is only checked in next-gen kernel")
	}
	testenv.SetGOMAXPROCSForTest()
	if kerneltype.IsNextGen() {
		testenv.UpdateConfigForNextgen(t)
	}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/mockCreateSystemTableSQL", func(tbl *session.TableBasicInfo) {
		tbl.SQL = "create table t(id int primary key) partition by hash(id) partitions 4"
	})
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	_, err = session.BootstrapSession(store)
	require.ErrorContains(t, err, "system table should not be partitioned table")
}

// TestUpgradeVersion256PlanCacheSkipStatsOnBinding verifies that upgradeToVer256
// correctly initializes tidb_plan_cache_skip_stats_on_binding to ON when upgrading
// from a cluster at version 255 where the variable did not yet exist.
func TestUpgradeVersion256PlanCacheSkipStatsOnBinding(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV255 := session.CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(255))
	require.NoError(t, err)
	err = txn.Commit(context.Background())
	require.NoError(t, err)
	revertVersionAndVariables(t, seV255, 255)

	// Remove the variable to simulate a pre-256 cluster where it didn't exist yet.
	session.MustExec(t, seV255, "DELETE FROM mysql.global_variables WHERE variable_name='tidb_plan_cache_skip_stats_on_binding'")
	session.MustExec(t, seV255, "commit")

	store.SetOption(session.StoreBootstrappedKey, nil)
	ver, err := session.GetBootstrapVersion(seV255)
	require.NoError(t, err)
	require.Equal(t, int64(255), ver)
	dom.Close()

	domCurrent, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domCurrent.Close()

	seCurrent := session.CreateSessionAndSetID(t, store)
	ver, err = session.GetBootstrapVersion(seCurrent)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)

	// upgradeToVer256 must have initialized the variable to ON.
	r := session.MustExecToRecodeSet(t, seCurrent, "SELECT variable_value FROM mysql.global_variables WHERE variable_name='tidb_plan_cache_skip_stats_on_binding'")
	req := r.NewChunk(nil)
	require.NoError(t, r.Next(ctx, req))
	require.Equal(t, 1, req.NumRows())
	row := req.GetRow(0)
	require.Equal(t, "ON", row.GetString(0))
}

func TestUpgradeVersion284EnableTxnFile(t *testing.T) {
	tests := []struct {
		name          string
		legacyValue   string
		newValue      string
		expectedValue string
		rollback      bool
	}{
		{name: "legacy ON", legacyValue: "ON", newValue: "ON", expectedValue: "OFF"},
		{name: "legacy OFF", legacyValue: "OFF", newValue: "OFF", expectedValue: "ON"},
		{name: "target absent", legacyValue: "ON", expectedValue: "OFF"},
		{name: "legacy absent", newValue: "ON", expectedValue: "ON"},
		{name: "rollback on error", legacyValue: "ON", newValue: "ON", expectedValue: "ON", rollback: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			// The upgrade must start from 283 (= version284 - 1) so that the ver284
			// step under test actually runs; deriving it from CurrentBootstrapVersion
			// breaks on any branch that bumps the bootstrap version (issue #70691).
			const upgradeFromVersion = int64(283)
			var migrationCommitted atomicutil.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterUpgradeToVer284Commit", func(s sessionapi.Session) {
				migrationCommitted.Store(!s.GetSessionVars().InTxn())
			})
			var readInTxn atomicutil.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterUpgradeToVer284Read", func(s sessionapi.Session) {
				readInTxn.Store(s.GetSessionVars().InTxn())
			})
			var replacementUncommitted atomicutil.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterUpgradeToVer284Replace", func(sessionapi.Session) {
				observer := testkit.NewTestKit(t, store)
				expectedRows := testkit.Rows("tidb_disable_txn_file " + tt.legacyValue)
				if tt.newValue != "" {
					expectedRows = testkit.Rows(
						"tidb_disable_txn_file "+tt.legacyValue,
						"tidb_enable_txn_file "+tt.newValue,
					)
				}
				observer.MustQuery("SELECT variable_name, variable_value FROM mysql.global_variables WHERE variable_name IN ('tidb_disable_txn_file', 'tidb_enable_txn_file') ORDER BY variable_name").Check(expectedRows)
				observer.MustQuery("SELECT variable_value FROM mysql.tidb WHERE variable_name='tidb_server_version'").Check(
					testkit.Rows(fmt.Sprintf("%d", upgradeFromVersion)),
				)
				replacementUncommitted.Store(true)
			})
			var rollbackObserved atomicutil.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterUpgradeToVer284Rollback", func(s sessionapi.Session) {
				require.False(t, s.GetSessionVars().InTxn())
				observer := testkit.NewTestKit(t, store)
				observer.MustQuery("SELECT variable_name, variable_value FROM mysql.global_variables WHERE variable_name IN ('tidb_disable_txn_file', 'tidb_enable_txn_file') ORDER BY variable_name").Check(
					testkit.Rows(
						"tidb_disable_txn_file "+tt.legacyValue,
						"tidb_enable_txn_file "+tt.newValue,
					),
				)
				observer.MustQuery("SELECT variable_value FROM mysql.tidb WHERE variable_name='tidb_server_version'").Check(
					testkit.Rows(fmt.Sprintf("%d", upgradeFromVersion)),
				)
				rollbackObserved.Store(true)
				panic("upgradeToVer284 rollback observed")
			})
			if kerneltype.IsNextGen() && tt.rollback {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/mockUpgradeToVer284Error", "return()")
			}

			se := session.CreateSessionAndSetID(t, store)
			txn, err := store.Begin()
			require.NoError(t, err)
			m := meta.NewMutator(txn)
			require.NoError(t, m.FinishBootstrap(upgradeFromVersion))
			require.NoError(t, txn.Commit(context.Background()))
			revertVersionAndVariables(t, se, int(upgradeFromVersion))

			if tt.legacyValue == "" {
				session.MustExec(t, se, "DELETE FROM mysql.global_variables WHERE variable_name='tidb_disable_txn_file'")
			} else {
				session.MustExec(t, se, "REPLACE INTO mysql.global_variables VALUES (?, ?)", "tidb_disable_txn_file", tt.legacyValue)
			}
			if tt.newValue == "" {
				session.MustExec(t, se, "DELETE FROM mysql.global_variables WHERE variable_name='tidb_enable_txn_file'")
			} else {
				session.MustExec(t, se, "REPLACE INTO mysql.global_variables VALUES (?, ?)", "tidb_enable_txn_file", tt.newValue)
			}
			session.MustExec(t, se, "COMMIT")

			store.SetOption(session.StoreBootstrappedKey, nil)
			dom.Close()
			if kerneltype.IsNextGen() && tt.rollback {
				require.PanicsWithValue(t, "upgradeToVer284 rollback observed", func() {
					_, _ = session.BootstrapSession(store)
				})
				domCurrent, err := session.GetDomain(store)
				require.NoError(t, err)
				defer domCurrent.Close()
			} else {
				domCurrent, err := session.BootstrapSession(store)
				require.NoError(t, err)
				defer domCurrent.Close()
			}

			tk := testkit.NewTestKit(t, store)
			expectedRows := testkit.Rows("tidb_enable_txn_file " + tt.expectedValue)
			if kerneltype.IsNextGen() && tt.legacyValue != "" {
				expectedRows = testkit.Rows(
					"tidb_disable_txn_file "+tt.legacyValue,
					"tidb_enable_txn_file "+tt.expectedValue,
				)
			} else if kerneltype.IsClassic() {
				switch {
				case tt.legacyValue != "" && tt.newValue != "":
					expectedRows = testkit.Rows(
						"tidb_disable_txn_file "+tt.legacyValue,
						"tidb_enable_txn_file "+tt.newValue,
					)
				case tt.legacyValue != "":
					expectedRows = testkit.Rows("tidb_disable_txn_file " + tt.legacyValue)
				}
			}
			tk.MustQuery("SELECT variable_name, variable_value FROM mysql.global_variables WHERE variable_name IN ('tidb_disable_txn_file', 'tidb_enable_txn_file') ORDER BY variable_name").Check(
				expectedRows,
			)
			if kerneltype.IsNextGen() {
				require.True(t, readInTxn.Load())
				if tt.rollback {
					require.True(t, rollbackObserved.Load())
					require.False(t, migrationCommitted.Load())
				} else {
					require.True(t, migrationCommitted.Load())
				}
				if tt.legacyValue != "" {
					require.True(t, replacementUncommitted.Load())
				}
			}
		})
	}
}

func TestDefaultAnalyzeBackgroundOnlyAffectsFreshBootstrap(t *testing.T) {
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	defaultGroup, ok := dom.InfoSchema().ResourceGroupByName(ast.NewCIStr("default"))
	require.True(t, ok)
	require.NotNil(t, defaultGroup.Background)
	require.Equal(t, []string{kv.InternalTxnStats}, defaultGroup.Background.JobTypes)
	require.Zero(t, defaultGroup.Background.ResourceUtilLimit)

	// Next-gen has no upgrade path in its first release; skip the upgrade-only check below.
	if kerneltype.IsNextGen() {
		dom.Close()
		return
	}

	upgradeFromVersion := session.CurrentBootstrapVersion - 1
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.DropResourceGroup(meta.DefaultGroupMeta4Test().ID))
	require.NoError(t, m.FinishBootstrap(upgradeFromVersion))
	require.NoError(t, txn.Commit(context.Background()))
	store.SetOption(session.StoreBootstrappedKey, nil)
	dom.Close()

	domUpgraded, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer domUpgraded.Close()
	defaultGroup, ok = domUpgraded.InfoSchema().ResourceGroupByName(ast.NewCIStr("default"))
	require.True(t, ok)
	// The upgrade path should not backfill the fresh-bootstrap background setting.
	require.Nil(t, defaultGroup.Background)
}

func testMaskingPolicyUpgrade(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("This scenario uses a legacy classic-kernel bootstrap layout")
	}
	t.Cleanup(session.CaptureMockBootstrapStateForTest())
	for _, tc := range []struct {
		version  int
		preserve bool
	}{{189, false}, {220, false}, {233, false}, {233, true}} {
		version := tc.version
		t.Run(fmt.Sprintf("%d/preserve=%t", version, tc.preserve), func(t *testing.T) {
			store, dom := session.CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			tk := testkit.NewTestKit(t, store)
			if tc.preserve {
				tk.MustExec("create table test.masking_upgrade(c varchar(20))")
				tk.MustExec("insert into test.masking_upgrade values ('secret')")
				tk.MustExec("create masking policy p_upgrade on test.masking_upgrade(c) as mask_full(c)")
			}
			if version == 189 {
				tk.MustExec("alter table mysql.tidb_global_task modify dispatcher_id varchar(128)")
			}
			revertVersionAndVariables(t, tk.Session(), version)
			policyTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("mysql"), ast.NewCIStr("tidb_masking_policy"))
			require.NoError(t, err)
			mysqlDB, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("mysql"))
			require.True(t, ok)
			txn, err := store.Begin()
			require.NoError(t, err)
			m := meta.NewMutator(txn)
			if !tc.preserve {
				require.NoError(t, m.DropTableOrView(mysqlDB.ID, policyTable.Meta().ID))
			}
			require.NoError(t, m.FinishBootstrap(int64(version)))
			require.NoError(t, txn.Commit(context.Background()))
			store.SetOption(session.StoreBootstrappedKey, nil)
			tk.Session().Close()
			dom.Close()

			upgraded, err := session.BootstrapSession(store)
			require.NoError(t, err)
			defer upgraded.Close()
			tk = testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			if tc.preserve {
				tk.MustQuery("select count(*) from mysql.tidb_masking_policy").Check(testkit.Rows("1"))
				tableAfter, err := upgraded.InfoSchema().TableByName(context.Background(), ast.NewCIStr("mysql"), ast.NewCIStr("tidb_masking_policy"))
				require.NoError(t, err)
				require.Equal(t, policyTable.Meta().ID, tableAfter.Meta().ID)
			} else {
				tk.MustQuery("select count(*) from mysql.tidb_masking_policy").Check(testkit.Rows("0"))
				_, err := upgraded.InfoSchema().TableByName(context.Background(), ast.NewCIStr("mysql"), ast.NewCIStr("tidb_masking_policy"))
				require.NoError(t, err)

				tk.MustExec("create table masking_upgrade(c varchar(20))")
				tk.MustExec("insert into masking_upgrade values ('secret')")
				tk.MustExec("create masking policy p_upgrade on masking_upgrade(c) as mask_full(c)")
			}
			tk.MustQuery("select c from masking_upgrade").Check(testkit.Rows("XXXXXX"))
			got, err := session.GetBootstrapVersion(tk.Session())
			require.NoError(t, err)
			require.Equal(t, session.CurrentBootstrapVersion, got)
		})
	}
}

func testBootstrapRetriesUpgradeAfterInitFailure(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("This scenario uses a legacy classic-kernel bootstrap layout")
	}
	t.Cleanup(session.CaptureMockBootstrapStateForTest())
	store, dom := session.CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	tk := testkit.NewTestKit(t, store)
	revertVersionAndVariables(t, tk.Session(), 233)
	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).FinishBootstrap(233))
	require.NoError(t, txn.Commit(context.Background()))
	store.SetOption(session.StoreBootstrappedKey, nil)
	tk.Session().Close()
	dom.Close()

	// The first attempt fails before the upgrade runs. The store must not stay
	// cached as bootstrapped, or the retry would skip the upgrade.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/mockInitBootstrapDependentTablesError", "return(true)"))
	_, err = session.BootstrapSession(store)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/session/mockInitBootstrapDependentTablesError"))
	require.ErrorContains(t, err, "mock init bootstrap dependent tables error")

	upgraded, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer upgraded.Close()
	se := session.CreateSessionAndSetID(t, store)
	ver, err := session.GetBootstrapVersion(se)
	require.NoError(t, err)
	require.Equal(t, session.CurrentBootstrapVersion, ver)
}
