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

package session

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	"github.com/stretchr/testify/require"
)

func TestUpgradeToVer279BackfillsIgnoreInlistPlanDigest(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	ver278 := version278
	seV278 := CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(ver278))
	require.NoError(t, err)
	RevertVersionAndVariables(t, seV278, ver278)

	// Simulate a cluster upgraded through the old path where the variable existed in code
	// but its row was never backfilled into mysql.global_variables.
	MustExec(t, seV278, fmt.Sprintf(
		"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBIgnoreInlistPlanDigest,
	))
	err = txn.Commit(ctx)
	require.NoError(t, err)
	store.SetOption(StoreBootstrappedKey, nil)

	res := MustExecToRecodeSet(t, seV278, fmt.Sprintf(
		"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBIgnoreInlistPlanDigest,
	))
	chk := res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 0, chk.NumRows())
	require.NoError(t, res.Close())

	dom.Close()
	domCurVer, err := BootstrapSession(store)
	require.NoError(t, err)
	defer domCurVer.Close()

	seCurVer := CreateSessionAndSetID(t, store)
	ver, err := GetBootstrapVersion(seCurVer)
	require.NoError(t, err)
	require.Equal(t, currentBootstrapVersion, ver)

	res = MustExecToRecodeSet(t, seCurVer, fmt.Sprintf(
		"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBIgnoreInlistPlanDigest,
	))
	chk = res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, "OFF", chk.GetRow(0).GetString(1))
	require.NoError(t, res.Close())

	res = MustExecToRecodeSet(t, seCurVer, "select @@global.tidb_ignore_inlist_plan_digest")
	chk = res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, int64(0), chk.GetRow(0).GetInt64(0))
	require.NoError(t, res.Close())
}

func TestUpgradeToVer320AddsRestoreRouteIdentity(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	seV318 := CreateSessionAndSetID(t, store)
	MustExec(t, seV318, "ALTER TABLE mysql.tidb_restore_registry DROP INDEX unique_registration_params_v2")
	MustExec(t, seV318, "ALTER TABLE mysql.tidb_restore_registry DROP COLUMN route_hash")
	MustExec(t, seV318, "ALTER TABLE mysql.tidb_restore_registry DROP COLUMN route_strings")
	MustExec(t, seV318, "ALTER TABLE mysql.tidb_restore_registry DROP COLUMN source_filter_strings")
	MustExec(t, seV318, `ALTER TABLE mysql.tidb_restore_registry ADD UNIQUE INDEX unique_registration_params (
		filter_hash, start_ts, restored_ts, upstream_cluster_id, with_sys_table, cmd(256))`)

	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.FinishBootstrap(version318))
	RevertVersionAndVariables(t, seV318, version318)
	require.NoError(t, txn.Commit(ctx))
	store.SetOption(StoreBootstrappedKey, nil)
	seV318.Close()
	dom.Close()

	domCurrent, err := BootstrapSession(store)
	require.NoError(t, err)
	defer domCurrent.Close()
	seCurrent := CreateSessionAndSetID(t, store)
	defer seCurrent.Close()

	result := MustExecToRecodeSet(t, seCurrent, `SELECT COUNT(*) FROM information_schema.columns
		WHERE table_schema='mysql' AND table_name='tidb_restore_registry'
		AND column_name IN ('source_filter_strings', 'route_strings', 'route_hash')`)
	chunk := result.NewChunk(nil)
	require.NoError(t, result.Next(ctx, chunk))
	require.Equal(t, int64(3), chunk.GetRow(0).GetInt64(0))
	require.NoError(t, result.Close())
	result = MustExecToRecodeSet(t, seCurrent, `SELECT COUNT(*) FROM information_schema.columns
		WHERE table_schema='mysql' AND table_name='tidb_restore_registry'
		AND column_name IN ('source_filter_strings', 'route_strings') AND data_type='mediumtext'`)
	chunk = result.NewChunk(nil)
	require.NoError(t, result.Next(ctx, chunk))
	require.Equal(t, int64(2), chunk.GetRow(0).GetInt64(0))
	require.NoError(t, result.Close())
	result = MustExecToRecodeSet(t, seCurrent, `SELECT column_name, sub_part FROM information_schema.statistics
		WHERE table_schema='mysql' AND table_name='tidb_restore_registry'
		AND index_name='unique_registration_params_v2' AND non_unique=0 ORDER BY seq_in_index`)
	chunk = result.NewChunk(nil)
	require.NoError(t, result.Next(ctx, chunk))
	require.Equal(t, 7, chunk.NumRows())
	expectedIndexColumns := []string{"filter_hash", "route_hash", "start_ts", "restored_ts",
		"upstream_cluster_id", "with_sys_table", "cmd"}
	for i, expected := range expectedIndexColumns {
		require.Equal(t, expected, chunk.GetRow(i).GetString(0))
		if expected == "cmd" {
			require.Equal(t, int64(256), chunk.GetRow(i).GetInt64(1))
		} else {
			require.True(t, chunk.GetRow(i).IsNull(1))
		}
	}
	require.NoError(t, result.Close())
	result = MustExecToRecodeSet(t, seCurrent, `SELECT COUNT(*) FROM information_schema.statistics
		WHERE table_schema='mysql' AND table_name='tidb_restore_registry'
		AND index_name='unique_registration_params'`)
	chunk = result.NewChunk(nil)
	require.NoError(t, result.Next(ctx, chunk))
	require.Equal(t, int64(0), chunk.GetRow(0).GetInt64(0))
	require.NoError(t, result.Close())

	insert := `INSERT INTO mysql.tidb_restore_registry
		(filter_strings, filter_hash, source_filter_strings, route_strings, route_hash, start_ts, restored_ts,
		 upstream_cluster_id, with_sys_table, status, cmd)
		VALUES ('*.*', 'filter', 'db.t', ?, ?, 1, 2, 3, false, 'running', 'restore')`
	MustExec(t, seCurrent, insert, "[\"`db`.`t`:`x`.`t`\"]", "route-1")
	MustExec(t, seCurrent, insert, "[\"`db`.`t`:`y`.`t`\"]", "route-2")
}

func TestAdaptiveLimitScanClusterDefaults(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()
	se := CreateSessionAndSetID(t, store)
	assertValue := func(expected, sampledNDVThreshold string) {
		res := MustExecToRecodeSet(t, se, fmt.Sprintf(
			"select variable_value, @@global.tidb_enable_adaptive_limit_scan, @@session.tidb_enable_adaptive_limit_scan, (select variable_value from mysql.GLOBAL_VARIABLES where variable_name='%s') from mysql.GLOBAL_VARIABLES where variable_name='%s'",
			vardef.TiDBAnalyzeSampledNDVThreshold, vardef.TiDBEnableAdaptiveLimitScan,
		))
		defer func() { require.NoError(t, res.Close()) }()
		chk := res.NewChunk(nil)
		require.NoError(t, res.Next(ctx, chk))
		require.Equal(t, 1, chk.NumRows())
		require.Equal(t, expected, chk.GetRow(0).GetString(0))
		require.Equal(t, expected == vardef.On, chk.GetRow(0).GetInt64(1) == 1)
		require.Equal(t, expected == vardef.On, chk.GetRow(0).GetInt64(2) == 1)
		require.Equal(t, sampledNDVThreshold, chk.GetRow(0).GetString(3))
	}
	// tidb_enable_dist_task_auto_analyze has no session scope, so check only the global value.
	assertDistTaskAutoAnalyze := func(expected string) {
		res := MustExecToRecodeSet(t, se, fmt.Sprintf(
			"select variable_value, @@global.tidb_enable_dist_task_auto_analyze from mysql.GLOBAL_VARIABLES where variable_name='%s'",
			vardef.TiDBEnableDistTaskAutoAnalyze,
		))
		defer func() { require.NoError(t, res.Close()) }()
		chk := res.NewChunk(nil)
		require.NoError(t, res.Next(ctx, chk))
		require.Equal(t, 1, chk.NumRows())
		require.Equal(t, expected, chk.GetRow(0).GetString(0))
		require.Equal(t, expected == vardef.On, chk.GetRow(0).GetInt64(1) == 1)
	}
	// Initial bootstrap uses the new-cluster policy.
	assertValue(vardef.On, "100000000")
	// The upgrade backfill must preserve an existing value.
	upgradeToVer317(se, version316)
	upgradeToVer319(se, version318)
	upgradeToVer323(se, version322)
	assertValue(vardef.On, "100000000")
	assertDistTaskAutoAnalyze(vardef.On)

	// Simulate an existing cluster before the version317 backfill. It has no
	// ndv_rate column yet, and its saved options must not gain a rate.
	MustExec(t, se, "alter table mysql.analyze_options drop column ndv_rate")
	MustExec(t, se, "insert into mysql.analyze_options (table_id) values (1)")
	txn, err := store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).FinishBootstrap(int64(version316)))
	RevertVersionAndVariables(t, se, version316)
	MustExec(t, se, fmt.Sprintf(
		"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBEnableAdaptiveLimitScan,
	))
	MustExec(t, se, fmt.Sprintf(
		"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBAnalyzeSampledNDVThreshold,
	))
	MustExec(t, se, fmt.Sprintf(
		"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBEnableDistTaskAutoAnalyze,
	))
	require.NoError(t, txn.Commit(ctx))
	store.SetOption(StoreBootstrappedKey, nil)

	dom.Close()
	dom, err = BootstrapSession(store)
	require.NoError(t, err)
	defer dom.Close()
	se = CreateSessionAndSetID(t, store)

	ver, err := GetBootstrapVersion(se)
	require.NoError(t, err)
	require.Equal(t, currentBootstrapVersion, ver)
	assertValue(vardef.Off, "0")
	assertDistTaskAutoAnalyze(vardef.Off)
	res := MustExecToRecodeSet(t, se, "select ndv_rate from mysql.analyze_options where table_id = 1")
	defer func() { require.NoError(t, res.Close()) }()
	chk := res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, float64(-1), chk.GetRow(0).GetFloat64(0))
}

func TestUpgradeToVer282RefreshesBindingDigest(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	ver250 := version250
	seV250 := CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(ver250))
	require.NoError(t, err)
	RevertVersionAndVariables(t, seV250, ver250)
	err = txn.Commit(ctx)
	require.NoError(t, err)

	// Start from bootstrap version 250 so the next bootstrap runs through the
	// later upgrade chain, including upgradeToVer282.
	// The test still executes on current code, so rows created below need their
	// persisted digest fields rewritten to the pre-v282 algorithm explicitly.
	ver, err := GetBootstrapVersion(seV250)
	require.NoError(t, err)
	require.Equal(t, int64(ver250), ver)

	MustExec(t, seV250, "use test")
	MustExec(t, seV250, "create table t_simple(a int, b int, key idx_simple_a(a), key idx_simple_b(b))")
	MustExec(t, seV250, "create table t_issue(a int, b int, key idx_issue_a(a), key idx_issue_b(b))")

	simpleBindSQL := "select /*+ use_index(t_simple, idx_simple_b) */ * from t_simple where a = 1"
	issueBindSQL := "select /*+ use_index(t_issue, idx_issue_b) */ * from t_issue where ((a = 1) and (b = 1))"
	// These extra bindings only differ by redundant parentheses. Before the
	// issue #67363 digest fix they have different sql_digest values, but after
	// upgradeToVer282 refreshes the digest they collapse to the same binding key.
	// Their timestamps are older than the binding created through SQL above, so
	// that row remains the deterministic winner and these rows become losers.
	duplicateIssueBindings := []struct {
		bindSQL    string
		querySQL   string
		createTime string
		updateTime string
	}{
		{
			bindSQL:    "select /*+ use_index(t_issue, idx_issue_b) */ * from t_issue where (((a = 1)) and (b = 1))",
			querySQL:   "select * from t_issue where (((a = 1)) and (b = 1))",
			createTime: "2000-01-03 00:00:00.000000",
			updateTime: "2000-01-03 00:00:00.000000",
		},
		{
			bindSQL:    "select /*+ use_index(t_issue, idx_issue_b) */ * from t_issue where ((a = 1) and ((b = 1)))",
			querySQL:   "select * from t_issue where ((a = 1) and ((b = 1)))",
			createTime: "2000-01-02 00:00:00.000000",
			updateTime: "2000-01-02 00:00:00.000000",
		},
	}
	MustExec(t, seV250, "create global binding for select * from t_simple where a = 1 using "+simpleBindSQL)
	MustExec(t, seV250, "create global binding for select * from t_issue where ((a = 1) and (b = 1)) using "+issueBindSQL)

	issueDigestV282 := getEnabledBindingSQLDigest(t, seV250, "idx_issue_b")
	issuePlanDigest := "issue-plan-digest-v282"
	require.NotEmpty(t, issueDigestV282)
	simpleOriginalPreV282, simpleDigestPreV282 := normalizeBindingDigestBeforeVer282(t, simpleBindSQL, "test")
	issueOriginalPreV282, issueDigestPreV282 := normalizeBindingDigestBeforeVer282(t, issueBindSQL, "test")
	// Simulate bindings that were persisted before version 282. The simple
	// binding should normalize to the same digest after upgrade, while the issue
	// binding should move from the old parenthesized digest to issueDigestV282.
	MustExec(t, seV250, "update mysql.bind_info set original_sql = ?, sql_digest = ? where bind_sql like ?", simpleOriginalPreV282, simpleDigestPreV282, "%idx_simple_b%")
	MustExec(t, seV250, "update mysql.bind_info set original_sql = ?, sql_digest = ?, plan_digest = ? where bind_sql like ?", issueOriginalPreV282, issueDigestPreV282, issuePlanDigest, "%idx_issue_b%")
	oldIssueDigests := map[string]struct{}{issueDigestPreV282: {}}
	for _, duplicate := range duplicateIssueBindings {
		duplicateDigest := insertBindingWithOldDigest(t, seV250, duplicate.bindSQL, duplicate.createTime, duplicate.updateTime, issuePlanDigest)
		require.NotContains(t, oldIssueDigests, duplicateDigest)
		oldIssueDigests[duplicateDigest] = struct{}{}
	}
	// Keep one unparsable row on the post-v282 digest pair. Even though it cannot
	// be refreshed, upgradeToVer282 must clear its plan_digest; otherwise updating
	// a valid row to issueDigestV282 could hit digest_index.
	invalidBindSQL := "invalid binding"
	MustExec(t, seV250, `insert into mysql.bind_info
		(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest)
		values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"select * from `test` . `t_issue` where `a` = ? and `b` = ?",
		invalidBindSQL,
		"test",
		"enabled",
		"2000-01-01 00:00:00.000000",
		"2000-01-01 00:00:00.000000",
		"",
		"",
		"manual",
		issueDigestV282,
		issuePlanDigest,
	)

	simpleDigestBefore := getBindingSQLDigest(t, seV250, "idx_simple_b")
	issueDigestBefore := issueDigestPreV282

	// Reboot the store into the current bootstrap version. This is the point
	// where upgradeToVer282 scans mysql.bind_info and refreshes binding digests.
	store.SetOption(StoreBootstrappedKey, nil)
	seV250.Close()
	dom.Close()
	domCurVer, err := BootstrapSession(store)
	require.NoError(t, err)
	defer domCurVer.Close()

	seCurVer := CreateSessionAndSetID(t, store)
	defer seCurVer.Close()
	ver, err = GetBootstrapVersion(seCurVer)
	require.NoError(t, err)
	require.Equal(t, currentBootstrapVersion, ver)

	simpleDigestAfter := getBindingSQLDigest(t, seCurVer, "idx_simple_b")
	issueDigestAfter := getEnabledBindingSQLDigest(t, seCurVer, "idx_issue_b")
	require.Equal(t, simpleDigestBefore, simpleDigestAfter)
	require.NotEqual(t, issueDigestBefore, issueDigestAfter)
	// After all parenthesized forms collapse to the same digest pair, only the
	// deterministic winner should stay enabled. Duplicate losers are marked
	// deleted and their digest pair is cleared to avoid unique-index conflicts.
	requireBindingStatusCounts(t, seCurVer, "idx_issue_b", map[string]int64{
		"deleted": int64(len(duplicateIssueBindings)),
		"enabled": 1,
	})
	for _, duplicate := range duplicateIssueBindings {
		requireBindingDeletedAndDigestPairCleared(t, seCurVer, duplicate.bindSQL)
	}
	requireBindingPlanDigestCleared(t, seCurVer, invalidBindSQL, issueDigestV282)

	// The deleted duplicates should not matter to query behavior. Every
	// parenthesis variant now normalizes to the enabled winner and can still take
	// effect through the refreshed binding digest.
	MustExec(t, seCurVer, "admin reload bindings")
	MustExec(t, seCurVer, "use test")
	MustExec(t, seCurVer, "select * from t_simple where a = 1")
	requireLastPlanFromBinding(t, seCurVer)
	MustExec(t, seCurVer, "select * from t_issue where a = 1 and b = 1")
	requireLastPlanFromBinding(t, seCurVer)
	MustExec(t, seCurVer, "select * from t_issue where ((a = 1) and (b = 1))")
	requireLastPlanFromBinding(t, seCurVer)
	MustExec(t, seCurVer, "select * from t_issue where (((a = 1) and (b = 1)))")
	requireLastPlanFromBinding(t, seCurVer)
	for _, duplicate := range duplicateIssueBindings {
		MustExec(t, seCurVer, duplicate.querySQL)
		requireLastPlanFromBinding(t, seCurVer)
	}
}

func TestUpgradeToVer281BackfillsDefaultStringMatchSelectivity(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	ver280 := version280
	seV280 := CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(ver280))
	require.NoError(t, err)
	RevertVersionAndVariables(t, seV280, ver280)

	// Simulate a cluster upgraded through the old path where the variable existed in code
	// but its row was never backfilled into mysql.global_variables.
	MustExec(t, seV280, fmt.Sprintf(
		"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBDefaultStrMatchSelectivity,
	))
	err = txn.Commit(ctx)
	require.NoError(t, err)
	store.SetOption(StoreBootstrappedKey, nil)

	res := MustExecToRecodeSet(t, seV280, fmt.Sprintf(
		"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBDefaultStrMatchSelectivity,
	))
	chk := res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 0, chk.NumRows())
	require.NoError(t, res.Close())

	dom.Close()
	domCurVer, err := BootstrapSession(store)
	require.NoError(t, err)
	defer domCurVer.Close()

	seCurVer := CreateSessionAndSetID(t, store)
	ver, err := GetBootstrapVersion(seCurVer)
	require.NoError(t, err)
	require.Equal(t, currentBootstrapVersion, ver)

	res = MustExecToRecodeSet(t, seCurVer, fmt.Sprintf(
		"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
		vardef.TiDBDefaultStrMatchSelectivity,
	))
	chk = res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, "0.8", chk.GetRow(0).GetString(1))
	require.NoError(t, res.Close())

	res = MustExecToRecodeSet(t, seCurVer, "select cast(@@global.tidb_default_string_match_selectivity as char)")
	chk = res.NewChunk(nil)
	require.NoError(t, res.Next(ctx, chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, "0.8", chk.GetRow(0).GetString(0))
	require.NoError(t, res.Close())
}

func TestUpgradeToVer283BackfillsAnalyzeDefaultOptions(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	analyzeDefaults := []struct {
		name  string
		value string
	}{
		{vardef.TiDBAnalyzeDefaultNumBuckets, fmt.Sprint(vardef.DefTiDBAnalyzeDefaultNumBuckets)},
		{vardef.TiDBAnalyzeDefaultNumTopN, fmt.Sprint(vardef.DefTiDBAnalyzeDefaultNumTopN)},
	}

	ctx := context.Background()
	store, dom := CreateStoreAndBootstrap(t)
	defer func() { require.NoError(t, store.Close()) }()

	ver282 := version282
	seV282 := CreateSessionAndSetID(t, store)
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	err = m.FinishBootstrap(int64(ver282))
	require.NoError(t, err)
	RevertVersionAndVariables(t, seV282, ver282)

	for _, variable := range analyzeDefaults {
		MustExec(t, seV282, fmt.Sprintf(
			"delete from mysql.GLOBAL_VARIABLES where variable_name='%s'",
			variable.name,
		))
	}
	err = txn.Commit(ctx)
	require.NoError(t, err)
	store.SetOption(StoreBootstrappedKey, nil)

	for _, variable := range analyzeDefaults {
		res := MustExecToRecodeSet(t, seV282, fmt.Sprintf(
			"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
			variable.name,
		))
		chk := res.NewChunk(nil)
		require.NoError(t, res.Next(ctx, chk))
		require.Equal(t, 0, chk.NumRows())
		require.NoError(t, res.Close())
	}

	dom.Close()
	domCurVer, err := BootstrapSession(store)
	require.NoError(t, err)
	defer domCurVer.Close()

	seCurVer := CreateSessionAndSetID(t, store)
	ver, err := GetBootstrapVersion(seCurVer)
	require.NoError(t, err)
	require.Equal(t, currentBootstrapVersion, ver)

	for _, variable := range analyzeDefaults {
		res := MustExecToRecodeSet(t, seCurVer, fmt.Sprintf(
			"select * from mysql.GLOBAL_VARIABLES where variable_name='%s'",
			variable.name,
		))
		chk := res.NewChunk(nil)
		require.NoError(t, res.Next(ctx, chk))
		require.Equal(t, 1, chk.NumRows())
		require.Equal(t, variable.value, chk.GetRow(0).GetString(1))
		require.NoError(t, res.Close())

		res = MustExecToRecodeSet(t, seCurVer, fmt.Sprintf("select cast(@@global.%s as char)", variable.name))
		chk = res.NewChunk(nil)
		require.NoError(t, res.Next(ctx, chk))
		require.Equal(t, 1, chk.NumRows())
		require.Equal(t, variable.value, chk.GetRow(0).GetString(0))
		require.NoError(t, res.Close())
	}
}

func TestCloudStorageAllowedEndpointsClusterDefaults(t *testing.T) {
	const removeSetting = "delete from mysql.global_variables where variable_name='tidb_cloud_storage_allowed_endpoints'"
	missingValue := ""
	if kerneltype.IsClassic() {
		missingValue = "*"
	}
	for _, tc := range []struct {
		name, setup, semVersion, want string
		expectRow                     bool
	}{
		{"missing", removeSetting, "", missingValue, kerneltype.IsClassic()},
		{"missing with SEM v1", removeSetting, sem.V1, "", false},
		{"missing with SEM v2", removeSetting, sem.V2, "", false},
		{"empty", "set global tidb_cloud_storage_allowed_endpoints = ''", "", "", true},
		{"configured", "set global tidb_cloud_storage_allowed_endpoints = '*.example.com'", "", "*.example.com", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()
			se := CreateSessionAndSetID(t, store)
			assertValue := func(expected string, expectRow bool) {
				t.Helper()
				res := MustExecToRecodeSet(t, se, "select variable_value, @@global.tidb_cloud_storage_allowed_endpoints from mysql.global_variables where variable_name='tidb_cloud_storage_allowed_endpoints'")
				defer func() { require.NoError(t, res.Close()) }()
				chk := res.NewChunk(nil)
				require.NoError(t, res.Next(context.Background(), chk))
				if !expectRow {
					require.Equal(t, 0, chk.NumRows())
					return
				}
				require.Equal(t, 1, chk.NumRows())
				require.Equal(t, expected, chk.GetRow(0).GetString(0))
				require.Equal(t, expected, chk.GetRow(0).GetString(1))
			}
			assertValue("", true)
			MustExec(t, se, tc.setup)
			RevertVersionAndVariables(t, se, version323)
			txn, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, meta.NewMutator(txn).FinishBootstrap(version323))
			require.NoError(t, txn.Commit(context.Background()))
			store.SetOption(StoreBootstrappedKey, nil)
			se.Close()
			dom.Close()

			if tc.semVersion != "" {
				origVersion := mysql.TiDBReleaseVersion
				defer func() { mysql.TiDBReleaseVersion = origVersion }()
				defer sem.SwitchToSEMForTest(t, tc.semVersion)()
			}
			dom, err = BootstrapSession(store)
			require.NoError(t, err)
			defer dom.Close()
			se = CreateSessionAndSetID(t, store)
			defer se.Close()
			assertValue(tc.want, tc.expectRow)
			if !tc.expectRow {
				res := MustExecToRecodeSet(t, se, "select @@global.tidb_cloud_storage_allowed_endpoints")
				defer func() { require.NoError(t, res.Close()) }()
				chk := res.NewChunk(nil)
				require.NoError(t, res.Next(context.Background(), chk))
				require.Equal(t, 1, chk.NumRows())
				require.Empty(t, chk.GetRow(0).GetString(0))
			}
		})
	}
}

func insertBindingWithOldDigest(t *testing.T, se sessionapi.Session, bindSQL, createTime, updateTime, planDigest string) string {
	originalSQL, sqlDigest := normalizeBindingDigestBeforeVer282(t, bindSQL, "test")
	MustExec(t, se, `insert into mysql.bind_info
		(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest)
		values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		originalSQL,
		bindSQL,
		"test",
		"enabled",
		createTime,
		updateTime,
		"",
		"",
		"manual",
		sqlDigest,
		planDigest,
	)
	return sqlDigest
}

func normalizeBindingDigestBeforeVer282(t *testing.T, sql, defaultDB string) (string, string) {
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	var sb strings.Builder
	restoreFlags := format.RestoreStringSingleQuotes |
		format.RestoreSpacesAroundBinaryOperation |
		format.RestoreStringWithoutCharset |
		format.RestoreNameBackQuotes
	restoreCtx := format.NewRestoreCtx(restoreFlags, &sb)
	restoreCtx.DefaultDB = defaultDB
	require.NoError(t, stmt.Restore(restoreCtx))

	normalized, digest := parser.NormalizeDigestForBinding(sb.String())
	return normalized, digest.String()
}

func getBindingSQLDigest(t *testing.T, se sessionapi.Session, indexName string) string {
	sqlDigest, _ := getBindingDigestPair(t, se, indexName)
	return sqlDigest
}

func getEnabledBindingSQLDigest(t *testing.T, se sessionapi.Session, indexName string) string {
	rs := MustExecToRecodeSet(t, se, "select sql_digest from mysql.bind_info where status = 'enabled' and bind_sql like ?", "%"+indexName+"%")
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	sqlDigest := req.GetRow(0).GetString(0)
	require.NoError(t, rs.Close())
	return sqlDigest
}

func getBindingDigestPair(t *testing.T, se sessionapi.Session, indexName string) (string, string) {
	rs := MustExecToRecodeSet(t, se, "select sql_digest, plan_digest from mysql.bind_info where bind_sql like ?", "%"+indexName+"%")
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	sqlDigest := req.GetRow(0).GetString(0)
	planDigest := req.GetRow(0).GetString(1)
	require.NoError(t, rs.Close())
	return sqlDigest, planDigest
}

func requireBindingStatusCounts(t *testing.T, se sessionapi.Session, indexName string, expected map[string]int64) {
	rs := MustExecToRecodeSet(t, se, "select status, count(*) from mysql.bind_info where bind_sql like ? group by status", "%"+indexName+"%")
	req := rs.NewChunk(nil)
	actual := make(map[string]int64)
	for {
		require.NoError(t, rs.Next(context.Background(), req))
		if req.NumRows() == 0 {
			break
		}
		for i := range req.NumRows() {
			row := req.GetRow(i)
			actual[row.GetString(0)] = row.GetInt64(1)
		}
		req.Reset()
	}
	require.Equal(t, expected, actual)
	require.NoError(t, rs.Close())
}

func requireBindingDeletedAndDigestPairCleared(t *testing.T, se sessionapi.Session, bindSQL string) {
	rs := MustExecToRecodeSet(t, se, "select status, sql_digest, plan_digest from mysql.bind_info where bind_sql = ?", bindSQL)
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, "deleted", req.GetRow(0).GetString(0))
	require.True(t, req.GetRow(0).IsNull(1))
	require.True(t, req.GetRow(0).IsNull(2))
	require.NoError(t, rs.Close())
}

func requireBindingPlanDigestCleared(t *testing.T, se sessionapi.Session, bindSQL, sqlDigest string) {
	rs := MustExecToRecodeSet(t, se, "select status, sql_digest, plan_digest from mysql.bind_info where bind_sql = ?", bindSQL)
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, "enabled", req.GetRow(0).GetString(0))
	require.Equal(t, sqlDigest, req.GetRow(0).GetString(1))
	require.True(t, req.GetRow(0).IsNull(2))
	require.NoError(t, rs.Close())
}

func requireLastPlanFromBinding(t *testing.T, se sessionapi.Session) {
	rs := MustExecToRecodeSet(t, se, "select @@last_plan_from_binding")
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, int64(1), req.GetRow(0).GetInt64(0))
	require.NoError(t, rs.Close())
}

func TestUpgradeToVer326KeepsSharedLockPromotion(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Skip this case because there is no upgrade in the first release of next-gen kernel")
	}

	const name = vardef.TiDBEnableSharedLockPromotion
	for _, tc := range []struct {
		stored string // the row before the upgrade, empty if there is none
		want   string
	}{
		{stored: "", want: vardef.Off},
		{stored: vardef.Off, want: vardef.Off},
		{stored: vardef.On, want: vardef.On},
	} {
		t.Run("stored="+tc.stored, func(t *testing.T) {
			ctx := context.Background()
			store, dom := CreateStoreAndBootstrap(t)
			defer func() { require.NoError(t, store.Close()) }()

			// A new cluster gets the new default.
			require.Equal(t, vardef.On, globalVariableRow(t, CreateSessionAndSetID(t, store), name))

			seV325 := CreateSessionAndSetID(t, store)
			txn, err := store.Begin()
			require.NoError(t, err)
			require.NoError(t, meta.NewMutator(txn).FinishBootstrap(int64(version325)))
			RevertVersionAndVariables(t, seV325, version325)
			MustExec(t, seV325, fmt.Sprintf("delete from mysql.GLOBAL_VARIABLES where variable_name='%s'", name))
			if tc.stored != "" {
				MustExec(t, seV325, fmt.Sprintf("insert into mysql.GLOBAL_VARIABLES values ('%s', '%s')", name, tc.stored))
			}
			require.NoError(t, txn.Commit(ctx))
			store.SetOption(StoreBootstrappedKey, nil)
			require.Equal(t, tc.stored, globalVariableRow(t, seV325, name))

			dom.Close()
			domCurVer, err := BootstrapSession(store)
			require.NoError(t, err)
			defer domCurVer.Close()

			seCurVer := CreateSessionAndSetID(t, store)
			ver, err := GetBootstrapVersion(seCurVer)
			require.NoError(t, err)
			require.Equal(t, currentBootstrapVersion, ver)
			require.Equal(t, tc.want, globalVariableRow(t, seCurVer, name))
			require.Equal(t, tc.want == vardef.On, seCurVer.GetSessionVars().SharedLockPromotion)
		})
	}
}

// globalVariableRow returns the stored value of a global variable, empty if it has no row.
func globalVariableRow(t *testing.T, se sessionapi.Session, name string) string {
	res := MustExecToRecodeSet(t, se, fmt.Sprintf("select variable_value from mysql.GLOBAL_VARIABLES where variable_name='%s'", name))
	defer func() { require.NoError(t, res.Close()) }()
	chk := res.NewChunk(nil)
	require.NoError(t, res.Next(context.Background(), chk))
	if chk.NumRows() == 0 {
		return ""
	}
	return chk.GetRow(0).GetString(0)
}
