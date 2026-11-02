package core

import (
	"context"
	"testing"
	"time"

	pkdbrepl "github.com/pingcap/tidb/pkg/domain/pkdb_repl"
	"github.com/pingcap/tidb/pkg/kv"
	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
	"github.com/tikv/pd/client/constants"
	"go.etcd.io/etcd/tests/v3/integration"
)

// TestStandbyReadPathsIgnoreSourceTiFlash starts with replicated, available
// TiFlash metadata, enables the real standby role through etcd, and checks that
// ordinary reads retain TiKV while TiFlash-only reads fail immediately. Leaving
// standby mode must make the unchanged TiFlash metadata usable again.
func TestStandbyReadPathsIgnoreSourceTiFlash(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	cli := cluster.RandClient()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})

	sctx := mock.NewContext()
	name, dbName := model.NewCIStr("t"), model.NewCIStr("test")
	tbl := tables.MockTableFromMeta(&metamodel.TableInfo{
		ID: 1, Name: name, State: metamodel.StatePublic,
		TiFlashReplica: &metamodel.TiFlashReplicaInfo{Count: 1, Available: true},
	})
	pathsForRole := func() []kv.StoreType {
		paths, err := getPossibleAccessPaths(sctx, &hint.PlanHints{}, nil, tbl, dbName, name, false, false)
		require.NoError(t, err)
		paths, err = filterPathByIsolationRead(sctx, paths, name, dbName)
		require.NoError(t, err)
		engines := make([]kv.StoreType, 0, len(paths))
		for _, path := range paths {
			engines = append(engines, path.StoreType)
		}
		return engines
	}

	require.False(t, pkdbrepl.IsStandbyMode())
	require.ElementsMatch(t, []kv.StoreType{kv.TiKV, kv.TiFlash}, pathsForRole())
	_, err := cli.Put(ctx, constants.PkdbEtcdStandbyModeKey, "1")
	require.NoError(t, err)
	pkdbrepl.InitStandby(ctx, cli)
	go func() {
		defer close(done)
		pkdbrepl.WatchStandby(ctx, cli)
	}()
	defer func() {
		cancel()
		<-done
	}()
	require.True(t, pkdbrepl.IsStandbyMode())
	require.Equal(t, []kv.StoreType{kv.TiKV}, pathsForRole())

	require.NoError(t, sctx.GetSessionVars().SetSystemVar(variable.TiDBIsolationReadEngines, "tiflash"))
	paths, err := getPossibleAccessPaths(sctx, &hint.PlanHints{}, nil, tbl, dbName, name, false, false)
	require.NoError(t, err)
	_, err = filterPathByIsolationRead(sctx, paths, name, dbName)
	require.ErrorContains(t, err, "No access path")

	require.NoError(t, sctx.GetSessionVars().SetSystemVar(variable.TiDBIsolationReadEngines, "tikv,tiflash,tidb"))
	_, err = cli.Put(ctx, constants.PkdbEtcdStandbyModeKey, "0")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !pkdbrepl.IsStandbyMode() }, 5*time.Second, 10*time.Millisecond)
	require.ElementsMatch(t, []kv.StoreType{kv.TiKV, kv.TiFlash}, pathsForRole())
}

func TestGetLogReplOptsMap(t *testing.T) {
	ret, err := getLogReplOptsMap([]*ast.LogReplicationOpt{})
	require.NoError(t, err)
	require.Len(t, ret, 0)

	ret, err = getLogReplOptsMap([]*ast.LogReplicationOpt{
		{
			Tp:    ast.LogReplicationOptSourceHost,
			Value: "host",
		},
		{
			Tp:        ast.LogReplicationOptSourcePort,
			UintValue: 1234,
		},
	})
	require.NoError(t, err)
	require.Len(t, ret, 2)

	ret, err = getLogReplOptsMap([]*ast.LogReplicationOpt{
		{
			Tp:    ast.LogReplicationOptSourceHost,
			Value: "host",
		},
		{
			Tp:    ast.LogReplicationOptSourceHost,
			Value: "host-2",
		},
	})
	require.ErrorContains(t, err, "duplicate option type: SOURCE_HOST")
}

// TestIllegalAlterLogRepl builds invalid ALTER requests and checks that option
// conflicts, unknown modes and invalid degradation timeouts fail before execution.
func TestIllegalAlterLogRepl(t *testing.T) {
	b := &PlanBuilder{}
	ctx := context.Background()

	sourceID := uint64(1234)

	cases := []struct {
		name   string
		a      *ast.AlterLogReplication
		errMsg string
	}{
		{
			name: "change-source-with-options",
			a: &ast.AlterLogReplication{
				Name:               model.NewCIStr("repl"),
				NewSourceClusterID: &sourceID,
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: uint64(ast.ProtectionModeMaximumProtection)},
				},
			},
			errMsg: "ALTER LOG REPLICATION CHANGE SOURCE cannot be combined with option list",
		},
		{
			name: "unsupported-option",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptSourceHost, Value: "host"},
				},
			},
			errMsg: "SOURCE_HOST is not supported in ALTER LOG REPLICATION",
		},
		{
			name: "degrade-timeout-without-max-availability",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptDegradeTimeout, Value: "10s"},
				},
			},
			errMsg: "DEGRADE_TIMEOUT is only allowed when PROTECTION_MODE is MAXIMUM_AVAILABILITY",
		},
		{
			name: "max-availability-without-degrade-timeout",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: uint64(ast.ProtectionModeMaximumAvailability)},
				},
			},
			errMsg: "DEGRADE_TIMEOUT is required when PROTECTION_MODE is MAXIMUM_AVAILABILITY",
		},
		{
			name: "invalid-protection-mode",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: 3},
				},
			},
			errMsg: "invalid PROTECTION_MODE value: 3",
		},
		{
			name: "invalid-degrade-timeout-value",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: uint64(ast.ProtectionModeMaximumAvailability)},
					{Tp: ast.LogReplicationOptDegradeTimeout, Value: "bad-duration"},
				},
			},
			errMsg: "invalid DEGRADE_TIMEOUT value",
		},
		{
			name: "non-positive-degrade-timeout",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: uint64(ast.ProtectionModeMaximumAvailability)},
					{Tp: ast.LogReplicationOptDegradeTimeout, Value: "0s"},
				},
			},
			errMsg: "DEGRADE_TIMEOUT must be greater than 0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := b.buildAdminAlterLogReplication(ctx, tc.a)
			require.Nil(t, p)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestBuildAdminCreateLogReplicationDetached(t *testing.T) {
	b := &PlanBuilder{}
	ctx := context.Background()

	p, err := b.buildAdminCreateLogReplication(ctx, &ast.CreateLogReplication{
		Name: model.NewCIStr("repl"),
		Opts: []*ast.LogReplicationOpt{
			{Tp: ast.LogReplicationOptSourceHost, Value: "127.0.0.1"},
			{Tp: ast.LogReplicationOptDetached},
		},
	})
	require.NoError(t, err)

	createPlan, ok := p.(*CreateLogReplication)
	require.True(t, ok)
	require.True(t, createPlan.Detached)
	require.Equal(t, 1, createPlan.Schema().Len())
	require.Equal(t, "WORKFLOW_ID", createPlan.OutputNames()[0].ColName.O)
}

// TestIllegalCreateLogReplication passes an unknown mode and requires CREATE
// planning to reject it without constructing an executable plan.
func TestIllegalCreateLogReplication(t *testing.T) {
	b := &PlanBuilder{}
	ctx := context.Background()

	p, err := b.buildAdminCreateLogReplication(ctx, &ast.CreateLogReplication{
		Name: model.NewCIStr("repl"),
		Opts: []*ast.LogReplicationOpt{
			{Tp: ast.LogReplicationOptSourceHost, Value: "127.0.0.1"},
			{Tp: ast.LogReplicationOptProtectionMode, UintValue: 3},
		},
	})
	require.Nil(t, p)
	require.ErrorContains(t, err, "invalid PROTECTION_MODE value: 3")
}

func TestParseDegradeTimeoutOption(t *testing.T) {
	cases := []struct {
		name           string
		mode           ast.ProtectionMode
		optsMap        map[ast.LogReplicationOptType]*ast.LogReplicationOpt
		wantTimeoutSec uint64
		errMsg         string
	}{
		{
			name:    "no-timeout-no-max-availability",
			mode:    ast.ProtectionModeMaximumProtection,
			optsMap: nil,
		},
		{
			name:    "no-timeout-but-max-availability",
			mode:    ast.ProtectionModeMaximumAvailability,
			optsMap: nil,
			errMsg:  "DEGRADE_TIMEOUT is required when PROTECTION_MODE is MAXIMUM_AVAILABILITY",
		},
		{
			name: "timeout-without-max-availability",
			mode: ast.ProtectionModeMaximumProtection,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "10s"},
			},
			errMsg: "DEGRADE_TIMEOUT is only allowed when PROTECTION_MODE is MAXIMUM_AVAILABILITY",
		},
		{
			name: "invalid-duration-missing-unit",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "10"},
			},
			errMsg: "invalid DEGRADE_TIMEOUT value: 10",
		},
		{
			name: "invalid-duration-bad-string",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "bad-duration"},
			},
			errMsg: "invalid DEGRADE_TIMEOUT value: bad-duration",
		},
		{
			name: "non-positive-duration-zero",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "0s"},
			},
			errMsg: "DEGRADE_TIMEOUT must be greater than 0",
		},
		{
			name: "non-positive-duration-negative",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "-1s"},
			},
			errMsg: "DEGRADE_TIMEOUT must be greater than 0",
		},
		{
			name: "positive-duration-less-than-one-second",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "500ms"},
			},
			errMsg: "the minimal value of DEGRADE_TIMEOUT is 1 second, got 500ms",
		},
		{
			name: "valid-duration-mixed-units",
			mode: ast.ProtectionModeMaximumAvailability,
			optsMap: map[ast.LogReplicationOptType]*ast.LogReplicationOpt{
				ast.LogReplicationOptDegradeTimeout: {Tp: ast.LogReplicationOptDegradeTimeout, Value: "1m30s"},
			},
			wantTimeoutSec: 90,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var timeoutSec uint64
			err := parseDegradeTimeoutOption(&timeoutSec, tc.mode, tc.optsMap)
			if tc.errMsg == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.errMsg)
			}
			if tc.wantTimeoutSec > 0 {
				require.Equal(t, tc.wantTimeoutSec, timeoutSec)
			}
		})
	}
}

// TestLogReplicationManagementPlans constructs the restored management plans and
// checks that names, source IDs and activation modes reach their executors intact.
func TestLogReplicationManagementPlans(t *testing.T) {
	b := &PlanBuilder{}
	ctx := context.Background()
	name := model.NewCIStr("dr")
	p, err := b.buildAdminPauseLogReplication(ctx, &ast.PauseLogReplication{Name: name})
	require.NoError(t, err)
	require.Equal(t, name, p.(*PauseLogReplication).Name)
	p, err = b.buildAdminResumeLogReplication(ctx, &ast.ResumeLogReplication{Name: name})
	require.NoError(t, err)
	require.Equal(t, name, p.(*ResumeLogReplication).Name)
	source := uint64(123)
	p, err = b.buildAdminAlterLogReplication(ctx, &ast.AlterLogReplication{Name: name, NewSourceClusterID: &source})
	require.NoError(t, err)
	require.Equal(t, source, p.(*AlterLogReplication).NewSourceClusterID)
	require.Equal(t, ast.ProtectionModeMaximumPerformance, p.(*AlterLogReplication).ProtectionMode)
	for _, mode := range []ast.ActivateStandbyMode{ast.ActivateStandbyModeFlashback, ast.ActivateStandbyModeForceCommit} {
		p, err = b.buildAdminActivateStandby(ctx, &ast.ActivateStandby{Mode: mode})
		require.NoError(t, err)
		require.Equal(t, mode, p.(*ActivateStandby).Mode)
	}
}

// TestLogReplicationChangeSourceRejectsZero parses an invalid source ID and
// checks that it cannot become an ordinary ALTER that weakens protection.
func TestLogReplicationChangeSourceRejectsZero(t *testing.T) {
	stmt, err := parser.New().ParseOneStmt("ADMIN ALTER LOG REPLICATION dr CHANGE SOURCE TO 0", "", "")
	require.NoError(t, err)
	b := &PlanBuilder{}
	plan, err := b.buildAdminAlterLogReplication(context.Background(), stmt.(*ast.AdminStmt).AlterLogReplication)
	require.Nil(t, plan)
	require.EqualError(t, err, "new source cluster ID must be greater than 0")
}

// TestLogReplicationSQLModes parses real CREATE and ALTER SQL, then checks the
// asynchronous default, explicit protection modes, degradation timeout and DETACHED.
func TestLogReplicationSQLModes(t *testing.T) {
	b := &PlanBuilder{}
	cases := []struct {
		name     string
		suffix   string
		mode     ast.ProtectionMode
		timeout  uint64
		detached bool
	}{
		{name: "default async", mode: ast.ProtectionModeMaximumPerformance},
		{name: "detached default async", suffix: " DETACHED", mode: ast.ProtectionModeMaximumPerformance, detached: true},
		{name: "explicit async", suffix: " PROTECTION_MODE=MAXIMUM_PERFORMANCE", mode: ast.ProtectionModeMaximumPerformance},
		{name: "sync", suffix: " PROTECTION_MODE=MAXIMUM_PROTECTION", mode: ast.ProtectionModeMaximumProtection},
		{name: "availability", suffix: " PROTECTION_MODE=MAXIMUM_AVAILABILITY DEGRADE_TIMEOUT='30s'", mode: ast.ProtectionModeMaximumAvailability, timeout: 30},
	}
	for _, tc := range cases {
		// Parse the documented SQL before planning so parser defaults cannot silently
		// change the selected protection mode or discard management options.
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parser.New().ParseOneStmt("ADMIN CREATE LOG REPLICATION dr SOURCE_HOST='127.0.0.1' SOURCE_PORT=4000 SOURCE_USER='root' SOURCE_PASSWORD=''"+tc.suffix, "", "")
			require.NoError(t, err)
			plan, err := b.buildAdminCreateLogReplication(context.Background(), stmt.(*ast.AdminStmt).CreateLogReplication)
			require.NoError(t, err)
			create := plan.(*CreateLogReplication)
			require.Equal(t, tc.mode, create.ProtectionMode)
			require.Equal(t, tc.timeout, create.DegradeTimeoutSec)
			require.Equal(t, tc.detached, create.Detached)
			if tc.detached || tc.suffix == "" {
				return
			}
			stmt, err = parser.New().ParseOneStmt("ADMIN ALTER LOG REPLICATION dr"+tc.suffix, "", "")
			require.NoError(t, err)
			plan, err = b.buildAdminAlterLogReplication(context.Background(), stmt.(*ast.AdminStmt).AlterLogReplication)
			require.NoError(t, err)
			alter := plan.(*AlterLogReplication)
			require.Equal(t, tc.mode, alter.ProtectionMode)
			require.Equal(t, tc.timeout, alter.DegradeTimeoutSec)
		})
	}
}
