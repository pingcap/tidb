package core

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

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
			errMsg: "only MAXIMUM_PROTECTION is supported",
		},
		{
			name: "invalid-protection-mode",
			a: &ast.AlterLogReplication{
				Name: model.NewCIStr("repl"),
				Opts: []*ast.LogReplicationOpt{
					{Tp: ast.LogReplicationOptProtectionMode, UintValue: 3},
				},
			},
			errMsg: "invalid PROTECTION_MODE value: 3, only MAXIMUM_PROTECTION is supported",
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
			errMsg: "only MAXIMUM_PROTECTION is supported",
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
			errMsg: "only MAXIMUM_PROTECTION is supported",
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
	require.ErrorContains(t, err, "invalid PROTECTION_MODE value: 3, only MAXIMUM_PROTECTION is supported")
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

// TestLogReplicationSyncOnlyPlans covers the SQL support boundary before any
// executor or remote PD operation can run. Omitted options select the supported
// mode; workflows that can weaken protection are rejected without a plan.
func TestLogReplicationSyncOnlyPlans(t *testing.T) {
	b := &PlanBuilder{}
	ctx := context.Background()
	p, err := b.buildAdminCreateLogReplication(ctx, &ast.CreateLogReplication{Name: model.NewCIStr("dr")})
	require.NoError(t, err)
	require.Equal(t, ast.ProtectionModeMaximumProtection, p.(*CreateLogReplication).ProtectionMode)
	p, err = b.buildAdminAlterLogReplication(ctx, &ast.AlterLogReplication{Name: model.NewCIStr("dr")})
	require.NoError(t, err)
	require.Equal(t, ast.ProtectionModeMaximumProtection, p.(*AlterLogReplication).ProtectionMode)
	p, err = b.buildAdminPauseLogReplication(ctx, &ast.PauseLogReplication{Name: model.NewCIStr("dr")})
	require.Nil(t, p)
	require.ErrorContains(t, err, "is not supported")
	p, err = b.buildAdminResumeLogReplication(ctx, &ast.ResumeLogReplication{Name: model.NewCIStr("dr")})
	require.Nil(t, p)
	require.ErrorContains(t, err, "is not supported")
	source := uint64(123)
	p, err = b.buildAdminAlterLogReplication(ctx, &ast.AlterLogReplication{Name: model.NewCIStr("dr"), NewSourceClusterID: &source})
	require.Nil(t, p)
	require.ErrorContains(t, err, "CHANGE SOURCE is not supported")
}

// TestLogReplicationSQLDefaults parses real SQL so omitted options cannot
// become implicit unsupported modes between the parser and planner.
func TestLogReplicationSQLDefaults(t *testing.T) {
	b := &PlanBuilder{}
	for _, suffix := range []string{"", " DETACHED", " PROTECTION_MODE=MAXIMUM_PROTECTION"} {
		stmt, err := parser.New().ParseOneStmt("ADMIN CREATE LOG REPLICATION dr SOURCE_HOST='127.0.0.1' SOURCE_PORT=4000 SOURCE_USER='root' SOURCE_PASSWORD=''"+suffix, "", "")
		require.NoError(t, err)
		plan, err := b.buildAdminCreateLogReplication(context.Background(), stmt.(*ast.AdminStmt).CreateLogReplication)
		require.NoError(t, err)
		require.Equal(t, ast.ProtectionModeMaximumProtection, plan.(*CreateLogReplication).ProtectionMode)
	}
	for _, mode := range []string{"MAXIMUM_PERFORMANCE", "MAXIMUM_AVAILABILITY"} {
		stmt, err := parser.New().ParseOneStmt("ADMIN CREATE LOG REPLICATION dr SOURCE_HOST='127.0.0.1' PROTECTION_MODE="+mode, "", "")
		require.NoError(t, err)
		plan, err := b.buildAdminCreateLogReplication(context.Background(), stmt.(*ast.AdminStmt).CreateLogReplication)
		require.Nil(t, plan)
		require.ErrorContains(t, err, "only MAXIMUM_PROTECTION is supported")
	}
}
