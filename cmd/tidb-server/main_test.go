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

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/diagnosticmode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/mppcoordmanager"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcemanager"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testsetup"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	"go.opencensus.io/stats/view"
	"go.uber.org/goleak"
	"go.uber.org/zap"
)

var isCoverageServer string

func TestMain(m *testing.M) {
	testsetup.SetupForCommonTest()
	opts := []goleak.Option{
		goleak.IgnoreTopFunction("github.com/golang/glog.(*fileSink).flushDaemon"),
		goleak.IgnoreTopFunction("github.com/bazelbuild/rules_go/go/tools/bzltestutil.RegisterTimeoutHandler.func1"),
		goleak.IgnoreTopFunction("github.com/lestrrat-go/httprc.runFetchWorker"),
		goleak.IgnoreTopFunction("go.etcd.io/etcd/client/pkg/v3/logutil.(*MergeLogger).outputLoop"),
		goleak.IgnoreTopFunction("go.opencensus.io/stats/view.(*worker).start"),
	}
	goleak.VerifyTestMain(m, opts...)
}

// TestRunMain is a dummy test case, which contains only the main function of tidb-server,
// and it is used to generate coverage_server.
func TestRunMain(t *testing.T) {
	if isCoverageServer == "1" {
		main()
	}
}

func TestExitCodeForSignal(t *testing.T) {
	tests := []struct {
		name string
		sig  os.Signal
		want int
	}{
		{name: "SIGINT", sig: syscall.SIGINT, want: exitCodeInt},
		{name: "SIGTERM", sig: syscall.SIGTERM, want: exitCodeOK},
		{name: "SIGHUP", sig: syscall.SIGHUP, want: exitCodeOK},
		{name: "SIGQUIT", sig: syscall.SIGQUIT, want: exitCodeOK},
		{name: "nil", sig: nil, want: exitCodeOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, exitCodeForSignal(tt.sig))
		})
	}
}

func TestOverrideConfigKeyspaceActivateMode(t *testing.T) {
	originalArgs := os.Args
	originalStarterAdditionalParams := starterAdditionalParams
	os.Args = []string{"tidb-server"}
	t.Cleanup(func() {
		os.Args = originalArgs
		starterAdditionalParams = originalStarterAdditionalParams
	})

	fset := initFlagSet()
	require.NoError(t, fset.Parse([]string{
		"--keyspace-activate=true",
		"--starter-additional-params=pod-name=pod-1,pod-ip=10.0.0.1,pod-namespace=ns-1,enable-rg-fallback=true",
	}))

	cfg := config.NewConfig()
	cfg.DeployMode = deploymode.Starter
	overrideConfig(cfg, fset)
	require.True(t, cfg.KeyspaceActivateMode)
	require.True(t, cfg.StarterParams.EnableRGFallback)
	require.Equal(t, "pod-name=pod-1,pod-ip=10.0.0.1,pod-namespace=ns-1,enable-rg-fallback=true", *starterAdditionalParams)
}

func TestOverrideConfigBootstrapOnlyMode(t *testing.T) {
	originalArgs := os.Args
	os.Args = []string{"tidb-server"}
	t.Cleanup(func() {
		os.Args = originalArgs
	})

	fset := initFlagSet()
	require.NoError(t, fset.Parse([]string{"--enable-only-run-bootstrap=true"}))

	cfg := config.NewConfig()
	cfg.DeployMode = deploymode.Starter
	overrideConfig(cfg, fset)
	require.True(t, cfg.BootstrapOnlyMode)
}

func TestBootstrapOnlyMissingKeyspace(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	if os.Getenv("TIDB_BOOTSTRAP_ONLY_TEST") == "1" {
		config.UpdateGlobal(func(cfg *config.Config) { cfg.DeployMode = deploymode.Starter })
		os.Args = []string{"tidb-server", "--enable-only-run-bootstrap", "--keyspace-name="}
		if os.Getenv("TIDB_BOOTSTRAP_VERSION_TEST") == "1" {
			os.Args = append(os.Args, "-V")
		}
		main()
		return
	}
	for _, versionOnly := range []bool{false, true} {
		t.Run(fmt.Sprint("version=", versionOnly), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBootstrapOnlyMissingKeyspace$")
			cmd.Env = append(os.Environ(), "TIDB_BOOTSTRAP_ONLY_TEST=1", "KEYSPACE_NAME=")
			if versionOnly {
				cmd.Env = append(cmd.Env, "TIDB_BOOTSTRAP_VERSION_TEST=1")
			}
			output, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err(), string(output))
			if versionOnly {
				require.NoError(t, err, string(output))
				require.Contains(t, string(output), "Release Version:")
			} else {
				var exitErr *exec.ExitError
				require.ErrorAs(t, err, &exitErr, string(output))
				require.Equal(t, exitCodeErr, exitErr.ExitCode(), string(output))
				require.Contains(t, string(output), "keyspace name or standby mode is required")
			}
		})
	}
}

type bootstrapCleanupManager struct {
	extworkload.Manager
	closed bool
}

func (m *bootstrapCleanupManager) Close() error {
	m.closed = true
	return nil
}

func TestCleanupAfterBootstrap(t *testing.T) {
	// Cleanup stops process-wide services, so keep it isolated from other tests.
	if os.Getenv("TIDB_BOOTSTRAP_CLEANUP_TEST") != "1" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCleanupAfterBootstrap$")
		cmd.Env = append(os.Environ(), "TIDB_BOOTSTRAP_CLEANUP_TEST=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, ctx.Err(), string(output))
		require.NoError(t, err, string(output))
		return
	}

	restoreLogger := log.ReplaceGlobals(zap.NewNop(), &log.ZapProperties{Level: zap.NewAtomicLevel()})
	defer restoreLogger()
	store, dom := session.CreateStoreAndBootstrap(t)
	domainClosed := false
	defer func() {
		if !domainClosed {
			dom.Close()
			store.Close()
		}
	}()
	se, err := session.CreateSession(store)
	require.NoError(t, err)
	defer se.Close()
	tracker := dom.SysProcTracker()
	require.NoError(t, tracker.Track(42, se))
	defer tracker.UnTrack(42)
	se.SetProcessInfo("analyze table test.t", time.Now(), mysql.ComQuery, 0)
	require.Contains(t, tracker.GetSysProcessList(), uint64(42))

	mgr := &bootstrapCleanupManager{}
	extworkload.SetManagerForStore(store, mgr)
	dom.SetOnClose(func() {
		assert.True(t, dom.AutoAnalyzeStopped())
		assert.Error(t, se.GetSessionVars().SQLKiller.HandleSignal())
		assert.False(t, mgr.closed, "DDL consumers must stop before the workload manager closes")
		domainClosed = true
		session.ResetStoreForWithTiKVTest(store)
	})
	executor.Start()
	resourcemanager.InstanceResourceManager.Start()
	copr.GlobalMPPFailedStoreProber.Run()
	mppcoordmanager.InstanceMPPCoordinatorManager.Run()
	require.Equal(t, exitCodeOK, cleanupAfterBootstrap(store, dom, mgr))
	require.True(t, domainClosed)
	require.True(t, mgr.closed)
	require.Nil(t, extworkload.GetManagerFromStore(store))
}

func TestDiagnosticModeFlag(t *testing.T) {
	originalArgs := os.Args
	originalDiagnosticMode := diagnosticMode
	os.Args = []string{"tidb-server"}
	t.Cleanup(func() {
		os.Args = originalArgs
		diagnosticMode = originalDiagnosticMode
	})

	for _, testCase := range []struct {
		name     string
		argument string
		expected bool
	}{
		{name: "enable", argument: "--diagnostic-mode", expected: true},
		{name: "disable", argument: "--diagnostic-mode=false", expected: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			fset := initFlagSet()
			require.NoError(t, fset.Parse([]string{testCase.argument}))
			require.Equal(t, testCase.expected, *diagnosticMode)
		})
	}
}

func TestSetGlobalVars(t *testing.T) {
	defer view.Stop()
	require.Equal(t, "tikv,tiflash,tidb", variable.GetSysVar(vardef.TiDBIsolationReadEngines).Value)
	require.Equal(t, "1073741824", variable.GetSysVar(vardef.TiDBMemQuotaQuery).Value)
	require.NotEqual(t, "test", variable.GetSysVar(vardef.Version).Value)

	// test setInstanceVar
	require.False(t, variable.GetSysVar(vardef.TiDBInstancePlanCacheMaxMemSize).HasInstanceScope())
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.InstancePlanCacheMaxMemSize = "444"
	})
	setGlobalVars()
	require.Equal(t, variable.GetSysVar(vardef.TiDBInstancePlanCacheMaxMemSize).Value, "444")
	require.True(t, variable.GetSysVar(vardef.TiDBInstancePlanCacheMaxMemSize).HasInstanceScope())

	config.UpdateGlobal(func(conf *config.Config) {
		conf.IsolationRead.Engines = []string{"tikv", "tidb"}
		conf.ServerVersion = "test"
	})
	setGlobalVars()

	require.Equal(t, "tikv,tidb", variable.GetSysVar(vardef.TiDBIsolationReadEngines).Value)
	require.Equal(t, "test", variable.GetSysVar(vardef.Version).Value)
	require.Equal(t, variable.GetSysVar(vardef.Version).Value, mysql.ServerVersion)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.ServerVersion = ""
	})
	setGlobalVars()

	// variable.Version won't change when len(conf.ServerVersion) == 0
	require.Equal(t, "test", variable.GetSysVar(vardef.Version).Value)
	require.Equal(t, variable.GetSysVar(vardef.Version).Value, mysql.ServerVersion)

	cfg := config.GetGlobalConfig()
	require.Equal(t, cfg.Socket, variable.GetSysVar(vardef.Socket).Value)

	if hostname, err := os.Hostname(); err == nil {
		require.Equal(t, variable.GetSysVar(vardef.Hostname).Value, hostname)
	}
}

func TestInitDeployMode(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	original := deploymode.Get()
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(original))
	})

	cfg := config.NewConfig()
	cfg.DeployMode = deploymode.PremiumReserved
	require.NoError(t, initDeployMode(cfg))
	require.Equal(t, deploymode.PremiumReserved, deploymode.Get())

	cfg.DeployMode = deploymode.Mode(100)
	require.ErrorContains(t, initDeployMode(cfg), "invalid deploy mode")

	t.Run("starter TLS flags can override cert and key only", func(t *testing.T) {
		fset := initFlagSet()
		require.NoError(t, fset.Parse([]string{
			"--cluster-cert=/tmp/flag-cluster-cert.pem",
			"--cluster-key=/tmp/flag-cluster-key.pem",
			"--sql-cert=/tmp/flag-sql-cert.pem",
			"--sql-key=/tmp/flag-sql-key.pem",
		}))

		cfg := config.NewConfig()
		cfg.DeployMode = deploymode.Starter
		cfg.Security.ClusterSSLCA = "/tmp/config-cluster-ca.pem"
		cfg.Security.ClusterSSLCert = "/tmp/config-cluster-cert.pem"
		cfg.Security.ClusterSSLKey = "/tmp/config-cluster-key.pem"
		cfg.Security.SSLCA = "/tmp/config-sql-ca.pem"
		cfg.Security.SSLCert = "/tmp/config-sql-cert.pem"
		cfg.Security.SSLKey = "/tmp/config-sql-key.pem"

		overrideConfig(cfg, fset)
		require.Equal(t, "/tmp/config-cluster-ca.pem", cfg.Security.ClusterSSLCA)
		require.Equal(t, "/tmp/flag-cluster-cert.pem", cfg.Security.ClusterSSLCert)
		require.Equal(t, "/tmp/flag-cluster-key.pem", cfg.Security.ClusterSSLKey)
		require.Equal(t, "/tmp/config-sql-ca.pem", cfg.Security.SSLCA)
		require.Equal(t, "/tmp/flag-sql-cert.pem", cfg.Security.SSLCert)
		require.Equal(t, "/tmp/flag-sql-key.pem", cfg.Security.SSLKey)
	})
}

type gcv2InitManager struct {
	extworkload.Manager
	gcLifeTime time.Duration
	initCnt    int
}

func (m *gcv2InitManager) Role() config.ExternalWorkloadRole {
	return config.RoleMaster
}

func (*gcv2InitManager) Meta() *keyspacepb.KeyspaceMeta {
	return &keyspacepb.KeyspaceMeta{
		Config: map[string]string{
			pd.KeyspaceConfigGCManagementType: pd.KeyspaceConfigGCManagementTypeKeyspaceLevel,
		},
	}
}

func (m *gcv2InitManager) InitializeGCV2(_ context.Context, gcLifeTime time.Duration) error {
	m.initCnt++
	m.gcLifeTime = gcLifeTime
	return nil
}

func TestInitializeExternalWorkloadGCV2UsesEffectiveGCLifeTime(t *testing.T) {
	t.Cleanup(diagnosticmode.SetForTest(false))
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set global tidb_gc_life_time = '24h'")

	mgr := &gcv2InitManager{}
	initializeExternalWorkloadGCV2(context.Background(), store, mgr)

	require.Equal(t, 1, mgr.initCnt)
	require.Equal(t, 24*time.Hour, mgr.gcLifeTime)

	t.Run("diagnostic mode", func(t *testing.T) {
		t.Cleanup(diagnosticmode.SetForTest(true))
		diagnosticMgr := &gcv2InitManager{}
		initializeExternalWorkloadGCV2(context.Background(), store, diagnosticMgr)
		require.Zero(t, diagnosticMgr.initCnt)
	})
}

func TestCreateMgrClientRequiresPodIdentityInStarter(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	restoreConfig := config.RestoreFunc()
	t.Cleanup(restoreConfig)
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))
	config.UpdateGlobal(func(conf *config.Config) {
		conf.StarterParams.EnableManagerNotifier = true
		conf.StarterParams.ManagerAddr = "manager.example.com:8000"
	})

	originalStarterAdditionalParams := starterAdditionalParams
	t.Cleanup(func() {
		starterAdditionalParams = originalStarterAdditionalParams
	})

	_, err := createMgrClientForStarter()
	require.ErrorContains(t, err, "manager notifier requires --starter-additional-params")

	duplicatedParam := "pod-name=pod-1,pod-name=pod-2,pod-ip=10.0.0.1,pod-namespace=ns-1"
	starterAdditionalParams = &duplicatedParam
	_, err = createMgrClientForStarter()
	require.ErrorContains(t, err, `starter additional param "pod-name" is duplicated`)

	unknownParam := "pod-name=pod-1,pod-ip=10.0.0.1,pod-namespace=ns-1,unknown=value"
	starterAdditionalParams = &unknownParam
	_, err = createMgrClientForStarter()
	require.ErrorContains(t, err, `unknown starter additional param "unknown"`)

	invalidBoolParam := "enable-rg-fallback=definitely"
	starterAdditionalParams = &invalidBoolParam
	_, err = createMgrClientForStarter()
	require.ErrorContains(t, err, `starter additional param "enable-rg-fallback" must be a bool`)

	config.UpdateGlobal(func(conf *config.Config) {
		conf.StarterParams.ManagerAddr = ""
	})
	missingManagerNamespace := "pod-name=pod-1,pod-ip=10.0.0.1,pod-namespace=ns-1"
	starterAdditionalParams = &missingManagerNamespace
	_, err = createMgrClientForStarter()
	require.ErrorContains(t, err, "manager notifier requires manager-addr config or manager-namespace in --starter-additional-params")

	validParams := "manager-namespace=manager-ns,pod-name=pod-1,pod-ip=10.0.0.1,pod-namespace=ns-1"
	starterAdditionalParams = &validParams
	cli, err := createMgrClientForStarter()
	require.NoError(t, err)
	require.NotNil(t, cli)
}

func TestSetVersionByConfigInNextGen(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	cfg := config.GetGlobalConfig()
	originCfgEdition := cfg.TiDBEdition
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.TiDBEdition = originCfgEdition
		})
	})

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiDBEdition = "Starter"
	})
	require.ErrorContains(t, initVersions(config.GetGlobalConfig()), "are not allowed to set in nextgen kernel")
}

func TestSetVersionByConfigInvalidNextGenReleaseVersion(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	originReleaseVersion := mysql.TiDBReleaseVersion
	t.Cleanup(func() {
		mysql.TiDBReleaseVersion = originReleaseVersion
	})

	mysql.TiDBReleaseVersion = "v26.13.1"
	err := initVersions(config.GetGlobalConfig())
	require.ErrorContains(t, err, "invalid tidb release version for nextgen kernel")
}

func TestSetVersionByConfigNormalizeLegacyPlaceholderForNextGen(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}

	require.NoError(t, initVersions(config.GetGlobalConfig()))
	require.Equal(t, "v26.3.0", mysql.TiDBReleaseVersion)
	require.Equal(t, "8.0.11-TiDB-CLOUD.202603.0", mysql.ServerVersion)
}

func TestSetupKeyspaceObservabilityForStarter(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	restore := config.RestoreFunc()
	defer restore()

	originalMode := deploymode.Get()
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Store = config.StoreTypeTiKV
		conf.KeyspaceName = "ks"
	})
	err := prepareKeyspaceObservabilityForStarter(nil)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"keyspace_name": "ks"}, config.GetGlobalConfig().GetKeyspaceObservabilityMetricLabels())

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceObservability = config.KeyspaceObservability{
			Fields: []config.KeyspaceObservabilityField{{
				Source:       "meta_a",
				MetricLabel:  "keyspace_meta_label_a",
				SlowLogField: "Keyspace_meta_slow_a",
				StmtLogField: "stmt_meta_a",
				Required:     true,
			}},
		}
	})

	err = prepareKeyspaceObservabilityForStarter(map[string]string{
		"meta_a": "value_a",
	})
	require.NoError(t, err)

	cfg := config.GetGlobalConfig()
	require.Equal(t, map[string]string{"keyspace_name": "ks", "keyspace_meta_label_a": "value_a"}, cfg.GetKeyspaceObservabilityMetricLabels())
	require.Equal(t, []config.KeyspaceObservabilityLogField{
		{Name: "Keyspace_meta_slow_a", Value: "value_a"},
	}, cfg.GetKeyspaceObservabilitySlowLogFields())
	require.Equal(t, map[string]string{"stmt_meta_a": "value_a"}, cfg.GetKeyspaceObservabilityStmtLogFields())
}

func TestSetupKeyspaceObservabilityForStarterSkipsNonTiKV(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only for nextgen kernel")
	}
	restore := config.RestoreFunc()
	defer restore()
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Store = config.StoreTypeUniStore
		conf.Path = "invalid-pd-path"
		conf.KeyspaceName = "test_keyspace"
	})

	require.NoError(t, prepareKeyspaceObservabilityForStarter(nil))
	require.Empty(t, config.GetGlobalConfig().GetKeyspaceObservabilityMetricLabels())
}
