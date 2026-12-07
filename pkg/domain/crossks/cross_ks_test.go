// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package crossks_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	_ "github.com/pingcap/tidb/pkg/autoid_service" // Initialize the source mockstore's auto-ID service.
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/importinto"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	plannerstats "github.com/pingcap/tidb/pkg/planner/core/stats"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	kvstore "github.com/pingcap/tidb/pkg/store"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/etcd"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/util"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
)

var registerUnistoreOnce sync.Once

type failAfterServerInfoPutKV struct {
	clientv3.KV
	serverInfoKey   string
	serverInfoLease clientv3.LeaseID
	failNextTxn     bool
}

func (kv *failAfterServerInfoPutKV) Put(
	ctx context.Context,
	key, value string,
	opts ...clientv3.OpOption,
) (*clientv3.PutResponse, error) {
	resp, err := kv.KV.Put(ctx, key, value, opts...)
	if err != nil {
		return nil, err
	}
	const serverInfoPrefix = "/tidb/server/info/"
	if len(key) >= len(serverInfoPrefix) && key[:len(serverInfoPrefix)] == serverInfoPrefix {
		getResp, getErr := kv.KV.Get(ctx, key)
		if getErr != nil {
			return nil, getErr
		}
		if len(getResp.Kvs) == 1 {
			kv.serverInfoKey = key
			kv.serverInfoLease = clientv3.LeaseID(getResp.Kvs[0].Lease)
			kv.failNextTxn = true
		}
	}
	return resp, nil
}

func (kv *failAfterServerInfoPutKV) Txn(ctx context.Context) clientv3.Txn {
	if kv.failNextTxn {
		kv.failNextTxn = false
		return &failedTxn{err: errors.New("injected schema syncer init failure")}
	}
	return kv.KV.Txn(ctx)
}

type failedTxn struct {
	err error
}

func (txn *failedTxn) If(...clientv3.Cmp) clientv3.Txn {
	return txn
}

func (txn *failedTxn) Then(...clientv3.Op) clientv3.Txn {
	return txn
}

func (txn *failedTxn) Else(...clientv3.Op) clientv3.Txn {
	return txn
}

func (txn *failedTxn) Commit() (*clientv3.TxnResponse, error) {
	return nil, txn.err
}

func requireLeaseRevoked(t *testing.T, cli *clientv3.Client, leaseID clientv3.LeaseID) {
	resp, err := cli.TimeToLive(context.Background(), leaseID)
	require.NoError(t, err)
	require.Equal(t, int64(-1), resp.TTL)
}

func registerUnistore(t *testing.T) {
	var err error
	registerUnistoreOnce.Do(func() {
		err = kvstore.Register(config.StoreTypeUniStore, mockstore.EmbedUnistoreDriver{})
	})
	require.NoError(t, err)
}

func TestManagerInClassical(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("only test in classic kernel")
	}

	_, dom := testkit.CreateMockStoreAndDomain(t)
	_, err := dom.GetKSStore("aaa")
	require.ErrorContains(t, err, "cross keyspace is not available in classic kernel or current keyspace")
}

func TestManager(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("cross keyspace is not supported in classic kernel")
	}
	integration.BeforeTestExternal(t)
	clientCount := 20
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: clientCount})
	defer cluster.Terminate(t)
	keyspaceIDs := map[string]uint32{
		keyspace.System: 1,
		"ks1":           2,
		"ks2":           3,
		"ks3":           4,
		"ksmdl":         5,
		"ks-bootstrap":  6,
	}
	getETCDCli := func(ks string, ksID uint32) *clientv3.Client {
		for i := range clientCount {
			cli := cluster.Client(i)
			if cli == nil {
				continue
			}
			// we will close the client.
			cluster.TakeClient(i)
			codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksID}, Name: ks})
			require.NoError(t, err)
			etcd.SetEtcdCliByNamespace(cli, keyspace.MakeKeyspaceEtcdNamespace(codec))
			return cli
		}
		require.Fail(t, "cannot find etcd client for keyspace %s", ks)
		return nil
	}
	serverInfoObserver := getETCDCli(keyspace.System, keyspaceIDs[keyspace.System])
	defer func() {
		require.NoError(t, serverInfoObserver.Close())
	}()
	var failSchemaInitForKS string
	var faultKV *failAfterServerInfoPutKV
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/injectETCDCli",
		func(cliP **clientv3.Client, ks string) {
			id, ok := keyspaceIDs[ks]
			require.True(t, ok)
			cli := getETCDCli(ks, id)
			if ks == failSchemaInitForKS {
				faultKV = &failAfterServerInfoPutKV{KV: cli.KV}
				cli.KV = faultKV
			}
			*cliP = cli
		},
	)

	registerUnistore(t)
	sysKSStore, sysKSDom := testkit.CreateMockStoreAndDomainForKS(t, keyspace.System)
	sysKSTK := testkit.NewTestKit(t, sysKSStore)
	sysKSTK.MustExec("use test")
	sysKSTK.MustExec("create table t(id int)")

	t.Run("same keyspace access", func(t *testing.T) {
		_, err := sysKSDom.GetKSSessPool(keyspace.System)
		require.ErrorContains(t, err, "cross keyspace is not available in classic kernel or current keyspace")
	})

	t.Run("close removes virtual server info", func(t *testing.T) {
		const userKS = "ks-server-info"
		_, userKSDom := testkit.CreateMockStoreAndDomainForKS(t, userKS)
		sessMgr, ok := userKSDom.GetCrossKSMgr().Get(keyspace.System)
		require.True(t, ok)

		serverInfoKey := "/tidb/server/info/" + sessMgr.ServerInfoID()
		resp, err := serverInfoObserver.Get(context.Background(), serverInfoKey)
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Contains(t, string(resp.Kvs[0].Value), `"assumed_keyspace":"SYSTEM"`)
		serverInfoLease := clientv3.LeaseID(resp.Kvs[0].Lease)

		userKSDom.GetCrossKSMgr().CloseKS(keyspace.System)
		resp, err = serverInfoObserver.Get(context.Background(), serverInfoKey)
		require.NoError(t, err)
		require.Empty(t, resp.Kvs, "virtual server info should be removed when the runtime closes")
		requireLeaseRevoked(t, serverInfoObserver, serverInfoLease)
	})

	t.Run("bootstrap failure removes virtual server info", func(t *testing.T) {
		const targetKS = "ks-bootstrap"
		targetStore, err := mockstore.NewMockStore(mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceIDs[targetKS]},
			Name:     targetKS,
		}))
		require.NoError(t, err)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
			func(fnP *func(string) (store kv.Storage, err error)) {
				*fnP = func(ks string) (kv.Storage, error) {
					require.Equal(t, targetKS, ks)
					return targetStore, nil
				}
			},
		)
		observer := getETCDCli(targetKS, keyspaceIDs[targetKS])
		defer func() {
			require.NoError(t, observer.Close())
		}()

		failSchemaInitForKS = targetKS
		defer func() {
			failSchemaInitForKS = ""
		}()
		_, err = sysKSDom.GetKSSessPool(targetKS)
		require.ErrorContains(t, err, "injected schema syncer init failure")
		require.NotNil(t, faultKV)
		require.NotEmpty(t, faultKV.serverInfoKey)
		require.NotZero(t, faultKV.serverInfoLease)

		resp, err := observer.Get(context.Background(), faultKV.serverInfoKey)
		require.NoError(t, err)
		require.Empty(t, resp.Kvs, "failed bootstrap should remove its virtual server info")
		requireLeaseRevoked(t, observer, faultKV.serverInfoLease)
	})

	t.Run("failed to get store in cross keyspace manager", func(t *testing.T) {
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
			func(fnP *func(string) (store kv.Storage, err error)) {
				*fnP = func(string) (store kv.Storage, err error) {
					return nil, errors.New("failed to get store")
				}
			},
		)
		_, err := sysKSDom.GetKSSessPool("ks1")
		require.ErrorContains(t, err, "failed to get store")
	})

	t.Run("cross keyspace session works, and only allowed to read/write system tables", func(t *testing.T) {
		// in uni-store, Store instances are completely isolated, even they have the
		// same keyspace name, so we store them here and mock the GetStore
		// TODO use a shared storage for all Store instances.
		storeMap := make(map[string]kv.Storage, 4)
		storeMap[keyspace.System] = sysKSStore
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
			func(fnP *func(string) (store kv.Storage, err error)) {
				*fnP = func(ks string) (store kv.Storage, err error) {
					return storeMap[ks], nil
				}
			},
		)
		// testkit.CreateMockStoreAndDomainForKS will close the store, we need to
		// avoid close twice.
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/skipCloseStore",
			func(shouldCloseStore *bool) {
				*shouldCloseStore = false
			},
		)

		for _, ks := range []string{"ks1", "ks2", "ks3"} {
			userKSStore, _ := testkit.CreateMockStoreAndDomainForKS(t, ks)
			storeMap[ks] = userKSStore

			userTK := testkit.NewTestKit(t, userKSStore)
			userTK.MustExec("use test")
			userTK.MustExec("create table t(id int)")

			// must switch back to SYSTEM keyspace before creating a cross keyspace session
			config.UpdateGlobal(func(conf *config.Config) {
				conf.KeyspaceName = keyspace.System
			})
			// insert through a user keyspace session came from SYSTEM keyspace
			pool, err := sysKSDom.GetKSSessPool(ks)
			require.NoError(t, err)
			t.Cleanup(func() {
				// we have to close the cross keyspace session manager, as the
				// store will be closed by testkit.CreateMockStoreAndDomainForKS
				ksMgr := sysKSDom.GetCrossKSMgr()
				ksMgr.CloseKS(ks)
			})
			mgr := storage.NewTaskManager(pool)
			ctx := util.WithInternalSourceType(context.Background(), kv.InternalDistTask)
			require.NoError(t, mgr.WithNewSession(func(se sessionctx.Context) error {
				_, err := importer.CreateJob(ctx, se.GetSQLExecutor(), "db", "tbl", 1, "", "", &importer.ImportParameters{}, 1)
				return err
			}))
			// verify through the user keyspace session from user keyspace
			userTK.MustQuery("select count(1) from mysql.tidb_import_jobs").Check(testkit.Rows("1"))

			// we cannot access user tables in cross keyspace session
			require.ErrorIs(t, mgr.WithNewSession(func(se sessionctx.Context) error {
				_, err2 := se.GetSQLExecutor().ExecuteInternal(ctx, "select * from test.t")
				return err2
			}), infoschema.ErrTableNotExists)

			// we cannot execute DDL in cross keyspace session
			require.ErrorContains(t, mgr.WithNewSession(func(se sessionctx.Context) error {
				_, err2 := se.GetSQLExecutor().ExecuteInternal(ctx, "create table test.t2(id int)")
				return err2
			}), "DDL is not supported in cross keyspace session")
		}
		// SYSTEM keyspace should not have any import jobs
		sysTK := testkit.NewTestKit(t, sysKSStore)
		sysTK.MustQuery("select count(1) from mysql.tidb_import_jobs").Check(testkit.Rows("0"))
	})

	t.Run("check cross keyspace session are recorded in coordinator and take mdl for non-ddl system tables", func(t *testing.T) {
		storeMap := make(map[string]kv.Storage, 2)
		storeMap[keyspace.System] = sysKSStore
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
			func(fnP *func(string) (store kv.Storage, err error)) {
				*fnP = func(ks string) (store kv.Storage, err error) {
					return storeMap[ks], nil
				}
			},
		)
		// testkit.CreateMockStoreAndDomainForKS will close the store, we need to
		// avoid close twice.
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/skipCloseStore",
			func(shouldCloseStore *bool) {
				*shouldCloseStore = false
			},
		)
		// Disable the refresher so its session does not race with the initial session count assertion.
		skipMinJobIDRefresherCalled := false
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/skipMinJobIDRefresher",
			func(shouldRun *bool) {
				skipMinJobIDRefresherCalled = true
				*shouldRun = false
			},
		)
		userKS := "ksmdl"
		userKSStore, _ := testkit.CreateMockStoreAndDomainForKS(t, userKS)
		storeMap[userKS] = userKSStore

		// must switch back to SYSTEM keyspace before creating a cross keyspace session
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = keyspace.System
		})

		pool, err := sysKSDom.GetKSSessPool(userKS)
		require.NoError(t, err)
		require.True(t, skipMinJobIDRefresherCalled)
		t.Cleanup(func() {
			// we have to close the cross keyspace session manager, as the
			// store will be closed by testkit.CreateMockStoreAndDomainForKS
			ksMgr := sysKSDom.GetCrossKSMgr()
			ksMgr.CloseKS(userKS)
		})

		crossKSMgr := sysKSDom.GetCrossKSMgr()
		sessMgr, ok := crossKSMgr.Get(userKS)
		require.True(t, ok)
		coordinator := sessMgr.Coordinator()
		require.Zero(t, coordinator.InternalSessionCount())

		mgr := storage.NewTaskManager(pool)
		ctx := util.WithInternalSourceType(context.Background(), kv.InternalDistTask)
		require.NoError(t, mgr.WithNewTxn(ctx, func(se sessionctx.Context) error {
			exec := se.GetSQLExecutor()
			_, err2 := sqlexec.ExecSQL(ctx, exec, "select count(1) from mysql.tidb_import_jobs")
			require.NoError(t, err2)
			// Non-pessimistic read-only statements in internal explicit transactions skip MDL.
			_, ok := se.GetSessionVars().GetRelatedTableForMDL().Load(metadef.TiDBImportJobsTableID)
			require.False(t, ok)

			// Non-readonly accesses to non-DDL system tables take MDL so SYSTEM-keyspace DDL
			// coordinates with cross-keyspace transactions, whereas DDL framework tables skip MDL.
			_, err2 = sqlexec.ExecSQL(ctx, exec, "delete from mysql.tidb_import_jobs where id = -1")
			require.NoError(t, err2)
			_, ok = se.GetSessionVars().GetRelatedTableForMDL().Load(metadef.TiDBImportJobsTableID)
			require.True(t, ok)

			_, err2 = sqlexec.ExecSQL(ctx, exec, "delete from mysql.tidb_ddl_job where job_id = -1")
			require.NoError(t, err2)
			_, ok = se.GetSessionVars().GetRelatedTableForMDL().Load(metadef.TiDBDDLJobTableID)
			require.False(t, ok)

			require.True(t, coordinator.ContainsInternalSession(se))
			// Other background tasks might also use a session, so >= 1.
			require.GreaterOrEqual(t, coordinator.InternalSessionCount(), 1)
			return nil
		}))
		require.Eventually(t, func() bool {
			return coordinator.InternalSessionCount() == 0
		}, 10*time.Second, 20*time.Millisecond)
	})
}

func TestDomainAcquireKSRuntimeHandle(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("cross keyspace runtime acquire is supported only in nextgen kernel")
	}
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 2})
	t.Cleanup(func() { cluster.Terminate(t) })
	keyspaceIDs := map[string]uint32{
		keyspace.System:     1,
		"ks-runtime-domain": 2,
	}
	getETCDCli := func(ks string, ksID uint32) *clientv3.Client {
		for i := range 2 {
			cli := cluster.Client(i)
			if cli == nil {
				continue
			}
			cluster.TakeClient(i)
			codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksID}, Name: ks})
			require.NoError(t, err)
			etcd.SetEtcdCliByNamespace(cli, keyspace.MakeKeyspaceEtcdNamespace(codec))
			return cli
		}
		require.Fail(t, "cannot find etcd client for keyspace %s", ks)
		return nil
	}
	etcdClis := make(map[string]*clientv3.Client, len(keyspaceIDs))
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/injectETCDCli",
		func(cliP **clientv3.Client, ks string) {
			id, ok := keyspaceIDs[ks]
			require.True(t, ok)
			*cliP = getETCDCli(ks, id)
			etcdClis[ks] = *cliP
		},
	)

	registerUnistore(t)
	sysKSStore, sysKSDom := testkit.CreateMockStoreAndDomainForKS(t, keyspace.System)
	storeMap := make(map[string]kv.Storage, 2)
	storeMap[keyspace.System] = sysKSStore
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
		func(fnP *func(string) (store kv.Storage, err error)) {
			*fnP = func(ks string) (store kv.Storage, err error) {
				return storeMap[ks], nil
			}
		},
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/skipCloseStore",
		func(shouldCloseStore *bool) {
			*shouldCloseStore = false
		},
	)

	targetKS := "ks-runtime-domain"
	targetStore, _ := testkit.CreateMockStoreAndDomainForKS(t, targetKS)
	storeMap[targetKS] = targetStore
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = keyspace.System
	})

	handle, err := sysKSDom.AcquireKSRuntime(targetKS, "test/domain-runtime-handle")
	require.NoError(t, err)
	t.Cleanup(func() {
		handle.Release(false)
		ksMgr := sysKSDom.GetCrossKSMgr()
		ksMgr.CloseKS(targetKS)
	})
	require.Same(t, targetStore, handle.Store())
	t.Run("info schema has an auto-ID client", func(t *testing.T) {
		mgr := storage.NewTaskManager(handle.SysSessionPool())
		require.NoError(t, mgr.WithNewSession(func(se sessionctx.Context) error {
			require.True(t, se.IsCrossKS())
			require.NotNil(t, se.GetInfoSchema().(infoschema.InfoSchema).GetAutoIDRequirement().AutoIDClient())
			return nil
		}))
	})

	crossKSMgr := sysKSDom.GetCrossKSMgr()
	sessMgr, ok := crossKSMgr.Get(targetKS)
	require.True(t, ok)
	require.Same(t, sessMgr.Store(), handle.Store())
	require.Same(t, sessMgr.SysSessionPool(), handle.SysSessionPool())
	t.Run("read global variables of target keyspace", func(t *testing.T) {
		// A runtime that has not read a global variable does not refresh them.
		require.False(t, sessMgr.GlobalVarRefreshStarted())
		tk := testkit.NewTestKit(t, targetStore)
		pool := handle.SysSessionPool()
		resource, err := pool.Get()
		require.NoError(t, err)
		defer pool.Put(resource)
		vars := resource.(sessionctx.Context).GetSessionVars()
		requireGlobalVar := func(name, expected string) {
			var (
				value string
				err   error
			)
			require.Eventually(t, func() bool {
				value, err = vars.GlobalVarsAccessor.GetGlobalSysVar(name)
				return err == nil && value == expected
			}, 10*time.Second, 50*time.Millisecond, "last value %q, error %v", value, err)
		}
		notify := func() {
			_, err := etcdClis[targetKS].Put(context.Background(), ddlutil.SysVarCacheKey, "")
			require.NoError(t, err)
		}
		tk.MustExec("set global cte_max_recursion_depth = 7")
		defer tk.MustExec("set global cte_max_recursion_depth = default")
		notify()
		requireGlobalVar(vardef.CTEMaxRecursionDepth, "7")
		require.True(t, sessMgr.GlobalVarRefreshStarted())
		// A value that does not fit the variable takes the default.
		tk.MustExec("update mysql.global_variables set variable_value = 'abc' where variable_name = 'cte_max_recursion_depth'")
		notify()
		requireGlobalVar(vardef.CTEMaxRecursionDepth, "1000")

		value, err := vars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBGCLifetime)
		require.NoError(t, err)
		require.Equal(t, "10m0s", value)
		require.ErrorContains(t, vars.GlobalVarsAccessor.SetGlobalSysVar(context.Background(), vardef.CTEMaxRecursionDepth, "8"), "cannot set")

		// A variable with a GetGlobal hook reads the value of this instance.
		tk.MustExec("set global tidb_enable_check_constraint = on")
		defer tk.MustExec("set global tidb_enable_check_constraint = default")
		vardef.EnableCheckConstraint.Store(false)
		defer vardef.EnableCheckConstraint.Store(vardef.DefTiDBEnableCheckConstraint)
		notify()
		requireGlobalVar(vardef.TiDBEnableCheckConstraint, vardef.On)
		value, err = vars.GetGlobalSystemVar(context.Background(), vardef.TiDBEnableCheckConstraint)
		require.NoError(t, err)
		require.Equal(t, vardef.Off, value)
	})
	t.Run("execute query in target keyspace", func(t *testing.T) {
		tk := testkit.NewTestKit(t, targetStore)
		tk.MustExec("use test")
		tk.MustExec("create table query_source(id bigint auto_increment primary key, g bigint not null, v bigint not null, key idx_g(g)) auto_id_cache=1")
		tk.MustExec("create table unused_target(g bigint, c bigint)")
		tk.MustExec("insert into query_source(g,v) values (1,10),(1,20),(2,30)")
		tk.MustExec("set tidb_isolation_read_engines='tikv'")
		ctx := util.WithInternalSourceType(context.Background(), kv.InternalDistTask)
		sql := "import into unused_target from select /*+ STREAM_AGG() SET_VAR(tidb_mem_quota_query=1073741824) */ g,count(*) from query_source use index(idx_g) where v >= 10 group by g"
		require.NoError(t, tk.Session().PrepareTxnCtx(ctx, nil))
		require.NoError(t, executor.PlanImportQueryForTest(tk.Session(), sql))
		captured, err := importer.CaptureQuerySource(tk.Session(), sql)
		require.NoError(t, err)

		mgr := storage.NewTaskManager(handle.SysSessionPool())
		require.NoError(t, mgr.WithNewSession(func(se sessionctx.Context) error {
			require.True(t, se.IsCrossKS())
			_, err := se.GetSQLExecutor().ExecuteInternal(ctx, "select * from test.query_source")
			require.ErrorIs(t, err, infoschema.ErrTableNotExists)
			return nil
		}))
		pool := handle.SysSessionPool()
		resource, err := pool.Get()
		require.NoError(t, err)
		defer pool.Destroy(resource)
		output := make(chan importer.QueryChunk, 4)
		err = executor.RunImportQuery(ctx, resource.(sessionctx.Context), captured, sql, 2, 1<<20, output)
		require.NoError(t, err)
		close(output)
		result := make(map[int64]int64)
		for batch := range output {
			chk := batch.Chk
			for i := range chk.NumRows() {
				row := chk.GetRow(i)
				_, exists := result[row.GetInt64(0)]
				require.False(t, exists)
				result[row.GetInt64(0)] = row.GetInt64(1)
			}
		}
		require.Equal(t, map[int64]int64{1: 2, 2: 1}, result)

		// Verify cross-keyspace dynamic partition pruning with
		// tidb_skip_missing_partition_stats = off: without a StatsProvider it falls
		// back to static mode, while the DXF ImportStepQuery path wires
		// OnDemandStatsProvider automatically and keeps dynamic pruning enabled.
		tk.MustExec(`create table query_part(id bigint, v bigint, key idx_v(v))
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (20)
			)`)
		tk.MustExec("insert into query_part values (1, 10), (2, 20), (11, 30), (12, 40)")
		tk.MustExec("set tidb_partition_prune_mode = 'dynamic'")
		tk.MustExec("set tidb_skip_missing_partition_stats = off")
		tk.MustExec("analyze table query_part")

		partSQL := "import into unused_target from select id, v from query_part where id < 10"
		require.NoError(t, tk.Session().PrepareTxnCtx(ctx, nil))
		require.NoError(t, executor.PlanImportQueryForTest(tk.Session(), partSQL))
		partCaptured, err := importer.CaptureQuerySource(tk.Session(), partSQL)
		require.NoError(t, err)

		partTbl, err := tk.Session().GetLatestInfoSchema().(infoschema.InfoSchema).TableByName(
			ctx, ast.NewCIStr("test"), ast.NewCIStr("query_part"))
		require.NoError(t, err)

		var observedDynamic bool
		var observedRowCount int64
		var observedPseudo bool
		var observedVersion uint64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/afterImportQueryOptimize", func(p base.PhysicalPlan) {
			observedDynamic = p.SCtx().GetSessionVars().StmtCtx.UseDynamicPruneMode
			tblStats := plannerstats.GetStatsTable(p.SCtx(), partTbl.Meta(), partTbl.Meta().ID)
			observedPseudo = tblStats.Pseudo
			observedRowCount = tblStats.RealtimeCount
			observedVersion = tblStats.Version
		})

		// Without StatsProvider on the cross-KS session, dynamic pruning falls back to
		// static mode because tidb_skip_missing_partition_stats is off.
		noStatsRes, err := pool.Get()
		require.NoError(t, err)
		defer pool.Destroy(noStatsRes)
		noStatsOut := make(chan importer.QueryChunk, 4)
		err = executor.RunImportQuery(ctx, noStatsRes.(sessionctx.Context), partCaptured, partSQL, 1<<20, noStatsOut)
		require.NoError(t, err)
		close(noStatsOut)
		require.False(t, observedDynamic)
		require.True(t, observedPseudo)
		noStatsResult := make(map[int64]int64)
		for batch := range noStatsOut {
			chk := batch.Chk
			for i := range chk.NumRows() {
				row := chk.GetRow(i)
				noStatsResult[row.GetInt64(0)] = row.GetInt64(1)
			}
		}
		require.Equal(t, map[int64]int64{1: 10, 2: 20}, noStatsResult)

		// Verify the production DXF ImportStepQuery path (importStepExecutor.readQuery)
		// loads target-keyspace stats automatically when given the cross-KS runtime handle.
		t.Cleanup(config.RestoreFunc())
		config.UpdateGlobal(func(c *config.Config) { c.TempDir = t.TempDir() })
		stepSQL := "import into unused_target from (select id, v from query_part where id < 10) with thread=2"
		nodes, err := tk.Session().Parse(ctx, stepSQL)
		require.NoError(t, err)
		require.NoError(t, executor.ResetContextOfStmt(tk.Session(), nodes[0]))
		require.NoError(t, tk.Session().PrepareTxnCtx(ctx, nodes[0]))
		compiled, err := (&executor.Compiler{Ctx: tk.Session()}).Compile(ctx, nodes[0])
		require.NoError(t, err)
		importPlan := compiled.Plan.(*plannercore.ImportInto)
		dstTbl, err := tk.Session().GetLatestInfoSchema().(infoschema.InfoSchema).TableByName(
			ctx, importPlan.Table.Schema, importPlan.Table.Name)
		require.NoError(t, err)
		plan, err := executor.NewImportPlan(ctx, tk.Session(), importPlan, dstTbl)
		require.NoError(t, err)
		sortDir := t.TempDir()
		plan.CloudStorageURI = sortDir
		plan.QuerySource, err = importer.CaptureQuerySource(tk.Session(), stepSQL)
		require.NoError(t, err)

		const taskID = int64(73754)
		metaBytes, err := json.Marshal(taskinfo.TaskMeta{Plan: *plan, Stmt: stepSQL})
		require.NoError(t, err)
		task := &proto.Task{
			TaskBase: proto.TaskBase{ID: taskID, Type: proto.ImportInto, Step: proto.ImportStepQuery, RequiredSlots: 2},
			Meta:     metaBytes,
		}
		param := taskexecutor.NewParamForTest(nil, nil, nil, ":4000")
		param.TaskRuntime = handle
		taskExec := importinto.NewImportExecutor(ctx, task, param)
		defer taskExec.Close()
		step, err := taskExec.(interface {
			GetStepExecutor(*proto.Task) (execute.StepExecutor, error)
		}).GetStepExecutor(task)
		require.NoError(t, err)
		execute.SetFrameworkInfo(step, task, &proto.StepResource{
			CPU: proto.NewAllocatable(2),
			Mem: proto.NewAllocatable(64 << 20),
		}, nil, nil)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/importinto/createTableImporterForTest", `return(true)`)
		require.NoError(t, step.Init(ctx))
		defer func() { require.NoError(t, step.Cleanup(ctx)) }()

		backend, err := objstore.ParseBackend(sortDir, nil)
		require.NoError(t, err)
		sortStore, err := objstore.NewWithDefaultOpt(ctx, backend)
		require.NoError(t, err)
		defer sortStore.Close()

		subtaskInput := importinto.ImportStepMeta{
			ID:           1,
			ExternalPath: globalsort.PlanMetaPath(taskID, proto.Step2Str(proto.ImportInto, proto.ImportStepQuery), 1),
		}
		require.NoError(t, subtaskInput.WriteJSONToExternalStorage(ctx, sortStore, &subtaskInput))
		subtaskMeta, err := json.Marshal(subtaskInput)
		require.NoError(t, err)
		subtask := &proto.Subtask{
			SubtaskBase: proto.SubtaskBase{ID: 1, TaskID: taskID},
			Meta:        subtaskMeta,
		}

		observedDynamic = false
		observedPseudo = true
		observedRowCount = 0
		observedVersion = 0
		require.NoError(t, step.RunSubtask(ctx, subtask))
		require.True(t, observedDynamic)
		require.False(t, observedPseudo)
		require.Greater(t, observedVersion, uint64(0))
		require.Equal(t, int64(4), observedRowCount)

		var stepOutput importinto.ImportStepMeta
		require.NoError(t, json.Unmarshal(subtask.Meta, &stepOutput))
		require.NoError(t, stepOutput.ReadJSONFromExternalStorage(ctx, sortStore, &stepOutput))
		require.EqualValues(t, 2, stepOutput.SortedDataMeta.TotalKVCnt)
	})
	t.Run("job check and ordinary holder share a runtime", func(t *testing.T) {
		ctx := util.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
		check, err := sysKSDom.AcquireKSRuntimeWithContext(ctx, targetKS, "test/job-check")
		require.NoError(t, err)
		defer check.Release(true)
		require.Same(t, handle.SysSessionPool(), check.SysSessionPool())
		mgr := storage.NewTaskManager(check.SysSessionPool())
		for _, sql := range []string{
			"select count(1) from mysql.tidb_ddl_job",
			"select count(1) from mysql.tidb_import_jobs where status in ('pending', 'running')",
		} {
			rows, err := mgr.ExecuteSQLWithNewSession(ctx, sql)
			require.NoError(t, err)
			require.Len(t, rows, 1)
		}
		check.Release(true)
		_, exists := crossKSMgr.Get(targetKS)
		require.True(t, exists, "the ordinary holder still needs the runtime")
		handle.Release(false)
		_, exists = crossKSMgr.Get(targetKS)
		require.True(t, exists, "ordinary release keeps the idle runtime available for reuse")
	})
}

func TestDomainAlterTableModeInKeyspaceSubmitOnly(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("cross keyspace runtime acquire is supported only in nextgen kernel")
	}
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 2})
	t.Cleanup(func() {
		cluster.Terminate(t)
	})
	keyspaceIDs := map[string]uint32{
		keyspace.System: 1,
		"ks-ddl-submit": 2,
	}
	getETCDCli := func(ks string, ksID uint32) *clientv3.Client {
		for i := range 2 {
			cli := cluster.Client(i)
			if cli == nil {
				continue
			}
			cluster.TakeClient(i)
			codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksID}, Name: ks})
			require.NoError(t, err)
			etcd.SetEtcdCliByNamespace(cli, keyspace.MakeKeyspaceEtcdNamespace(codec))
			return cli
		}
		require.Fail(t, "cannot find etcd client for keyspace %s", ks)
		return nil
	}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/injectETCDCli",
		func(cliP **clientv3.Client, ks string) {
			id, ok := keyspaceIDs[ks]
			require.True(t, ok)
			*cliP = getETCDCli(ks, id)
		},
	)

	registerUnistore(t)
	sysKSStore, sysKSDom := testkit.CreateMockStoreAndDomainForKS(t, keyspace.System)
	storeMap := make(map[string]kv.Storage, 2)
	storeMap[keyspace.System] = sysKSStore
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/beforeGetStore",
		func(fnP *func(string) (store kv.Storage, err error)) {
			*fnP = func(ks string) (store kv.Storage, err error) {
				return storeMap[ks], nil
			}
		},
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/crossks/skipCloseStore",
		func(shouldCloseStore *bool) {
			*shouldCloseStore = false
		},
	)

	targetKS := "ks-ddl-submit"
	targetStore, targetDom := testkit.CreateMockStoreAndDomainForKS(t, targetKS)
	storeMap[targetKS] = targetStore
	targetTK := testkit.NewTestKit(t, targetStore)
	targetTK.MustExec("use test")
	targetTK.MustExec("create table t_mode(id int)")
	targetTK.MustExec("create table t_mode_upgrade(id int)")
	originalKeyspace := config.GetGlobalKeyspaceName()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = keyspace.System
	})
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = originalKeyspace
		})
		sysKSDom.GetCrossKSMgr().CloseKS(targetKS)
	})

	dbInfo, tbl := getAlterTableModeTarget(t, targetDom.InfoSchema())
	req := model.AlterTableModeTarget{
		SchemaID:   dbInfo.ID,
		SchemaName: ast.NewCIStr("test"),
		TableID:    tbl.Meta().ID,
		TableName:  ast.NewCIStr("t_mode"),
		TargetMode: model.TableModeImport,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	require.NoError(t, alterTableModeInKeyspaceForTest(ctx, sysKSDom, "test/domain-alter-table-mode", targetKS, req))
	require.Equal(t, model.TableModeImport, getTargetTableMode(t, targetStore, dbInfo.ID, tbl.Meta().ID))
	globalIDAfterImport := getGlobalID(t, targetStore)
	require.NoError(t, alterTableModeInKeyspaceForTest(ctx, sysKSDom, "test/domain-alter-table-mode-retry", targetKS, req))
	require.Equal(t, globalIDAfterImport, getGlobalID(t, targetStore))
	require.Equal(t, model.TableModeImport, getTargetTableMode(t, targetStore, dbInfo.ID, tbl.Meta().ID))

	req.SchemaName = ast.NewCIStr("renamed_test")
	err := alterTableModeInKeyspaceForTest(ctx, sysKSDom, "test/domain-alter-table-mode-schema-mismatch", targetKS, req)
	require.ErrorContains(t, err, "expected schema name")

	req.SchemaName = ast.NewCIStr("test")
	req.TableName = ast.NewCIStr("renamed_t_mode")
	err = alterTableModeInKeyspaceForTest(ctx, sysKSDom, "test/domain-alter-table-mode-mismatch", targetKS, req)
	require.ErrorContains(t, err, "expected table name")

	req.TableName = ast.NewCIStr("t_mode")
	req.TargetMode = model.TableModeNormal
	require.NoError(t, alterTableModeInKeyspaceForTest(ctx, sysKSDom, "test/domain-alter-table-mode", targetKS, req))
	require.Equal(t, model.TableModeNormal, getTargetTableMode(t, targetStore, dbInfo.ID, tbl.Meta().ID))

	_, upgradeTbl := getAlterTableModeTargetByName(t, targetDom.InfoSchema(), "t_mode_upgrade")
	crossKSMgr := sysKSDom.GetCrossKSMgr()
	sessMgr, ok := crossKSMgr.Get(targetKS)
	require.True(t, ok)
	require.Nil(t, sessMgr.ServerStateSyncer().WatchChan())
	sysTblMgr := systable.NewManager(sess.NewSessionPool(sessMgr.SysSessionPool()))
	jobCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	minJobID, err := sysTblMgr.GetMinJobID(jobCtx, 0)
	require.NoError(t, err)
	require.Zero(t, minJobID)

	blockDDL := make(chan struct{})
	var unblockDDL sync.Once
	t.Cleanup(func() {
		_ = sessMgr.ServerStateSyncer().UpdateGlobalState(
			context.Background(), serverstate.NewStateInfo(serverstate.StateNormalRunning))
		unblockDDL.Do(func() {
			close(blockDDL)
		})
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
		<-blockDDL
	})
	require.NoError(t, sessMgr.ServerStateSyncer().UpdateGlobalState(
		context.Background(), serverstate.NewStateInfo(serverstate.StateUpgrading)))
	require.False(t, sessMgr.ServerStateSyncer().IsUpgradingState())
	upgradingReq := model.AlterTableModeTarget{
		SchemaID:   dbInfo.ID,
		SchemaName: ast.NewCIStr("test"),
		TableID:    upgradeTbl.Meta().ID,
		TableName:  ast.NewCIStr("t_mode_upgrade"),
		TargetMode: model.TableModeImport,
	}
	upgradingCtx, upgradingCancel := context.WithCancel(context.Background())
	defer upgradingCancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- alterTableModeInKeyspaceForTest(
			upgradingCtx, sysKSDom, "test/domain-alter-table-mode-upgrading", targetKS, upgradingReq)
	}()

	var jobW *model.JobW
	require.Eventually(t, func() bool {
		if !sessMgr.ServerStateSyncer().IsUpgradingState() {
			return false
		}
		currMinJobID, err := sysTblMgr.GetMinJobID(jobCtx, 0)
		if err != nil || currMinJobID == 0 {
			return false
		}
		currJob, err := sysTblMgr.GetJobByID(jobCtx, currMinJobID)
		if err != nil || currJob == nil {
			return false
		}
		minJobID = currMinJobID
		jobW = currJob
		return (jobW.State == model.JobStatePausing || jobW.State == model.JobStatePaused) &&
			jobW.AdminOperator == model.AdminCommandBySystem
	}, 30*time.Second, 50*time.Millisecond)
	require.True(t, sessMgr.ServerStateSyncer().IsUpgradingState())
	require.NotZero(t, minJobID)
	require.Contains(t, []model.JobState{model.JobStatePausing, model.JobStatePaused}, jobW.State,
		"job=%s, cross-KS submitter upgrading=%v",
		jobW, sessMgr.ServerStateSyncer().IsUpgradingState())
	require.Equal(t, model.AdminCommandBySystem, jobW.AdminOperator)

	upgradingCancel()
	select {
	case err = <-errCh:
		require.ErrorContains(t, err, "context canceled")
	case <-time.After(10 * time.Second):
		require.Fail(t, "cross keyspace AlterTableMode did not return after context cancellation")
	}
}

func alterTableModeInKeyspaceForTest(
	ctx context.Context,
	acquirer sqlsvrapi.Server,
	holderID string,
	targetKS string,
	req model.AlterTableModeTarget,
) error {
	runtime, err := acquirer.AcquireKSRuntime(targetKS, holderID)
	if err != nil {
		return err
	}
	defer runtime.Release(false)
	return runtime.AlterTableMode(ctx, req)
}

func getAlterTableModeTarget(t *testing.T, is infoschema.InfoSchema) (*model.DBInfo, table.Table) {
	return getAlterTableModeTargetByName(t, is, "t_mode")
}

func getAlterTableModeTargetByName(t *testing.T, is infoschema.InfoSchema, tableName string) (*model.DBInfo, table.Table) {
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(tableName))
	require.NoError(t, err)
	return dbInfo, tbl
}

func getTargetTableMode(t *testing.T, store kv.Storage, schemaID, tableID int64) model.TableMode {
	var mode model.TableMode
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		tblInfo, err := meta.NewMutator(txn).GetTable(schemaID, tableID)
		if err != nil {
			return err
		}
		mode = tblInfo.Mode
		return nil
	}))
	return mode
}

func getGlobalID(t *testing.T, store kv.Storage) int64 {
	var id int64
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		var err error
		id, err = meta.NewReader(txn).GetGlobalID()
		return err
	}))
	return id
}
