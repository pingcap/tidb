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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/schemaver"
	"github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"go.etcd.io/etcd/tests/v3/integration"
)

const barrierFP = "github.com/pingcap/tidb/pkg/ddl/"

type uncertainCommitClient struct {
	tikv.Client
	target *atomic.Uint64
	fired  *atomic.Bool
}

func (c *uncertainCommitClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err == nil && req.Type == tikvrpc.CmdCommit && req.Commit().StartVersion == c.target.Load() && c.fired.CompareAndSwap(false, true) {
		return nil, context.Canceled
	}
	return resp, err
}

func TestSchemaBarrierAmbiguousCommit(t *testing.T) {
	var target atomic.Uint64
	var fired atomic.Bool
	store, _ := testkit.CreateMockStoreAndDomain(t, mockstore.WithClientHijacker(func(inner tikv.Client) tikv.Client {
		return &uncertainCommitClient{inner, &target, &fired}
	}))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int,b int)")
	tk.MustExec("insert into t values (1,10)")
	writer := testkit.NewTestKit(t, store)
	writer.MustExec("use test")
	var started, attempted, published, waited, advanced atomic.Bool
	var ver atomic.Int64
	testfailpoint.EnableCall(t, barrierFP+"beforeCommitSchemaStep", func(job *model.Job, ts uint64) {
		if job.Type == model.ActionAddPrimaryKey && job.SchemaState == model.StateWriteOnly && target.CompareAndSwap(0, ts) {
			ver.Store(job.LastSchemaVersion)
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"beforeRefreshJob", func(job *model.Job) {
		if job.Type != model.ActionAddPrimaryKey {
			return
		}
		if job.SchemaState == model.StateDeleteOnly && started.CompareAndSwap(false, true) {
			writer.MustExec("begin")
			writer.MustQuery("select * from t").Check(testkit.Rows("1 10"))
		}
		if fired.Load() && attempted.CompareAndSwap(false, true) {
			writer.MustExec("insert into t values (NULL,20)")
			writer.MustExec("commit")
			// Model the original owner disappearing after committing the MDL row.
			writer.MustExec(fmt.Sprintf("update mysql.tidb_mdl_info set owner_id='old-owner' where job_id=%d", job.ID))
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"afterPublishSchemaVersion", func(job *model.Job, v int64) {
		if job.Type == model.ActionAddPrimaryKey && v == ver.Load() {
			published.Store(true)
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"afterWaitVersionSynced", func(_ *schemaver.SyncSummary) {
		if published.Load() {
			waited.Store(true)
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAddPrimaryKey && job.SchemaState == model.StateWriteOnly {
			rows := writer.MustQuery(fmt.Sprintf("select version from mysql.tidb_mdl_info where job_id=%d", job.ID)).Rows()
			advanced.Store(waited.Load() && len(rows) == 0)
		}
	})
	err := tk.ExecToErr("alter table t add primary key(a) nonclustered")
	require.True(t, started.Load() && fired.Load() && attempted.Load())
	require.Positive(t, ver.Load())
	require.True(t, advanced.Load(), "advanced before recovering WriteOnly")
	// The WriteOnly validation must see the committed NULL and roll back the PK.
	require.True(t, dbterror.ErrInvalidUseOfNull.Equal(err), "%v", err)
	tk.MustQuery("select b from t where a is null").Check(testkit.Rows("20"))
	tk.MustQuery("select is_nullable from information_schema.columns where table_schema='test' and table_name='t' and column_name='a'").Check(testkit.Rows("YES"))
	tk.MustExec("admin check table t")
}

func TestSchemaBarrierCancelling(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set global tidb_enable_check_constraint=1")
	defer tk.MustExec("set global tidb_enable_check_constraint=default")
	tk.MustExec("create table t(a int)")
	admin := testkit.NewTestKit(t, store)
	var cancelled, published, waited atomic.Bool
	var rollbackVer atomic.Int64
	testfailpoint.EnableCall(t, barrierFP+"afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type == model.ActionAddCheckConstraint && job.SchemaState == model.StateWriteOnly && cancelled.CompareAndSwap(false, true) {
			admin.MustQuery(fmt.Sprintf("admin cancel ddl jobs %d", job.ID)).Check(testkit.Rows(fmt.Sprintf("%d successful", job.ID)))
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"beforeWaitSchemaSynced", func(job *model.Job, v int64) {
		if job.Type == model.ActionAddCheckConstraint && job.IsCancelling() && v > 0 {
			rollbackVer.Store(v)
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"afterPublishSchemaVersion", func(job *model.Job, v int64) {
		if job.IsCancelling() && v == rollbackVer.Load() && v == job.LastSchemaVersion {
			published.Store(true)
		}
	})
	testfailpoint.EnableCall(t, barrierFP+"afterWaitVersionSynced", func(_ *schemaver.SyncSummary) {
		if published.Load() {
			waited.Store(true)
		}
	})
	err := tk.ExecToErr("alter table t add constraint ck check(a>0)")
	require.True(t, dbterror.ErrCancelledDDLJob.Equal(err), "%v", err)
	require.True(t, cancelled.Load())
	require.Positive(t, rollbackVer.Load())
	require.True(t, waited.Load())
}

func TestSchemaBarrierCleanup(t *testing.T) {
	integration.BeforeTestExternal(t)
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	job := &model.Job{ID: 123, SchemaName: "test", State: model.JobStateRunning}
	tk.MustExec("replace into mysql.tidb_mdl_info(job_id,version,table_ids,owner_id) values(123,42,'1','old-owner')")
	require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), nil, job, 41))
	tk.MustQuery("select version from mysql.tidb_mdl_info where job_id=123").Check(testkit.Rows("42"))
	require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), nil, job, 42))
	assert.Empty(t, tk.MustQuery("select version from mysql.tidb_mdl_info where job_id=123").Rows())
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	cli := cluster.RandClient()
	key := fmt.Sprintf("%s/%d/node", util.DDLAllSchemaVersionsByJob, job.ID)
	for _, state := range []model.JobState{model.JobStateSynced, model.JobStateRollbackDone, model.JobStateCancelled} {
		job.State = state
		_, err := cli.Put(context.Background(), key, "42")
		require.NoError(t, err)
		tk.MustExec("replace into mysql.tidb_mdl_info(job_id,version,table_ids,owner_id) values(123,42,'1','old-owner')")
		require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), cli, job, 42))
		tk.MustQuery("select version from mysql.tidb_mdl_info where job_id=123").Check(testkit.Rows())
		before, err := cli.Get(context.Background(), key)
		require.NoError(t, err)
		assert.Len(t, before.Kvs, 1, state)
		require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), cli, job, 0))
		resp, err := cli.Get(context.Background(), key)
		require.NoError(t, err)
		assert.Empty(t, resp.Kvs, state)
	}
}

func TestSchemaBarrierOwnerOverlap(t *testing.T) {
	integration.BeforeTestExternal(t)
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	defer cluster.Terminate(t)
	cli := cluster.RandClient()
	job := &model.Job{ID: 123, SchemaName: "test", State: model.JobStateRollbackDone}
	key := fmt.Sprintf("%s/%d/node", util.DDLAllSchemaVersionsByJob, job.ID)
	tk.MustExec("replace into mysql.tidb_mdl_info(job_id,version,table_ids,owner_id) values(123,42,'1','old-owner')")
	_, err := cli.Put(context.Background(), key, "42")
	require.NoError(t, err)

	var fired atomic.Bool
	testfailpoint.EnableCall(t, barrierFP+"afterPublishSchemaVersion", func(j *model.Job, ver int64) {
		if j != job {
			return
		}
		require.Equal(t, int64(42), ver)
		// The old owner finishes both steps after the successor read the row,
		// but before it starts waiting for acknowledgements.
		require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), cli, job, ver))
		require.NoError(t, ddl.CleanMDLForTest(dom.SysSessionPool(), cli, job, 0))
		resp, err := cli.Get(context.Background(), key)
		require.NoError(t, err)
		require.Empty(t, resp.Kvs)
		fired.Store(true)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = ddl.RecoverMDLForTest(ctx, dom.SysSessionPool(), job)
	require.True(t, fired.Load())
	require.NoError(t, err)
	require.NoError(t, ctx.Err())
}

func TestSchemaBarrierMetaConflict(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, mdl := range []bool{true, false} {
		if !mdl && kerneltype.IsNextGen() {
			continue
		}
		t.Run(fmt.Sprintf("mdl=%t", mdl), func(t *testing.T) {
			if !mdl {
				tk.MustExec("set global tidb_enable_metadata_lock=0")
				defer tk.MustExec("set global tidb_enable_metadata_lock=default")
			}
			tk.MustExec("create table t_conflict(a int)")
			defer tk.MustExec("drop table t_conflict")
			var conflict, recovered, retried atomic.Bool
			var republished atomic.Bool
			if !mdl {
				testfailpoint.EnableCall(t, barrierFP+"afterPublishSchemaVersion", func(job *model.Job, v int64) {
					if job.Type == model.ActionAddIndex && job.SchemaState == model.StateWriteOnly && recovered.Load() && v >= job.LastSchemaVersion {
						republished.Store(true)
					}
				})
			}
			testfailpoint.EnableCall(t, barrierFP+"beforeTransitOneJobStep", func(job *model.JobW) {
				if job.Type == model.ActionAddIndex && job.SchemaState == model.StateWriteOnly {
					if conflict.CompareAndSwap(false, true) {
						// Simulate a stale owner snapshot at checkJobMetaUnchanged.
						job.Bytes = nil
					} else {
						retried.Store(recovered.Load() && (mdl || republished.Load()))
					}
				}
			})
			testfailpoint.EnableCall(t, barrierFP+"beforeRecoverSchemaVersion", func(job *model.Job) {
				if job.Type == model.ActionAddIndex && conflict.Load() {
					recovered.Store(true)
				}
			})
			tk.MustExec("alter table t_conflict add index i(a)")
			require.True(t, conflict.Load())
			require.True(t, retried.Load())
		})
	}
}
