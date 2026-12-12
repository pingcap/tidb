// Copyright 2025 PingCAP, Inc.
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
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/gcworker"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/servicediscovery"
)

// Unit tests for keyrange building

type mockCodec struct {
	tikv.Codec
}

type truncateAffinityPDClient struct {
	pdhttp.Client
	manager    affinity.Manager
	failCreate atomic.Bool
	failDelete atomic.Bool
	// Cancellation tests exhaust all three lightweight retries after a partial
	// commit or lost response, so they still exercise unused-group cleanup.
	retryFailures     atomic.Int64
	retryError        atomic.Value
	fail503Once       atomic.Bool
	failOnce          atomic.Bool
	failAfterCreate   atomic.Bool
	lastCreatedGroups atomic.Value
	createCalls       atomic.Int64
	createFailures    atomic.Int64
	notFoundCreates   atomic.Int64
	deleteCalls       atomic.Int64
	failAffinityAPI   atomic.Bool
	// unsupportedAffinityAPI makes the affinity API answer like a PD without it.
	unsupportedAffinityAPI atomic.Bool
	fail503Reads           atomic.Int64
	getCalls               atomic.Int64
	getPrefixCalls         atomic.Int64
	getAllTimeouts         atomic.Int64
	failPolicy             atomic.Bool
	policyChunkSize        atomic.Int64 // Commit this many groups before injecting a policy failure.
	policyCalls            atomic.Int64
	nilDeleteContext       atomic.Bool
	deleteHasDeadline      atomic.Bool
	afterCreate            func(context.Context) error
	// labelRules maps a group ID to its key ranges. PD stores them in a label
	// rule that is created and force-deleted together with the group.
	labelRules sync.Map
	// partialCreateLimit, when positive, fails a request once it commits that
	// many groups, after partialCreateSkip requests have succeeded.
	// partialCreatedIDs records the committed IDs.
	partialCreateLimit atomic.Int64
	partialCreateSkip  atomic.Int64
	partialCreatedIDs  atomic.Value
	// everCreated records every group ID PD has committed, including deleted ones.
	everCreated sync.Map
}

func (c *truncateAffinityPDClient) requireEverCreated(t *testing.T, groups map[string][]pdhttp.AffinityGroupKeyRange) {
	require.NotEmpty(t, groups)
	for id := range groups {
		_, ok := c.everCreated.Load(id)
		require.True(t, ok, "group %s must have been created before the job was cancelled", id)
	}
}

// newlyRequestedGroups excludes groups that already belonged to the table.
func newlyRequestedGroups(
	requested, original map[string][]pdhttp.AffinityGroupKeyRange,
) map[string][]pdhttp.AffinityGroupKeyRange {
	newGroups := make(map[string][]pdhttp.AffinityGroupKeyRange)
	for id, ranges := range requested {
		if _, exists := original[id]; !exists {
			newGroups[id] = ranges
		}
	}
	return newGroups
}

func (c *truncateAffinityPDClient) labelRule(id string) ([]pdhttp.AffinityGroupKeyRange, bool) {
	ranges, ok := c.labelRules.Load(id)
	if !ok {
		return nil, false
	}
	return ranges.([]pdhttp.AffinityGroupKeyRange), true
}

func (c *truncateAffinityPDClient) CreateAffinityGroups(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, _ ...pdhttp.CreateAffinityGroupsOption) (map[string]*pdhttp.AffinityGroupState, error) {
	c.createCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.retryFailures.Load() > 0 {
		c.retryFailures.Add(-1)
		return nil, c.retryError.Load().(error)
	}
	if c.notFoundCreates.Load() > 0 {
		c.notFoundCreates.Add(-1)
		return nil, fmt.Errorf("request pd http api failed with status: '404 Not Found', body: 'unsupported affinity POST'")
	}
	if c.fail503Once.Swap(false) {
		c.createFailures.Add(1)
		return nil, fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'injected transient creation failure'")
	}
	if c.failCreate.Load() || c.failOnce.Swap(false) {
		c.createFailures.Add(1)
		return nil, fmt.Errorf("injected affinity creation failure")
	}
	if c.partialCreateLimit.Load() > 0 && c.partialCreateSkip.Add(-1) < 0 {
		return c.createPartially(ctx, groups, int(c.partialCreateLimit.Swap(0)))
	}
	if err := c.manager.CreateAffinityGroupsIfNotExists(ctx, groups); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(groups))
	for id, ranges := range groups {
		ids = append(ids, id)
		c.labelRules.LoadOrStore(id, ranges)
		c.everCreated.Store(id, struct{}{})
	}
	c.lastCreatedGroups.Store(groups)
	if c.failAfterCreate.Swap(false) {
		return nil, c.exhaustCreationRetries(fmt.Errorf("injected response loss after affinity creation"))
	}
	if c.afterCreate != nil {
		if err := c.afterCreate(ctx); err != nil {
			return nil, err
		}
	}
	return c.manager.GetAffinityGroups(ctx, ids)
}

func (c *truncateAffinityPDClient) exhaustCreationRetries(err error) error {
	c.retryError.Store(err)
	c.retryFailures.Store(3)
	return err
}

// createPartially commits groups in ID order and fails if it reaches limit.
// PD does this when a request spans several etcd transactions and a later one
// fails after the earlier ones have committed.
func (c *truncateAffinityPDClient) createPartially(ctx context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, limit int) (map[string]*pdhttp.AffinityGroupState, error) {
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	committedIDs := ids[:min(limit, len(ids))]
	committed := make(map[string][]pdhttp.AffinityGroupKeyRange, len(committedIDs))
	for _, id := range committedIDs {
		committed[id] = groups[id]
	}
	if err := c.manager.CreateAffinityGroupsIfNotExists(ctx, committed); err != nil {
		return nil, err
	}
	for id, ranges := range committed {
		c.labelRules.LoadOrStore(id, ranges)
		c.everCreated.Store(id, struct{}{})
	}
	c.partialCreatedIDs.Store(committedIDs)
	if len(committedIDs) == limit {
		return nil, c.exhaustCreationRetries(fmt.Errorf("injected affinity creation failure after %d of %d groups", limit, len(ids)))
	}
	return c.manager.GetAffinityGroups(ctx, committedIDs)
}

func (c *truncateAffinityPDClient) affinityAPIError() error {
	if c.unsupportedAffinityAPI.Load() {
		return fmt.Errorf("request pd http api failed with status: '404 Not Found', body: 'route not found'")
	}
	if !c.failAffinityAPI.Load() {
		return nil
	}
	return fmt.Errorf("request pd http api failed: %w", context.DeadlineExceeded)
}

func (c *truncateAffinityPDClient) BatchDeleteAffinityGroups(ctx context.Context, ids []string, _ bool) error {
	c.deleteCalls.Add(1)
	if err := c.affinityAPIError(); err != nil {
		return err
	}
	// Match the real HTTP client's context validation; the mock manager ignores it.
	if _, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://pd/affinity-groups", nil); err != nil {
		c.nilDeleteContext.Store(ctx == nil)
		return err
	}
	_, hasDeadline := ctx.Deadline()
	c.deleteHasDeadline.Store(hasDeadline)
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.failDelete.Load() {
		return fmt.Errorf("injected affinity deletion failure")
	}
	if err := c.manager.DeleteAffinityGroups(ctx, ids); err != nil {
		return err
	}
	for _, id := range ids {
		c.labelRules.Delete(id)
	}
	return nil
}

func (c *truncateAffinityPDClient) readAPIError() error {
	for {
		rem := c.fail503Reads.Load()
		if rem <= 0 {
			break
		}
		if c.fail503Reads.CompareAndSwap(rem, rem-1) {
			return fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'injected transient read failure'")
		}
	}
	return c.affinityAPIError()
}

func (c *truncateAffinityPDClient) GetAffinityGroups(ctx context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.getCalls.Add(1)
	if err := c.readAPIError(); err != nil {
		return nil, err
	}
	return c.manager.GetAffinityGroups(ctx, ids)
}

func (c *truncateAffinityPDClient) UpdateAffinityGroupPolicies(ctx context.Context, ids []string, policy string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.policyCalls.Add(1)
	if c.failPolicy.Load() {
		if chunkSize := int(c.policyChunkSize.Load()); chunkSize > 0 && len(ids) > chunkSize {
			if err := c.manager.UpdateAffinityGroupPolicies(ctx, ids[:chunkSize], policy); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("request pd http api failed with status: '500 Internal Server Error', body: 'injected policy failure'")
	}
	if err := c.manager.UpdateAffinityGroupPolicies(ctx, ids, policy); err != nil {
		return nil, err
	}
	return c.manager.GetAffinityGroups(ctx, ids)
}

func (c *truncateAffinityPDClient) GetAffinityGroupsByPrefix(ctx context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.getPrefixCalls.Add(1)
	if err := c.readAPIError(); err != nil {
		c.getAllTimeouts.Add(1)
		return nil, err
	}
	return c.manager.GetAffinityGroupsByPrefix(ctx, prefix)
}

type affinityDDLTest struct {
	store    kv.Storage
	dom      *domain.Domain
	cli      *truncateAffinityPDClient
	tk       *testkit.TestKit
	tkCancel *testkit.TestKit
	schemaID int64
}

func newAffinityDDLTest(t *testing.T) *affinityDDLTest {
	t.Helper()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	cli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })
	waitTime := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(waitTime) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	return &affinityDDLTest{store, dom, cli, tk, testkit.NewTestKit(t, store), db.ID}
}

func (s *affinityDDLTest) tableInfo(t *testing.T, name string) *model.TableInfo {
	t.Helper()
	tbl, err := s.dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
	require.NoError(t, err)
	return tbl.Meta().Clone()
}

func (s *affinityDDLTest) persisted(t *testing.T, id int64) *model.TableInfo {
	t.Helper()
	info, err := meta.NewReader(s.store.GetSnapshot(kv.MaxVersion)).GetTable(s.schemaID, id)
	require.NoError(t, err)
	return info
}

func (s *affinityDDLTest) groupsOf(t *testing.T, info *model.TableInfo) map[string][]pdhttp.AffinityGroupKeyRange {
	t.Helper()
	groups, err := ddl.BuildAffinityGroupDefinitionsForTest(s.store.GetCodec(), info, nil)
	require.NoError(t, err)
	return groups
}

func TestAffinityMViewOutOfPlaceCutoverCleanup(t *testing.T) {
	for _, tc := range []struct {
		name           string
		oldAffinity    bool
		shadowAffinity bool
	}{
		{name: "without_affinity"},
		{name: "with_affinity", oldAffinity: true, shadowAffinity: true},
		{name: "shadow_only", shadowAffinity: true},
		{name: "old_only", oldAffinity: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newAffinityDDLTest(t)
			s.tk.MustExec("set tidb_mview_enable = on")
			s.tk.MustExec("create table source (a int not null)")
			s.tk.MustExec("create materialized view log on source (a)")
			s.tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from source group by a")
			oldMV := s.tableInfo(t, "mv")
			if tc.oldAffinity {
				oldMV.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
				require.NoError(t, kv.RunInNewTxn(context.Background(), s.store, true, func(_ context.Context, txn kv.Transaction) error {
					return meta.NewMutator(txn).UpdateTable(s.schemaID, oldMV)
				}))
				require.NoError(t, affinity.CreateGroupsIfNotExists(context.Background(), s.groupsOf(t, oldMV)))
				require.NoError(t, s.dom.Reload())
			}
			shadowName := ast.NewCIStr("__mv_shadow_affinity_cleanup")
			shadow, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: shadowName}, oldMV, &ast.CreateTableStmt{})
			require.NoError(t, err)
			shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMV.ID}
			// The cleanup decision must describe the retired table, even when the
			// internal DDL API is given a shadow with different affinity metadata.
			shadow.Affinity = nil
			if tc.shadowAffinity {
				shadow.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
			}
			require.NoError(t, s.dom.DDLExecutor().CreateMaterializedViewShadowTable(s.tk.Session(), s.schemaID, ast.NewCIStr("test"), shadow))
			shadow = s.tableInfo(t, shadowName.O)
			source := s.tableInfo(t, "source")
			sources := []model.MViewRefreshSource{{TableID: source.ID, MLogID: source.MaterializedViewBase.MLogID}}
			s.tk.MustExec("update mysql.tidb_mview_refresh_info set last_success_read_tso = null where mview_id = ?", oldMV.ID)
			s.tk.Session().SetValue(sessionctx.QueryString, "REFRESH MATERIALIZED VIEW mv COMPLETE OUT OF PLACE")
			s.cli.deleteCalls.Store(0)
			require.NoError(t, s.dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
				s.tk.Session(), s.schemaID, ast.NewCIStr("test"), oldMV.Name, oldMV.ID, shadow.ID,
				123456789, sources, nil, 0, true, nil, false,
			))
			require.Equal(t, shadow.ID, s.tableInfo(t, "mv").ID, "cutover must promote shadow table")
			require.Zero(t, s.cli.deleteCalls.Load(), "cutover must defer affinity group deletion to delete-range GC")
			cutoverJob := latestHistoryJobByType(t, s.tk, model.ActionMViewRefreshOutOfPlaceCutover)
			cutoverArgs, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(cutoverJob)
			require.NoError(t, err)
			require.Equal(t, tc.oldAffinity, cutoverArgs.OldMViewHasAffinity)
			resolvedGroups, err := ddl.ResolveRetiredAffinityGroupIDs(context.Background(), s.store.GetCodec(), cutoverJob)
			require.NoError(t, err)
			if tc.oldAffinity {
				expectedGroupID := ddl.GetTableAffinityGroupID(s.store.GetCodec(), oldMV.ID)
				require.Equal(t, []string{expectedGroupID}, resolvedGroups)
				requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, oldMV), true, "retired MV's group must stay until delete-range GC")
			} else {
				require.Empty(t, resolvedGroups)
			}
			if tc.shadowAffinity {
				requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, shadow), true, "cutover must preserve the replacement MV's group")
			}
		})
	}
}

func TestAffinityCancelledCreateOnEntryTooLarge(t *testing.T) {
	for _, action := range []model.ActionType{model.ActionCreateTable, model.ActionCreateMaterializedViewShadow} {
		t.Run(action.String(), func(t *testing.T) {
			s := newAffinityDDLTest(t)
			var created atomic.Pointer[model.TableInfo]
			var jobID atomic.Int64
			// Fail the job row update after CREATE has written table metadata and PD groups.
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
				if job.Type == action && job.IsDone() {
					created.Store(job.BinlogInfo.TableInfo.Clone())
					jobID.Store(job.ID)
					*err = kv.ErrEntryTooLarge
				}
			})

			var err error
			if action == model.ActionCreateTable {
				err = s.tk.ExecToErr("create table oversized_job (a int) affinity='table'")
			} else {
				s.tk.MustExec("set tidb_mview_enable = on")
				s.tk.MustExec("create table source (a int not null)")
				s.tk.MustExec("create materialized view log on source (a)")
				s.tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from source group by a")
				mv := s.tableInfo(t, "mv")
				name := ast.NewCIStr("__mv_shadow_oversized_job")
				shadow, buildErr := ddl.BuildTableInfoWithLike(ast.Ident{Name: name}, mv, &ast.CreateTableStmt{})
				require.NoError(t, buildErr)
				shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mv.ID}
				shadow.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
				err = s.dom.DDLExecutor().CreateMaterializedViewShadowTable(s.tk.Session(), s.schemaID, ast.NewCIStr("test"), shadow)
			}
			require.True(t, kv.ErrEntryTooLarge.Equal(err), "unexpected CREATE error: %v", err)
			info := created.Load()
			require.NotNil(t, info, "CREATE must reach the job row update")
			require.Nil(t, s.persisted(t, info.ID))

			rows := s.tk.MustQuery("select job_meta from mysql.tidb_ddl_history where job_id = ?", jobID.Load()).Rows()
			require.Len(t, rows, 1)
			var job model.Job
			require.NoError(t, job.Decode([]byte(rows[0][0].(string))))
			require.Equal(t, model.JobStateCancelled, job.State)
			require.NotNil(t, job.BinlogInfo)
			require.Zero(t, job.LastSchemaVersion)
			require.Zero(t, job.BinlogInfo.SchemaVersion)
			require.Nil(t, job.BinlogInfo.TableInfo)
			groups := s.groupsOf(t, info)
			s.cli.requireEverCreated(t, groups)
			requireAffinityGroupsWithLabelRules(t, s.cli, groups, false, "oversized CREATE must clean up its PD groups")
		})
	}
}

func TestAffinityCancelledTruncateOnEntryTooLarge(t *testing.T) {
	cases := []struct {
		name         string
		query        string
		action       model.ActionType
		updatedState model.SchemaState
	}{
		{"table", "truncate table p", model.ActionTruncateTable, model.StatePublic},
		{"partition before replacement commit", "alter table p truncate partition p0", model.ActionTruncateTablePartition, model.StateWriteOnly},
		{"partition after replacement commit", "alter table p truncate partition p0", model.ActionTruncateTablePartition, model.StateNone},
	}
	originalVersion := model.GetJobVerInUse()
	t.Cleanup(func() { model.SetJobVerInUse(originalVersion) })
	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("v%d/%s", version, tc.name), func(t *testing.T) {
				s := newAffinityDDLTest(t)
				model.SetJobVerInUse(version)
				s.tk.MustExec("create table p(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
				s.tk.MustExec("insert into p values (1),(11)")
				before := s.tableInfo(t, "p")
				persistedBefore := s.persisted(t, before.ID)
				originalGroups := s.groupsOf(t, before)
				var replacementGroups atomic.Value
				var encodedArgs atomic.Value
				var jobID atomic.Int64
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
					if job.Type != tc.action || job.TableID != before.ID || *err != nil {
						return
					}
					if job.Type == model.ActionTruncateTable && job.IsDone() ||
						job.Type == model.ActionTruncateTablePartition && job.SchemaState == model.StateWriteOnly {
						replacementGroups.Store(s.cli.lastCreatedGroups.Load())
					}
					// Fail after encoding the job, which also replaces its raw arguments.
					if job.SchemaState == tc.updatedState {
						encodedArgs.Store(string(job.RawArgs))
						jobID.Store(job.ID)
						*err = kv.ErrEntryTooLarge
					}
				})

				err := s.tk.ExecToErr(tc.query)
				require.True(t, kv.ErrEntryTooLarge.Equal(err), "unexpected TRUNCATE error: %v", err)
				job, err := ddl.GetHistoryJobByID(s.tk.Session(), jobID.Load())
				require.NoError(t, err)
				require.Equal(t, version, job.Version)
				require.Equal(t, model.JobStateCancelled, job.State)
				groups := newlyRequestedGroups(replacementGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange), originalGroups)
				if tc.action == model.ActionTruncateTablePartition {
					require.Len(t, groups, 1)
				}
				s.cli.requireEverCreated(t, groups)

				persisted := s.persisted(t, before.ID)
				if tc.updatedState == model.StateNone {
					committedGroups := s.groupsOf(t, persisted)
					for id := range groups {
						require.Contains(t, committedGroups, id)
					}
					requireAffinityGroupsWithLabelRules(t, s.cli, committedGroups, true, "cancellation must preserve the committed replacement and untouched partition groups")
					s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("11"))
				} else {
					require.Equal(t, persistedBefore, persisted)
					requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "cancellation must preserve the original partition groups")
					requireAffinityGroupsWithLabelRules(t, s.cli, groups, false, "cancellation must delete the uncommitted replacement groups")
					s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("1", "11"))
				}
				require.JSONEq(t, encodedArgs.Load().(string), string(job.RawArgs), "cleanup must preserve the history argument encoding")
			})
		}
	}
}

func TestAffinityCancelledCreateAfterAsyncNotify(t *testing.T) {
	var failedTableID atomic.Int64
	mgr := &recordingExternalWorkloadManager{
		role: config.RoleMaster,
		registerErrFn: func(id int64) error {
			failedTableID.Store(id)
			return context.DeadlineExceeded
		},
	}
	tk, store := createTTLExternalWorkloadTestKit(t, mgr)
	dom := domain.GetDomain(tk.Session())
	cli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)

	// TTL registration cancels CREATE after the notifier's internal SQL has
	// flushed the StatePublic table metadata into the worker transaction.
	require.ErrorContains(t, tk.ExecToErr(ttlTableSQL+" AFFINITY='table'"), context.DeadlineExceeded.Error())
	id := failedTableID.Load()
	require.NotZero(t, id)
	groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), id)
	_, created := cli.everCreated.Load(groupID)
	require.True(t, created)
	persisted, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(db.ID, id)
	require.NoError(t, err)
	require.Nil(t, persisted, "cancelled CREATE must roll back the flushed table metadata")
	groups, err := affinity.GetGroups(context.Background(), []string{groupID})
	require.NoError(t, err)
	require.Empty(t, groups)
	_, labelExists := cli.labelRule(groupID)
	require.False(t, labelExists)
	require.NoError(t, dom.Reload())
	tk.MustQuery("show tables like 't'").Check(testkit.Rows())
}

func TestAffinityTruncatePartitionCreateResponseLoss(t *testing.T) {
	for _, failDelete := range []bool{false, true} {
		t.Run(fmt.Sprintf("delete_failure=%v", failDelete), func(t *testing.T) {
			s := newAffinityDDLTest(t)
			s.tk.MustExec("create table p(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
			s.tk.MustExec("insert into p values (1),(11)")
			before := s.tableInfo(t, "p")
			persistedBefore := s.persisted(t, before.ID)
			originalGroups := s.groupsOf(t, before)
			s.cli.failAfterCreate.Store(true)
			s.cli.failDelete.Store(failDelete)
			require.ErrorContains(t, s.tk.ExecToErr("alter table p truncate partition p0"), "injected response loss")
			s.cli.failDelete.Store(false)
			require.Equal(t, before, s.tableInfo(t, "p"))
			require.Equal(t, persistedBefore, s.persisted(t, before.ID))
			s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("1", "11"))
			requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "cleanup must preserve both original partition groups")
			requested := s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange)
			replacementGroups := newlyRequestedGroups(requested, originalGroups)
			require.Len(t, replacementGroups, 1, "the PD request must contain exactly one replacement group")
			requireAffinityGroupsWithLabelRules(t, s.cli, replacementGroups, failDelete, "failed cleanup must not prevent cancellation")
		})
	}
}

func TestAffinityTruncatePartitionWithStaleIDs(t *testing.T) {
	cases := []struct {
		name            string
		partitionNames  string
		withGlobalIndex bool
	}{
		{"p0", "p0", false},
		{"p0,p1", "p0,p1", false},
		{"p0/global_index", "p0", true},
		{"p0,p1/global_index", "p0,p1", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events := make(chan *notifier.SchemaChangeEvent, 2)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/afterDDLNotifierCreated", func(n *notifier.DDLNotifier) {
				n.RegisterHandler(notifier.TestHandlerID, func(ctx context.Context, _ sessionctx.Context, event *notifier.SchemaChangeEvent) error {
					if event.GetType() == model.ActionTruncateTablePartition {
						select {
						case events <- event:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				})
			})
			s := newAffinityDDLTest(t)
			s.tk.MustExec("create table p(a int, b int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
			if tc.withGlobalIndex {
				s.tk.MustExec("alter table p add unique index idx_b(b) global")
			}
			s.tk.MustExec("insert into p values (1,1),(11,11)")
			before := s.tableInfo(t, "p")
			oldIDs := []int64{before.Partition.Definitions[0].ID}
			if tc.partitionNames == "p0,p1" {
				oldIDs = append(oldIDs, before.Partition.Definitions[1].ID)
			}
			// Capture the same IDs a queued job would see before the first truncate.
			db, ok := s.dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
			require.True(t, ok)
			job, args := buildTruncatePartitionJob(db, before, oldIDs, nil)
			beforeCalls := s.cli.createCalls.Load()
			s.tk.MustExec("alter table p truncate partition p0")
			afterFirst := s.persisted(t, before.ID)
			firstID := afterFirst.Partition.Definitions[0].ID
			require.NotEqual(t, oldIDs[0], firstID)
			require.Contains(t, s.cli.lastCreatedGroups.Load(), ddl.GetPartitionAffinityGroupID(s.store.GetCodec(), before.ID, firstID))
			require.Contains(t, s.cli.lastCreatedGroups.Load(), ddl.GetPartitionAffinityGroupID(s.store.GetCodec(), before.ID, before.Partition.Definitions[1].ID),
				"preparation includes untouched groups so missing groups can be backfilled")
			require.EqualValues(t, 1, s.cli.createCalls.Load()-beforeCalls, "preparation sends one idempotent request")
			s.tk.MustExec("insert into p values (2,2)")

			var writeOnlyTable atomic.Pointer[model.TableInfo]
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(runningJob *model.Job) {
				if runningJob.Type != model.ActionTruncateTablePartition || runningJob.SchemaState != model.StateWriteOnly {
					return
				}
				info, err := meta.NewReader(s.store.GetSnapshot(kv.MaxVersion)).GetTable(db.ID, before.ID)
				if err != nil {
					t.Error(err)
					return
				}
				writeOnlyTable.Store(info)
			})

			se := s.tk.Session()
			se.SetValue(sessionctx.QueryString, "alter table p truncate partition "+tc.partitionNames)
			exec := s.dom.DDLExecutor().(ddl.ExecutorForTest)
			beforeCalls = s.cli.createCalls.Load()
			require.NoError(t, exec.DoDDLJobWrapper(se, ddl.NewJobWrapperWithArgs(job, args, false)))
			require.EqualValues(t, 1, s.cli.createCalls.Load()-beforeCalls, "the queued job sends one idempotent request")
			require.Eventually(t, func() bool { return len(events) == 2 }, 10*time.Second, 10*time.Millisecond)
			// Discard the notification for the first truncate, which made p0's queued ID stale.
			<-events
			eventTable, added, dropped := (<-events).GetTruncatePartitionInfo()
			require.Equal(t, before.ID, eventTable.ID)
			require.Len(t, args.NewPartitionIDs, len(oldIDs))
			prepared := writeOnlyTable.Load()
			require.NotNil(t, prepared)
			require.ElementsMatch(t, args.NewPartitionIDs[1:], prepared.Partition.NewPartitionIDs)
			staleGroup := ddl.GetPartitionAffinityGroupID(s.store.GetCodec(), before.ID, args.NewPartitionIDs[0])
			_, created := s.cli.everCreated.Load(staleGroup)
			require.False(t, created, "a replacement group must not be created for stale partition ID %d", oldIDs[0])

			history, err := ddl.GetHistoryJobByID(se, job.ID)
			require.NoError(t, err)
			finishedArgs, err := model.GetFinishedTruncateTableArgs(history)
			require.NoError(t, err)
			diff, err := meta.NewReader(s.store.GetSnapshot(kv.MaxVersion)).GetSchemaDiff(history.BinlogInfo.SchemaVersion)
			require.NoError(t, err)
			require.NotNil(t, diff)
			after := s.persisted(t, before.ID)
			require.Equal(t, afterFirst.Partition.Definitions[0].ID, after.Partition.Definitions[0].ID)
			if len(oldIDs) == 2 {
				newPartitionID := after.Partition.Definitions[1].ID
				require.Equal(t, args.NewPartitionIDs[1], newPartitionID)
				require.Len(t, added.Definitions, 1)
				require.Len(t, dropped.Definitions, 1)
				require.Equal(t, oldIDs[1], dropped.Definitions[0].ID)
				require.Equal(t, newPartitionID, added.Definitions[0].ID)
				require.Equal(t, oldIDs[1:], finishedArgs.OldPartitionIDs)
				require.Equal(t, []*model.AffectedOption{{OldTableID: oldIDs[1], TableID: newPartitionID}}, diff.AffectedOpts)
				s.tk.MustQuery("select a from p order by a").Check(testkit.Rows("2"))
			} else {
				require.Empty(t, added.Definitions)
				require.Empty(t, dropped.Definitions)
				require.Empty(t, finishedArgs.OldPartitionIDs)
				require.Empty(t, diff.AffectedOpts)
				require.Equal(t, afterFirst.Partition.Definitions[1].ID, after.Partition.Definitions[1].ID)
				s.tk.MustQuery("select a from p order by a").Check(testkit.Rows("2", "11"))
			}
			if tc.withGlobalIndex {
				s.tk.MustExec("admin check table p")
			}
			requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, after), true, "the current partition groups must remain")
		})
	}
}

func TestAffinityTruncatePartitionCancelDuringCreate(t *testing.T) {
	s := newAffinityDDLTest(t)
	s.tk.MustExec("create table p(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	s.tk.MustExec("insert into p values (1),(11)")
	before := s.tableInfo(t, "p")
	persistedBefore := s.persisted(t, before.ID)
	originalGroups := s.groupsOf(t, before)
	var jobID atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionTruncateTablePartition && job.SchemaState == model.StatePublic {
			jobID.Store(job.ID)
		}
	})
	var canceledDuringCreate atomic.Bool
	s.cli.afterCreate = func(ctx context.Context) error {
		cancelCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		jobErrs, err := ddl.CancelJobs(cancelCtx, s.tkCancel.Session(), []int64{jobID.Load()})
		if err != nil {
			return err
		}
		if jobErrs[0] != nil {
			return jobErrs[0]
		}
		select {
		case <-ctx.Done():
			canceledDuringCreate.Store(true)
			return ctx.Err()
		case <-cancelCtx.Done():
			return fmt.Errorf("waiting for the DDL step context to be canceled: %w", cancelCtx.Err())
		}
	}
	// The cancel command can cause a write conflict and another rollback attempt.
	// Check the first rollback before a retry gets a fresh context.
	var checkedRollback, removedDuringRollback atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.ID != jobID.Load() || !job.IsCancelled() || !checkedRollback.CompareAndSwap(false, true) {
			return
		}
		for id := range s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange) {
			if _, original := originalGroups[id]; !original {
				if _, exists := s.cli.labelRule(id); exists {
					return
				}
			}
		}
		removedDuringRollback.Store(true)
	})
	require.Error(t, s.tk.ExecToErr("alter table p truncate partition p0"))
	require.True(t, canceledDuringCreate.Load(), "PD must observe cancellation after storing the replacement group")
	require.True(t, removedDuringRollback.Load(), "the in-step rollback must remove the replacement group's label rule")
	require.Equal(t, before, s.tableInfo(t, "p"))
	require.Equal(t, persistedBefore, s.persisted(t, before.ID))
	s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("1", "11"))
	requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "cleanup must preserve the original partition groups")
	replacementGroups := make(map[string][]pdhttp.AffinityGroupKeyRange)
	for id, ranges := range s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange) {
		if _, original := originalGroups[id]; !original {
			replacementGroups[id] = ranges
		}
	}
	require.Len(t, replacementGroups, 1)
	requireAffinityGroupsWithLabelRules(t, s.cli, replacementGroups, false, "rollback must remove the replacement group")
}

func TestAffinityTruncateTableFailureAtomicity(t *testing.T) {
	for _, withPolicy := range []bool{false, true} {
		t.Run(fmt.Sprintf("masking_policy=%v", withPolicy), func(t *testing.T) {
			s := newAffinityDDLTest(t)
			s.tk.MustExec("create table t(a int) affinity='table'")
			s.tk.MustExec("insert into t values (1)")
			if withPolicy {
				s.tk.MustExec("create masking policy mp on t(a) as a")
			}
			before := s.tableInfo(t, "t")
			persistedBefore := s.persisted(t, before.ID)
			for _, afterCreate := range []bool{false, true} {
				t.Run(fmt.Sprintf("response_loss=%v", afterCreate), func(t *testing.T) {
					s.cli.failCreate.Store(!afterCreate)
					s.cli.failAfterCreate.Store(afterCreate)
					failure := "injected affinity creation failure"
					if afterCreate {
						failure = "injected response loss after affinity creation"
					}
					require.ErrorContains(t, s.tk.ExecToErr("truncate table t"), failure)
					s.cli.failCreate.Store(false)
					require.Equal(t, persistedBefore, s.persisted(t, before.ID), "failed truncate must preserve persistent table metadata")
					tables, err := meta.NewReader(s.store.GetSnapshot(kv.MaxVersion)).ListTables(context.Background(), s.schemaID)
					require.NoError(t, err)
					for _, tbl := range tables {
						if tbl.Name.L == "t" {
							require.Equal(t, before.ID, tbl.ID, "failed truncate must not persist a replacement table")
						}
					}
					if withPolicy {
						s.tk.MustQuery("select table_id from mysql.tidb_masking_policy where policy_name='mp'").Check(testkit.Rows(fmt.Sprint(before.ID)))
					}
					s.tk.MustQuery("select * from t").Check(testkit.Rows("1"))
					requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, before), true, "failed truncate must keep the original groups")
					if afterCreate {
						replacementGroups := s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange)
						requireAffinityGroupsWithLabelRules(t, s.cli, replacementGroups, false, "failed truncate must clean up new table groups")
					}
				})
			}
			s.tk.MustExec("truncate table t")
			s.tk.MustQuery("select * from t").Check(testkit.Rows())
		})
	}
}

// requireAffinityGroupsWithLabelRules checks both the groups and the label
// rules that hold their key ranges.
func requireAffinityGroupsWithLabelRules(t *testing.T, cli *truncateAffinityPDClient, groups map[string][]pdhttp.AffinityGroupKeyRange, shouldExist bool, msg string) {
	require.NotEmpty(t, groups, msg)
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	states, err := affinity.GetGroups(context.Background(), ids)
	require.NoError(t, err, msg)
	for id, ranges := range groups {
		rule, ok := cli.labelRule(id)
		if shouldExist {
			require.Contains(t, states, id, msg)
			require.True(t, ok, "label rule of group %s should exist: %s", id, msg)
			require.Equal(t, ranges, rule, msg)
		} else {
			require.NotContains(t, states, id, msg)
			require.False(t, ok, "label rule of group %s should be deleted: %s", id, msg)
		}
	}
}

// failAndCancel injects a failure after PD group creation. Most cases cancel
// the retry through a separate session; event publication uses the error limit,
// and truncateTableErr cancels the retry before it reaches PD.
func (s *affinityDDLTest) failAndCancel(t *testing.T, point string, match func(*model.Job) bool, run func() error) error {
	t.Helper()
	const prefix = "github.com/pingcap/tidb/pkg/ddl/"
	var failed, cancelled atomic.Bool
	cancelDone := make(chan error, 1)
	inject := func(job *model.Job, err *error) {
		if match(job) && failed.CompareAndSwap(false, true) {
			*err = fmt.Errorf("injected schema version update failure")
		}
	}
	switch point {
	case "asyncNotifyEventError":
		s.tk.MustExec("set @@global.tidb_ddl_error_count_limit = 1")
		defer s.tk.MustExec("set @@global.tidb_ddl_error_count_limit = default")
		testfailpoint.Enable(t, prefix+point, "return")
	case "truncateTableErr":
		testfailpoint.EnableCall(t, prefix+"beforeUpdateSchemaVersion", inject)
		defer testfailpoint.Disable(t, prefix+"beforeUpdateSchemaVersion")
		testfailpoint.Enable(t, prefix+point, "1*return(false)->return(true)")
	default:
		testfailpoint.EnableCall(t, prefix+point, inject)
		testfailpoint.EnableCall(t, prefix+"beforeRefreshJob", func(job *model.Job) {
			if match(job) && failed.Load() && cancelled.CompareAndSwap(false, true) {
				errs, err := ddl.CancelJobs(context.Background(), s.tkCancel.Session(), []int64{job.ID})
				if err == nil && len(errs) > 0 {
					err = errs[0]
				}
				cancelDone <- err
			}
		})
		defer testfailpoint.Disable(t, prefix+"beforeRefreshJob")
	}
	ddlErr := run()
	testfailpoint.Disable(t, prefix+point)
	if point != "asyncNotifyEventError" {
		require.True(t, failed.Load(), "the failed attempt must precede cancellation")
		if point != "truncateTableErr" {
			require.True(t, cancelled.Load(), "the retry must be cancelled by the user")
			require.NoError(t, <-cancelDone)
		}
	}
	return ddlErr
}

func TestAffinityTruncateTableCancelKeepsOriginalGroups(t *testing.T) {
	s := newAffinityDDLTest(t)
	for _, level := range []string{"table", "partition"} {
		for _, failure := range []struct {
			point   string
			wantErr string
		}{
			{"beforeUpdateSchemaVersion", "injected schema version update failure"},
			{"asyncNotifyEventError", "mock publish event error"},
			{"afterUpdateJobToTable", "Cancelled DDL job"},
			{"truncateTableErr", "occur an error after dropping table"},
		} {
			if failure.point == "truncateTableErr" && level != "partition" {
				continue
			}
			t.Run(level+"/"+failure.point, func(t *testing.T) {
				s.tk.MustExec("drop table if exists t")
				createSQL := "create table t(a int) affinity='table'"
				if level == "partition" {
					createSQL = "create table t(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)"
				}
				s.tk.MustExec(createSQL)
				s.tk.MustExec("insert into t values (1),(11)")
				before := s.tableInfo(t, "t")
				persistedBefore := s.persisted(t, before.ID)
				originalGroups := s.groupsOf(t, before)
				err := s.failAndCancel(t, failure.point, func(job *model.Job) bool {
					return job.Type == model.ActionTruncateTable && job.TableID == before.ID
				}, func() error { return s.tk.ExecToErr("truncate table t") })
				require.ErrorContains(t, err, failure.wantErr)
				require.Equal(t, persistedBefore, s.persisted(t, before.ID), "cancelled truncate must preserve table metadata")
				s.tk.MustQuery("select * from t order by a").Check(testkit.Rows("1", "11"))
				requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "cancelled truncate must keep the original groups")
				replacementGroups := s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange)
				require.Len(t, replacementGroups, len(originalGroups))
				for id := range replacementGroups {
					require.NotContains(t, originalGroups, id, "the failed attempt must create replacement groups")
				}
				requireAffinityGroupsWithLabelRules(t, s.cli, replacementGroups, false, "cancelled truncate must delete the replacement groups")

				s.tk.MustExec("truncate table t")
				s.tk.MustQuery("select * from t").Check(testkit.Rows())
				requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, s.tableInfo(t, "t")), true, "committed truncate must create the new groups")
				requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "committed truncate must keep the original groups until delete-range GC")
			})
		}
	}
}

func TestAffinityTruncateTablePartitionGrowth(t *testing.T) {
	jobVersion := model.GetJobVerInUse()
	t.Cleanup(func() { model.SetJobVerInUse(jobVersion) })
	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		for _, rollbackReservation := range []bool{false, true} {
			t.Run(fmt.Sprintf("version=%d/rollback_reservation=%v", version, rollbackReservation), func(t *testing.T) {
				model.SetJobVerInUse(version)
				s := newAffinityDDLTest(t)
				s.tk.MustExec("create table p(a int) partition by range(a) (partition p0 values less than (10))")
				s.tk.MustExec("insert into p values (1)")
				original := s.tableInfo(t, "p")
				readTable, resume := make(chan struct{}), make(chan struct{})
				var resumeOnce sync.Once
				release := func() { resumeOnce.Do(func() { close(resume) }) }
				var held, reservationFailed atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTruncateTableMaterializedViewConstraints", func(id int64) {
					if id == original.ID && held.CompareAndSwap(false, true) {
						close(readTable)
						<-resume
					}
				})
				var jobID, initialIDs atomic.Int64
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
					if job.Type == model.ActionTruncateTable && job.TableID == original.ID && jobID.CompareAndSwap(0, job.ID) {
						args, err := model.GetTruncateTableArgs(job)
						require.NoError(t, err)
						initialIDs.Store(int64(len(args.NewPartitionIDs)))
						s.cli.failAfterCreate.Store(!rollbackReservation)
					}
				})
				rolledBack, retry := make(chan struct{}), make(chan struct{})
				var retryOnce, pauseOnce sync.Once
				resumeRetry := func() { retryOnce.Do(func() { close(retry) }) }
				if rollbackReservation {
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
						if job.Type == model.ActionTruncateTable && job.TableID == original.ID && job.IsRunning() && reservationFailed.CompareAndSwap(false, true) {
							*err = context.DeadlineExceeded
						}
					})
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRefreshJob", func(job *model.Job) {
						if job.Type == model.ActionTruncateTable && job.TableID == original.ID && reservationFailed.Load() {
							pauseOnce.Do(func() { close(rolledBack); <-retry })
						}
					})
				}
				tk := testkit.NewTestKit(t, s.store)
				tk.MustExec("use test")
				done := make(chan struct{})
				var truncateErr error
				go func() {
					defer close(done)
					truncateErr = tk.ExecToErr("truncate table p")
				}()
				defer func() {
					release()
					resumeRetry()
					select {
					case <-done:
						return
					default:
					}
					cancelCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if id := jobID.Load(); id != 0 {
						jobErrs, err := ddl.CancelJobs(cancelCtx, s.tkCancel.Session(), []int64{id})
						if err == nil {
							err = jobErrs[0]
						}
						if err != nil {
							t.Logf("cancelling TRUNCATE job %d: %v", id, err)
						}
					}
					select {
					case <-done:
					case <-cancelCtx.Done():
						t.Error("TRUNCATE did not exit after releasing the hooks and attempting cancellation")
						// Stopping DDL joins the workers and cancels the submitting session's DDL wait.
						if err := s.dom.DDL().Stop(); err != nil {
							t.Errorf("stopping DDL: %v", err)
						}
						<-done
					}
				}()
				select {
				case <-readTable:
				case <-time.After(30 * time.Second):
					t.Error("TRUNCATE did not read the table")
					return
				}
				s.tk.MustExec("alter table p add partition (partition p1 values less than (20))")
				s.tk.MustExec("alter table p affinity='partition'")
				originalGroups := s.groupsOf(t, s.tableInfo(t, "p"))
				release()
				var unrelatedID int64
				if rollbackReservation {
					select {
					case <-rolledBack:
					case <-time.After(30 * time.Second):
						t.Error("ID reservation did not roll back")
						return
					}
					s.tk.MustExec("create table q(a int)")
					unrelatedID = s.tableInfo(t, "q").ID
					resumeRetry()
				}
				select {
				case <-done:
					if rollbackReservation {
						require.NoError(t, truncateErr)
					} else {
						require.ErrorContains(t, truncateErr, "injected response loss after affinity creation")
					}
				case <-time.After(30 * time.Second):
					t.Error("TRUNCATE did not finish")
					return
				}
				require.EqualValues(t, 1, initialIDs.Load())
				created := s.cli.lastCreatedGroups.Load().(map[string][]pdhttp.AffinityGroupKeyRange)
				require.Len(t, created, 2)
				after := s.tableInfo(t, "p")
				require.Len(t, after.Partition.Definitions, 2)
				if rollbackReservation {
					require.NotEqual(t, original.ID, after.ID)
					for _, partition := range after.Partition.Definitions {
						require.NotEqual(t, unrelatedID, partition.ID, "retry must not reuse IDs from the rolled-back reservation")
					}
					s.tk.MustQuery("select * from p").Check(testkit.Rows())
				} else {
					require.Equal(t, original.ID, after.ID)
					s.tk.MustQuery("select * from p").Check(testkit.Rows("1"))
				}
				requireAffinityGroupsWithLabelRules(t, s.cli, originalGroups, true, "old groups stay until delete-range GC")
				requireAffinityGroupsWithLabelRules(t, s.cli, created, rollbackReservation, "all replacement groups follow the DDL outcome")
			})
		}
	}
}

func (s *affinityDDLTest) captureCreateJob(t *testing.T, tp model.ActionType) func() []*model.TableInfo {
	t.Helper()
	var captured atomic.Pointer[model.Job]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.Type == tp && job.SchemaName == "test" && captured.Load() == nil {
			captured.Store(&model.Job{Type: tp, Version: job.Version, RawArgs: append([]byte(nil), job.RawArgs...)})
		}
	})
	return func() []*model.TableInfo {
		job := captured.Load()
		require.NotNil(t, job, "the create job must have run")
		if tp == model.ActionCreateTables {
			args, err := model.GetBatchCreateTableArgs(job)
			require.NoError(t, err)
			infos := make([]*model.TableInfo, 0, len(args.Tables))
			for _, a := range args.Tables {
				infos = append(infos, a.TableInfo)
			}
			return infos
		}
		args, err := model.GetCreateTableArgs(job)
		require.NoError(t, err)
		return []*model.TableInfo{args.TableInfo}
	}
}

// TestAffinityCancelledDDLGroupCleanup covers partial PD creation, a later
// step failure followed by cancellation, and cancellation within the step.
func TestAffinityCancelledDDLGroupCleanup(t *testing.T) {
	s := newAffinityDDLTest(t)
	const partitions = "partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)"
	withAffinity := func(info *model.TableInfo, level string) *model.TableInfo {
		info = info.Clone()
		info.Affinity = &model.TableAffinityInfo{Level: level}
		return info
	}
	failCreation := func(skip int64) {
		s.cli.partialCreatedIDs.Store([]string(nil))
		s.cli.partialCreateSkip.Store(skip)
		s.cli.partialCreateLimit.Store(1)
	}
	requirePartiallyCreated := func(t *testing.T, groups map[string][]pdhttp.AffinityGroupKeyRange) {
		require.Zero(t, s.cli.partialCreateLimit.Load(), "the partial creation failure must have been injected")
		committed := s.cli.partialCreatedIDs.Load().([]string)
		require.NotEmpty(t, committed)
		for _, id := range committed {
			require.Contains(t, groups, id)
		}
	}

	for _, tc := range []struct {
		level   string
		delayed bool
	}{
		{level: ast.TableAffinityLevelTable},
		{level: ast.TableAffinityLevelPartition},
		{level: ast.TableAffinityLevelPartition, delayed: true},
	} {
		t.Run(fmt.Sprintf("create/%s/delayed=%v", tc.level, tc.delayed), func(t *testing.T) {
			s.tk.MustExec("drop table if exists c")
			createSQL := fmt.Sprintf("create table c(a int) affinity='%s'", tc.level)
			if tc.level == ast.TableAffinityLevelPartition {
				createSQL += " " + partitions
			}
			createdTables := s.captureCreateJob(t, model.ActionCreateTable)
			run := func() error { return s.tk.ExecToErr(createSQL) }
			if tc.delayed {
				require.ErrorContains(t, s.failAndCancel(t, "beforeUpdateSchemaVersion", func(job *model.Job) bool {
					return job.Type == model.ActionCreateTable
				}, run), "injected schema version update failure")
			} else {
				failCreation(0)
				require.ErrorContains(t, run(), "injected affinity creation failure after 1 of")
			}
			groups := s.groupsOf(t, createdTables()[0])
			if tc.delayed {
				s.cli.requireEverCreated(t, groups)
			} else {
				requirePartiallyCreated(t, groups)
			}
			require.Nil(t, s.persisted(t, createdTables()[0].ID))
			require.ErrorContains(t, s.tk.ExecToErr("select * from c"), "doesn't exist")
			requireAffinityGroupsWithLabelRules(t, s.cli, groups, false, "cancelled CREATE must delete unused groups")
			if !tc.delayed {
				s.tk.MustExec(createSQL)
				checkAffinityGroupsInPD(t, s.dom, "test", "c", true)
			}
		})
	}

	s.tk.MustExec("create table src_t(a int) affinity='table'")
	s.tk.MustExec("create table src_p(a int) affinity='partition' " + partitions)
	for _, failure := range []string{"partial creation", "cancel after failure", "failing sequence"} {
		t.Run("batch/"+failure, func(t *testing.T) {
			s.tk.MustExec("drop table if exists b1, b2")
			infos := make([]*model.TableInfo, 0, 2)
			for _, names := range [][2]string{{"src_t", "b1"}, {"src_p", "b2"}} {
				info, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: ast.NewCIStr(names[1])}, s.tableInfo(t, names[0]), &ast.CreateTableStmt{})
				require.NoError(t, err)
				infos = append(infos, info)
			}
			if failure == "failing sequence" {
				s.tk.MustExec("create sequence s0")
				badSeq := s.tableInfo(t, "s0")
				badSeq.ID, badSeq.Name, badSeq.State = 0, ast.NewCIStr("s_bad"), model.StateDeleteOnly
				infos[1] = badSeq
			}
			createdTables := s.captureCreateJob(t, model.ActionCreateTables)
			run := func() error {
				// This API creates jobs without executing a SQL statement.
				s.tk.Session().SetValue(sessionctx.QueryString, "skip")
				return s.dom.DDLExecutor().BatchCreateTableWithInfo(s.tk.Session(), ast.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError))
			}
			var err error
			switch failure {
			case "partial creation":
				// b1 succeeds, then b2 commits one of its two groups and fails.
				failCreation(1)
				err = run()
				require.ErrorContains(t, err, "injected affinity creation failure after 1 of 2")
			case "cancel after failure":
				err = s.failAndCancel(t, "beforeUpdateSchemaVersion", func(job *model.Job) bool {
					return job.Type == model.ActionCreateTables
				}, run)
				require.ErrorContains(t, err, "injected schema version update failure")
			default:
				require.ErrorContains(t, run(), "sequence")
			}
			created := createdTables()
			require.Len(t, created, 2)
			for i, info := range created {
				if info.Affinity == nil {
					continue
				}
				groups := s.groupsOf(t, info)
				if failure == "partial creation" && i == 1 {
					requirePartiallyCreated(t, groups)
				} else {
					s.cli.requireEverCreated(t, groups)
				}
				require.Nil(t, s.persisted(t, info.ID))
				require.ErrorContains(t, s.tk.ExecToErr("select * from "+info.Name.L), "doesn't exist")
				requireAffinityGroupsWithLabelRules(t, s.cli, groups, false, "cancelled batch must delete groups of all its tables")
			}
			for _, name := range []string{"src_t", "src_p"} {
				requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, s.tableInfo(t, name)), true, "source tables must keep their groups")
			}
		})
	}

	for _, tc := range []struct {
		name     string
		oldLevel string
		newLevel string
	}{
		{name: "none to partition", newLevel: ast.TableAffinityLevelPartition},
		{name: "partition to none", oldLevel: ast.TableAffinityLevelPartition},
		{name: "table to partition", oldLevel: ast.TableAffinityLevelTable, newLevel: ast.TableAffinityLevelPartition},
		{name: "unchanged table", oldLevel: ast.TableAffinityLevelTable, newLevel: ast.TableAffinityLevelTable},
		{name: "unchanged partition", oldLevel: ast.TableAffinityLevelPartition, newLevel: ast.TableAffinityLevelPartition},
	} {
		for _, delayed := range []bool{false, true} {
			if (!delayed && tc.newLevel == "") || (delayed && tc.oldLevel == tc.newLevel) {
				continue
			}
			t.Run(fmt.Sprintf("alter/%s/delayed=%v", tc.name, delayed), func(t *testing.T) {
				s.tk.MustExec("drop table if exists a")
				createSQL := "create table a(a int) " + partitions
				if tc.newLevel == ast.TableAffinityLevelTable {
					createSQL = "create table a(a int)"
				}
				s.tk.MustExec(createSQL)
				before := s.tableInfo(t, "a")
				if tc.oldLevel != "" {
					// SQL rejects table affinity on a partitioned table; write the
					// old level directly so the level-switch cleanup is exercised.
					before = withAffinity(before, tc.oldLevel)
					ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
					require.NoError(t, kv.RunInNewTxn(ctx, s.store, true, func(_ context.Context, txn kv.Transaction) error {
						return meta.NewMutator(txn).UpdateTable(s.schemaID, before)
					}))
					require.NoError(t, affinity.CreateGroupsIfNotExists(context.Background(), s.groupsOf(t, before)))
				}
				before = s.persisted(t, before.ID)
				oldGroups := s.groupsOf(t, before)
				var newGroups map[string][]pdhttp.AffinityGroupKeyRange
				if tc.newLevel != "" {
					newGroups = s.groupsOf(t, withAffinity(before, tc.newLevel))
				}
				alterSQL := fmt.Sprintf("alter table a affinity='%s'", tc.newLevel)
				run := func() error { return s.tk.ExecToErr(alterSQL) }
				if delayed {
					err := s.failAndCancel(t, "beforeUpdateSchemaVersion", func(job *model.Job) bool {
						return job.Type == model.ActionAlterTableAffinity && job.TableID == before.ID
					}, run)
					require.ErrorContains(t, err, "injected schema version update failure")
					if newGroups != nil {
						s.cli.requireEverCreated(t, newGroups)
					}
				} else {
					failCreation(0)
					require.ErrorContains(t, run(), "injected affinity creation failure after 1 of")
					requirePartiallyCreated(t, newGroups)
				}
				require.Equal(t, before, s.persisted(t, before.ID), "cancelled ALTER must keep its metadata")
				if len(oldGroups) > 0 {
					requireAffinityGroupsWithLabelRules(t, s.cli, oldGroups, true, "cancelled ALTER must keep its original groups")
				}
				if newGroups != nil {
					requireAffinityGroupsWithLabelRules(t, s.cli, newGroups, tc.oldLevel == tc.newLevel, "cancelled ALTER must delete only groups of a new level")
				}
				if tc.oldLevel != tc.newLevel {
					s.tk.MustExec(alterSQL)
					if newGroups != nil {
						requireAffinityGroupsWithLabelRules(t, s.cli, newGroups, true, "committed ALTER must create the new groups")
					}
					if len(oldGroups) > 0 {
						requireAffinityGroupsWithLabelRules(t, s.cli, oldGroups, false, "committed ALTER must delete the old groups")
					}
				}
			})
		}
	}

	t.Run("create with foreign key keeps persisted groups", func(t *testing.T) {
		s.tk.MustExec("create table parent(a int primary key)")
		var cancelled atomic.Bool
		var tableID atomic.Int64
		cancelDone := make(chan error, 1)
		const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
		testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
			if job.Type == model.ActionCreateTable && job.TableName == "child" && job.SchemaState == model.StateDeleteOnly && cancelled.CompareAndSwap(false, true) {
				tableID.Store(job.TableID)
				errs, err := ddl.CancelJobs(context.Background(), s.tkCancel.Session(), []int64{job.ID})
				if err == nil && len(errs) > 0 {
					err = errs[0]
				}
				cancelDone <- err
			}
		})
		err := s.tk.ExecToErr("create table child(a int, foreign key(a) references parent(a)) affinity='table'")
		testfailpoint.Disable(t, beforeStep)
		require.ErrorContains(t, err, "Cancelled DDL job")
		require.True(t, cancelled.Load())
		require.NoError(t, <-cancelDone)
		info := s.persisted(t, tableID.Load())
		require.NotNil(t, info, "the first FK CREATE step has already persisted the table")
		require.Equal(t, model.StateDeleteOnly, info.State)
		groups := s.groupsOf(t, info)
		s.cli.requireEverCreated(t, groups)
		requireAffinityGroupsWithLabelRules(t, s.cli, groups, true, "cancelled FK CREATE must keep groups used by persisted metadata")
	})
}

func TestAffinityTruncatePartitionFailure(t *testing.T) {
	s := newAffinityDDLTest(t)
	store, dom, cli, tk := s.store, s.dom, s.cli, s.tk
	tk.MustExec("create table p(a int, b int, unique key idx(b) global) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tk.MustExec("insert into p values (1,1),(2,2),(11,11),(12,12)")
	before, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("p"))
	require.NoError(t, err)
	beforeMeta := before.Meta().Clone()
	cli.failCreate.Store(true)
	require.ErrorContains(t, tk.ExecToErr("alter table p truncate partition p0"), "injected affinity creation failure")
	cli.failCreate.Store(false)
	after, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("p"))
	require.NoError(t, err)
	require.Equal(t, beforeMeta, after.Meta().Clone(), "failed affinity creation must not publish new partition IDs or DDL state")
	tk.MustQuery("select * from p order by a").Check(testkit.Rows("1 1", "2 2", "11 11", "12 12"))
	tk.MustQuery("select * from p use index(idx) order by a").Check(testkit.Rows("1 1", "2 2", "11 11", "12 12"))
	tk.MustExec("admin check table p")
	checkAffinityGroupsInPD(t, dom, "test", "p", true)

	const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	tk.MustExec("alter table p truncate partition p0")
	require.Equal(t, int64(4), cli.createFailures.Load(), "only the exhausted attempts before replacement failed")
	after, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("p"))
	require.NoError(t, err)
	require.NotEqual(t, beforeMeta.Partition.Definitions[0].ID, after.Meta().Partition.Definitions[0].ID)
	require.Equal(t, beforeMeta.Partition.Definitions[1].ID, after.Meta().Partition.Definitions[1].ID)
	require.Equal(t, model.StateNone, after.Meta().Partition.DDLState)
	require.Empty(t, after.Meta().Partition.DroppingDefinitions)
	tk.MustQuery("select * from p order by a").Check(testkit.Rows("11 11", "12 12"))
	tk.MustExec("admin check table p")
	checkAffinityGroupsInPD(t, dom, "test", "p", true)
	oldID := ddl.GetPartitionAffinityGroupID(store.GetCodec(), beforeMeta.ID, beforeMeta.Partition.Definitions[0].ID)
	groups, err := affinity.GetGroups(context.Background(), []string{oldID})
	require.NoError(t, err)
	require.Contains(t, groups, oldID, "old partition affinity group must stay until delete-range GC")
	require.Eventually(t, func() bool {
		rows := tk.MustQuery(fmt.Sprintf("select count(*) from (select end_key from mysql.gc_delete_range union all select end_key from mysql.gc_delete_range_done) ranges_to_delete where end_key='%x'", []byte(tablecodec.EncodeTablePrefix(beforeMeta.Partition.Definitions[0].ID+1)))).Rows()
		return rows[0][0] == "1"
	}, 5*time.Second, 10*time.Millisecond)
	for _, scenario := range []string{"delete succeeds", "delete fails", "metadata not committed"} {
		t.Run(scenario, func(t *testing.T) {
			tk.MustExec("drop table if exists pc")
			tk.MustExec("create table pc(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
			tk.MustExec("insert into pc values (1),(11)")
			beforeMeta := s.tableInfo(t, "pc")
			persistedBefore := s.persisted(t, beforeMeta.ID)
			cli.failDelete.Store(scenario == "delete fails")
			t.Cleanup(func() { cli.failDelete.Store(false) })
			var cancelOnce atomic.Bool
			cancelDone := make(chan error, 1)
			var replacementID atomic.Int64
			const updateHook = "github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr"
			if scenario == "metadata not committed" {
				// Fail the first step after PD has created the replacement groups,
				// but before the replacement IDs reach persistent metadata.
				testfailpoint.Enable(t, updateHook, "return(1)")
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
					if job.TableID == beforeMeta.ID && job.SchemaState == model.StateWriteOnly {
						testfailpoint.Disable(t, updateHook)
					}
				})
			}
			testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
				readyToCancel := job.SchemaState == model.StateWriteOnly
				if scenario == "metadata not committed" {
					// Restoration keeps SchemaState at StatePublic after the failed step resets.
					readyToCancel = job.SchemaState == model.StatePublic && job.ErrorCount > 0
				}
				if job.TableID == beforeMeta.ID && job.Type == model.ActionTruncateTablePartition && readyToCancel && cancelOnce.CompareAndSwap(false, true) {
					args, err := model.GetTruncateTableArgs(job)
					if err != nil {
						cancelDone <- err
						return
					}
					replacementID.Store(args.NewPartitionIDs[0])
					persisted, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(s.schemaID, beforeMeta.ID)
					if err != nil {
						cancelDone <- err
						return
					}
					if wantEmpty := scenario == "metadata not committed"; wantEmpty != (len(persisted.Partition.NewPartitionIDs) == 0) {
						cancelDone <- fmt.Errorf("unexpected persisted replacement partition state")
						return
					}
					errs, cancelErr := ddl.CancelJobs(context.Background(), s.tkCancel.Session(), []int64{job.ID})
					if len(errs) > 0 && errs[0] != nil {
						cancelDone <- errs[0]
						return
					}
					cancelDone <- cancelErr
				}
			})
			require.Error(t, tk.ExecToErr("alter table pc truncate partition p0"))
			select {
			case cancelErr := <-cancelDone:
				require.NoError(t, cancelErr)
			default:
				require.FailNow(t, "expected partition truncate cancellation")
			}
			require.True(t, cancelOnce.Load())
			require.NotZero(t, replacementID.Load())
			var afterCancel table.Table
			require.Eventually(t, func() bool {
				afterCancel, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("pc"))
				return err == nil && afterCancel.Meta().Partition.DDLState == model.StateNone
			}, 5*time.Second, 10*time.Millisecond)
			persisted, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(s.schemaID, beforeMeta.ID)
			require.NoError(t, err)
			require.Equal(t, persistedBefore.Partition, persisted.Partition)
			require.Equal(t, beforeMeta.Partition.Definitions, afterCancel.Meta().Partition.Definitions)
			require.Empty(t, afterCancel.Meta().Partition.NewPartitionIDs)
			require.Equal(t, model.ActionNone, afterCancel.Meta().Partition.DDLAction)
			require.False(t, cli.nilDeleteContext.Load())
			tk.MustQuery("select * from pc order by a").Check(testkit.Rows("1", "11"))
			checkAffinityGroupsInPD(t, dom, "test", "pc", true)
			newGroupID := ddl.GetPartitionAffinityGroupID(store.GetCodec(), beforeMeta.ID, replacementID.Load())
			groups, err := affinity.GetGroups(context.Background(), []string{newGroupID})
			require.NoError(t, err)
			if scenario == "delete fails" {
				require.Contains(t, groups, newGroupID, "failed cleanup must not prevent metadata rollback")
			} else {
				require.Empty(t, groups, "successful rollback must remove replacement groups")
			}
		})
	}
}

func TestAffinityTruncatePartitionPreparation(t *testing.T) {
	originalVersion := model.GetJobVerInUse()
	t.Cleanup(func() { model.SetJobVerInUse(originalVersion) })
	const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		for _, scenario := range []string{"prepared", "legacy write only", "legacy finalization"} {
			t.Run(fmt.Sprintf("v%d/%s", version, scenario), func(t *testing.T) {
				s := newAffinityDDLTest(t)
				model.SetJobVerInUse(version)
				s.tk.MustExec("create table p(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
				s.tk.MustExec("insert into p values (1),(11)")
				before := s.persisted(t, s.tableInfo(t, "p").ID)
				untouchedID := ddl.GetPartitionAffinityGroupID(s.store.GetCodec(), before.ID, before.Partition.Definitions[1].ID)
				if scenario == "prepared" {
					// Groups can be missing when the table was created before PD supported affinity.
					require.NoError(t, s.cli.BatchDeleteAffinityGroups(context.Background(), []string{untouchedID}, true))
					// Both groups fit below the injection limit, so the partial path succeeds.
					s.cli.partialCreateLimit.Store(3)
				}
				const retryWait = 60 * time.Millisecond
				if scenario == "legacy finalization" {
					errorLimit := vardef.GetDDLErrorCountLimit()
					t.Cleanup(func() { vardef.SetDDLErrorCountLimit(errorLimit) })
					s.tk.MustExec("set global tidb_ddl_error_count_limit = 3")
					ddl.SetWaitTimeWhenErrorOccurred(retryWait)
				}
				var finalAttemptsMu sync.Mutex
				var finalAttempts []time.Time
				var injected atomic.Bool
				var rollbackArgs atomic.Pointer[model.TruncateTableArgs]
				var originalArgs atomic.Pointer[model.TruncateTableArgs]
				var jobID atomic.Int64
				testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
					if job.Type != model.ActionTruncateTablePartition {
						return
					}
					if job.IsRollingback() {
						args, err := model.GetTruncateTableArgs(job)
						if err != nil {
							t.Error(err)
							return
						}
						rollbackArgs.Store(args)
						return
					}
					state := model.StateDeleteReorganization
					if scenario == "legacy write only" {
						state = model.StateWriteOnly
					}
					if job.SchemaState != state {
						return
					}
					if scenario == "legacy finalization" {
						finalAttemptsMu.Lock()
						finalAttempts = append(finalAttempts, time.Now())
						finalAttemptsMu.Unlock()
					}
					if !injected.CompareAndSwap(false, true) {
						return
					}
					jobID.Store(job.ID)
					if scenario != "prepared" {
						args, err := model.GetTruncateTableArgs(job)
						if err != nil {
							t.Error(err)
							return
						}
						// Re-encode the job with only the fields written by older owners.
						legacyArgs := &model.TruncateTableArgs{
							OldPartitionIDs: args.OldPartitionIDs,
							NewPartitionIDs: args.NewPartitionIDs,
						}
						originalArgs.Store(legacyArgs)
						job.FillArgs(legacyArgs)
						if _, err := job.Encode(true); err != nil {
							t.Error(err)
							return
						}
						if scenario == "legacy finalization" {
							replacementID := ddl.GetPartitionAffinityGroupID(
								s.store.GetCodec(),
								before.ID,
								legacyArgs.NewPartitionIDs[0],
							)
							// Simulate missing groups on an owner upgrade.
							err = s.cli.BatchDeleteAffinityGroups(
								context.Background(),
								[]string{replacementID, untouchedID},
								true,
							)
							if err != nil {
								t.Error(err)
								return
							}
						}
					}
					if scenario == "legacy finalization" {
						s.cli.notFoundCreates.Store(5)
					} else {
						s.cli.notFoundCreates.Store(1)
					}
				})
				// The label matches the error injected by notFoundCreates.
				retryableErrors := metrics.RetryableErrorCount.WithLabelValues("request pd http api failed with status: '404 Not Found', body: 'unsupported affinity POST'")
				retryableBefore := promtestutil.ToFloat64(retryableErrors)
				err := s.tk.ExecToErr("alter table p truncate partition p0")
				require.True(t, injected.Load())
				after := s.persisted(t, before.ID)
				if scenario == "legacy write only" {
					require.ErrorContains(t, err, "unsupported affinity POST")
					require.Equal(t, before.Partition, after.Partition)
					require.NotNil(t, rollbackArgs.Load())
					require.Equal(t, originalArgs.Load(), rollbackArgs.Load())
					history, err := ddl.GetHistoryJobByID(s.tk.Session(), jobID.Load())
					require.NoError(t, err)
					require.Equal(t, model.JobStateCancelled, history.State)
					require.ErrorContains(t, history.Error, "unsupported affinity POST")
					s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("1", "11"))
				} else {
					require.NoError(t, err)
					require.NotEqual(t, before.Partition.Definitions[0].ID, after.Partition.Definitions[0].ID)
					require.Equal(t, before.Partition.Definitions[1].ID, after.Partition.Definitions[1].ID)
					if scenario == "prepared" {
						require.EqualValues(t, 1, s.cli.notFoundCreates.Load(), "finalization must not send a create request")
					} else {
						require.Zero(t, s.cli.notFoundCreates.Load(), "legacy finalization must retry a failed create")
						finalAttemptsMu.Lock()
						times := slices.Clone(finalAttempts)
						finalAttemptsMu.Unlock()
						require.Len(t, times, 6)
						// Only failures that isRetryableJobError still accepts are counted, which is the first one with this limit.
						require.EqualValues(t, 1, promtestutil.ToFloat64(retryableErrors)-retryableBefore)
						for i := 1; i < len(times); i++ {
							require.GreaterOrEqual(t, times[i].Sub(times[i-1]), retryWait,
								"legacy finalization keeps backing off beyond the DDL error limit")
						}
						replacementID := ddl.GetPartitionAffinityGroupID(s.store.GetCodec(), before.ID, after.Partition.Definitions[0].ID)
						created := s.cli.lastCreatedGroups.Load()
						require.Contains(t, created, replacementID)
						require.Contains(t, created, untouchedID)
					}
					requireAffinityGroupsWithLabelRules(t, s.cli, s.groupsOf(t, after), true, "all current partition groups must exist")
					s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("11"))
				}
				s.tk.MustExec("admin check table p")
			})
		}
	}
}

func (mockCodec) GetKeyspaceMeta() *keyspacepb.KeyspaceMeta {
	return nil
}

func (mockCodec) EncodeRegionRange(start, end []byte) ([]byte, []byte) {
	return append([]byte("k:"), start...), append([]byte("k:"), end...)
}

func TestAffinityBuildGroupDefinitionsTable(t *testing.T) {
	tbl := &model.TableInfo{
		ID:       123,
		Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable},
	}

	groups, err := ddl.BuildAffinityGroupDefinitionsForTest(&mockCodec{}, tbl, nil)
	require.NoError(t, err)
	require.Len(t, groups, 1)

	ranges := groups[ddl.GetTableAffinityGroupID(&mockCodec{}, 123)]
	require.Len(t, ranges, 1)
	require.Equal(t, pdhttp.AffinityGroupKeyRange{
		StartKey: append([]byte("k:"), tablecodec.EncodeTablePrefix(123)...),
		EndKey:   append([]byte("k:"), tablecodec.EncodeTablePrefix(124)...),
	}, ranges[0])
}

func TestAffinityGroupIDIncludesKeyspaceInNextGen(t *testing.T) {
	codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
	})
	require.NoError(t, err)
	otherCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 43},
	})
	require.NoError(t, err)

	tableID := int64(123)
	partitionID := int64(456)
	tableGroupID := ddl.GetTableAffinityGroupID(codec, tableID)
	partitionGroupID := ddl.GetPartitionAffinityGroupID(codec, tableID, partitionID)
	if kerneltype.IsNextGen() {
		require.Equal(t, "_tidb_ks42_t_123", tableGroupID)
		require.Equal(t, "_tidb_ks42_pt_123_p456", partitionGroupID)
		require.NotEqual(t, tableGroupID, ddl.GetTableAffinityGroupID(otherCodec, tableID))
		require.NotEqual(t, partitionGroupID, ddl.GetPartitionAffinityGroupID(otherCodec, tableID, partitionID))

		// PD limits group IDs to 64 characters from this charset. Check the
		// longest format with the maximum keyspace, table, and partition IDs.
		maxCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 16777215},
		})
		require.NoError(t, err)
		const maxID int64 = 1<<63 - 1
		maxGroupID := ddl.GetPartitionAffinityGroupID(maxCodec, maxID, maxID)
		require.Equal(t, "_tidb_ks16777215_pt_9223372036854775807_p9223372036854775807", maxGroupID)
		require.Len(t, maxGroupID, 60)
		require.Regexp(t, `^[-A-Za-z0-9_]{1,64}$`, maxGroupID)
	} else {
		require.Equal(t, "_tidb_t_123", tableGroupID)
		require.Equal(t, "_tidb_pt_123_p456", partitionGroupID)
	}

	// Check the ID and encoded range together using real codecs for two keyspaces.
	for _, targetCodec := range []tikv.Codec{codec, otherCodec} {
		wrongCodec := codec
		if targetCodec.GetKeyspaceID() == codec.GetKeyspaceID() {
			wrongCodec = otherCodec
		}
		for _, tbl := range []*model.TableInfo{
			{ID: tableID, Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}},
			{
				ID:       tableID,
				Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition},
				Partition: &model.PartitionInfo{
					Enable:      true,
					Definitions: []model.PartitionDefinition{{ID: partitionID}},
				},
			},
		} {
			prefix := "_tidb_"
			if kerneltype.IsNextGen() {
				prefix = fmt.Sprintf("_tidb_ks%d_", targetCodec.GetKeyspaceID())
			}
			expectedID := prefix + "t_123"
			physicalID := tableID
			if tbl.Partition != nil {
				expectedID = prefix + "pt_123_p456"
				physicalID = partitionID
			}
			groups, err := ddl.BuildAffinityGroupDefinitionsForTest(targetCodec, tbl, nil)
			require.NoError(t, err)
			require.Len(t, groups, 1)
			require.Contains(t, groups, expectedID)
			require.Len(t, groups[expectedID], 1)
			keyRange := groups[expectedID][0]
			start, end, err := targetCodec.DecodeRegionRange(keyRange.StartKey, keyRange.EndKey)
			require.NoError(t, err)
			require.Equal(t, tablecodec.EncodeTablePrefix(physicalID), kv.Key(start))
			require.Equal(t, tablecodec.EncodeTablePrefix(physicalID+1), kv.Key(end))
			_, _, err = wrongCodec.DecodeRegionRange(keyRange.StartKey, keyRange.EndKey)
			require.Error(t, err, "the range must not belong to the other keyspace")
		}
	}
}

func TestAffinityBuildGroupDefinitionsPartition(t *testing.T) {
	tbl := &model.TableInfo{
		ID:       50,
		Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition},
		Partition: &model.PartitionInfo{
			Enable: true,
			Definitions: []model.PartitionDefinition{
				{ID: 1},
				{ID: 3},
			},
		},
	}

	groups, err := ddl.BuildAffinityGroupDefinitionsForTest(&mockCodec{}, tbl, nil)
	require.NoError(t, err)
	require.Len(t, groups, 2)

	require.Equal(t, []pdhttp.AffinityGroupKeyRange{{
		StartKey: append([]byte("k:"), tablecodec.EncodeTablePrefix(1)...),
		EndKey:   append([]byte("k:"), tablecodec.EncodeTablePrefix(2)...),
	}}, groups[ddl.GetPartitionAffinityGroupID(&mockCodec{}, 50, 1)])
	require.Equal(t, []pdhttp.AffinityGroupKeyRange{{
		StartKey: append([]byte("k:"), tablecodec.EncodeTablePrefix(3)...),
		EndKey:   append([]byte("k:"), tablecodec.EncodeTablePrefix(4)...),
	}}, groups[ddl.GetPartitionAffinityGroupID(&mockCodec{}, 50, 3)])
}

func TestAffinityBuildGroupDefinitionsPartitionMissing(t *testing.T) {
	tbl := &model.TableInfo{
		ID:       1,
		Affinity: &model.TableAffinityInfo{Level: ast.TableAffinityLevelPartition},
	}

	_, err := ddl.BuildAffinityGroupDefinitionsForTest(nil, tbl, nil)
	require.Error(t, err)
}

// PD interaction tests

type affinityGroupCheck struct {
	codec        tikv.Codec
	tableID      int64
	partitionIDs []int64
	shouldExist  bool
	rangeCount   int
	comment      string
}

func (c *affinityGroupCheck) check(t *testing.T) {
	ctx := context.Background()

	// Collect all group IDs to check
	var groupIDs []string
	if len(c.partitionIDs) == 0 {
		// Non-partitioned table
		groupIDs = []string{ddl.GetTableAffinityGroupID(c.codec, c.tableID)}
	} else {
		// Partitioned table
		for _, partID := range c.partitionIDs {
			groupIDs = append(groupIDs, ddl.GetPartitionAffinityGroupID(c.codec, c.tableID, partID))
		}
	}

	// Get affinity groups from PD
	groups, err := affinity.GetGroups(ctx, groupIDs)
	require.NoError(t, err, c.comment)

	if c.shouldExist {
		require.Equal(t, len(groupIDs), len(groups), c.comment)
		for _, id := range groupIDs {
			group, ok := groups[id]
			require.True(t, ok, "group %s should exist, comment: %s", id, c.comment)
			require.NotNil(t, group, c.comment)
			require.Equal(t, id, group.ID, c.comment)
			if c.rangeCount > 0 {
				require.Equal(t, c.rangeCount, group.RangeCount, c.comment)
			}
		}
	} else {
		require.Empty(t, groups, "groups should not exist, comment: %s", c.comment)
	}
}

func checkAffinityGroupsInPD(t *testing.T, do *domain.Domain, dbName, tbName string, shouldExist bool) {
	tblInfo, err := do.InfoSchema().TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr(tbName))
	require.NoError(t, err)

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, do.Store(), false, func(ctx context.Context, txn kv.Transaction) error {
		_ = meta.NewMutator(txn)

		check := &affinityGroupCheck{
			codec:       do.Store().GetCodec(),
			tableID:     tblInfo.Meta().ID,
			shouldExist: shouldExist,
			rangeCount:  1,
			comment:     fmt.Sprintf("table: %s.%s", dbName, tbName),
		}

		if tblInfo.Meta().Partition != nil {
			check.partitionIDs = make([]int64, 0, len(tblInfo.Meta().Partition.Definitions))
			for _, def := range tblInfo.Meta().Partition.Definitions {
				check.partitionIDs = append(check.partitionIDs, def.ID)
			}
		}

		check.check(t)
		return nil
	}))
}

func TestAffinityPDInteraction(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom := testkit.CreateMockStoreAndDomain(t)
	cli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk := testkit.NewTestKit(t, store)
	safePoint := time.Now().Add(-48 * time.Hour).Format("20060102-15:04:05 -0700 MST")
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_enable', 'true', '') on duplicate key update variable_value = values(variable_value)")
	tk.MustExec("use test")
	dropTable := func() {
		tk.MustExec("drop table if exists t1, t2, t3, tp1, tp2, tp3")
	}
	dropTable()
	defer dropTable()

	// Test 1: Create table with affinity='table'
	tk.MustExec("create table t1(a int) affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "test", "t1", true)

	// Test 2: Create partitioned table with affinity='partition'
	tk.MustExec("create table tp1(a int) affinity = 'partition' partition by hash(a) partitions 4")
	checkAffinityGroupsInPD(t, dom, "test", "tp1", true)

	// Test 3: Alter table to remove affinity
	tk.MustExec("alter table t1 affinity = ''")
	if !cli.deleteHasDeadline.Load() {
		t.Error("post-commit ALTER cleanup must have a deadline")
	}
	checkAffinityGroupsInPD(t, dom, "test", "t1", false)

	// A group without any remaining key ranges is not valid.
	t.Run("alter rejects group with zero ranges", func(t *testing.T) {
		ctx := context.Background()
		tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t1"))
		require.NoError(t, err)
		id := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
		require.NoError(t, cli.manager.CreateAffinityGroupsIfNotExists(ctx, map[string][]pdhttp.AffinityGroupKeyRange{id: nil}))
		cli.labelRules.Store(id, []pdhttp.AffinityGroupKeyRange(nil))
		t.Cleanup(func() {
			require.NoError(t, cli.BatchDeleteAffinityGroups(ctx, []string{id}, true))
		})

		require.ErrorContains(t, tk.ExecToErr("alter table t1 affinity = 'table'"), "PD returned no valid affinity group state")
		tbl, err = dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t1"))
		require.NoError(t, err)
		require.Nil(t, tbl.Meta().Affinity, "failed ALTER must not publish affinity")
	})

	// Test 4: Alter table to add affinity back
	tk.MustExec("alter table t1 affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "test", "t1", true)

	// Test 5: Drop table defers affinity group cleanup to GC.
	t1Info, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	t1ID := t1Info.Meta().ID
	t1GroupID := ddl.GetTableAffinityGroupID(dom.Store().GetCodec(), t1ID)

	tk.MustExec("drop table t1")
	ctx := context.Background()
	groups, err := affinity.GetGroups(ctx, []string{t1GroupID})
	require.NoError(t, err)
	require.Contains(t, groups, t1GroupID, "affinity groups should remain until GC after dropping table")
	dropJob := latestHistoryJobByType(t, tk, model.ActionDropTable)
	resolvedDrop, err := ddl.ResolveRetiredAffinityGroupIDs(ctx, dom.Store().GetCodec(), dropJob)
	require.NoError(t, err)
	require.Equal(t, []string{t1GroupID}, resolvedDrop)

	// Recovering the table within the GC window keeps its original affinity group intact.
	tk.MustExec("recover table t1")
	checkAffinityGroupsInPD(t, dom, "test", "t1", true)

	// Test 6: TRUNCATE TABLE creates new affinity group and defers deleting old group to GC.
	tk.MustExec("create table t2(a int) affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "test", "t2", true)

	t2Info, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	oldTableID := t2Info.Meta().ID
	oldTableGroupID := ddl.GetTableAffinityGroupID(dom.Store().GetCodec(), oldTableID)

	tk.MustExec("truncate table t2")
	checkAffinityGroupsInPD(t, dom, "test", "t2", true)
	groups, err = affinity.GetGroups(ctx, []string{oldTableGroupID})
	require.NoError(t, err)
	require.Contains(t, groups, oldTableGroupID, "old table's affinity groups should remain until GC after truncate")
	truncJob := latestHistoryJobByType(t, tk, model.ActionTruncateTable)
	resolvedTrunc, err := ddl.ResolveRetiredAffinityGroupIDs(ctx, dom.Store().GetCodec(), truncJob)
	require.NoError(t, err)
	require.Equal(t, []string{oldTableGroupID}, resolvedTrunc)

	// Test 7: TRUNCATE PARTITION creates new partition group and defers deleting old group to GC.
	tk.MustExec("create table tp2(a int) affinity = 'partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))")
	checkAffinityGroupsInPD(t, dom, "test", "tp2", true)

	tblInfo, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp2"))
	require.NoError(t, err)
	oldPartitionID := tblInfo.Meta().Partition.Definitions[0].ID
	oldPartGroupID := ddl.GetPartitionAffinityGroupID(dom.Store().GetCodec(), tblInfo.Meta().ID, oldPartitionID)

	tk.MustExec("alter table tp2 truncate partition p0")
	checkAffinityGroupsInPD(t, dom, "test", "tp2", true)
	groups, err = affinity.GetGroups(ctx, []string{oldPartGroupID})
	require.NoError(t, err)
	require.Contains(t, groups, oldPartGroupID, "old partition's affinity group should remain until GC after truncate partition")
	truncPartJob := latestHistoryJobByType(t, tk, model.ActionTruncateTablePartition)
	resolvedTruncPart, err := ddl.ResolveRetiredAffinityGroupIDs(ctx, dom.Store().GetCodec(), truncPartJob)
	require.NoError(t, err)
	require.Equal(t, []string{oldPartGroupID}, resolvedTruncPart)

	// Test 8: ALTER TABLE AFFINITY idempotency - partition -> partition
	tk.MustExec("create table tp3(a int) affinity = 'partition' partition by hash(a) partitions 3")
	checkAffinityGroupsInPD(t, dom, "test", "tp3", true)
	// Set affinity to partition again (idempotent operation)
	tk.MustExec("alter table tp3 affinity = 'partition'")
	checkAffinityGroupsInPD(t, dom, "test", "tp3", true)

	// Test 9: ALTER TABLE AFFINITY idempotency - table -> table
	tk.MustExec("create table t3(a int) affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "test", "t3", true)
	// Set affinity to table again (idempotent operation)
	tk.MustExec("alter table t3 affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "test", "t3", true)
}

func TestAffinityDropDatabase(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	safePoint := time.Now().Add(-48 * time.Hour).Format("20060102-15:04:05 -0700 MST")
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_enable', 'true', '') on duplicate key update variable_value = values(variable_value)")

	tk.MustExec("drop database if exists test_affinity_db")
	tk.MustExec("create database test_affinity_db")
	tk.MustExec("use test_affinity_db")

	// Create multiple tables with affinity
	tk.MustExec("create table t1(a int) affinity = 'table'")
	tk.MustExec("create table t2(a int) affinity = 'table'")
	tk.MustExec("create table tp1(a int) affinity = 'partition' partition by hash(a) partitions 2")

	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "t1", true)
	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "t2", true)
	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "tp1", true)

	// Get table IDs before dropping database
	t1Info, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test_affinity_db"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	t2Info, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test_affinity_db"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tp1Info, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test_affinity_db"), ast.NewCIStr("tp1"))
	require.NoError(t, err)

	// Drop database defers affinity group cleanup to GC and records HasAffinityTables.
	tk.MustExec("drop database test_affinity_db")

	ctx := context.Background()
	groupIDs := make([]string, 0, 2+len(tp1Info.Meta().Partition.Definitions))
	codec := dom.Store().GetCodec()
	groupIDs = append(groupIDs, ddl.GetTableAffinityGroupID(codec, t1Info.Meta().ID))
	groupIDs = append(groupIDs, ddl.GetTableAffinityGroupID(codec, t2Info.Meta().ID))
	for _, def := range tp1Info.Meta().Partition.Definitions {
		groupIDs = append(groupIDs, ddl.GetPartitionAffinityGroupID(codec, tp1Info.Meta().ID, def.ID))
	}
	slices.Sort(groupIDs)

	groups, err := affinity.GetGroups(ctx, groupIDs)
	require.NoError(t, err)
	require.Len(t, groups, len(groupIDs), "all affinity groups should remain until GC after dropping database")

	dropDBJob := latestHistoryJobByType(t, tk, model.ActionDropSchema)
	dropDBArgs, err := model.GetFinishedDropSchemaArgs(dropDBJob)
	require.NoError(t, err)
	require.NotEmpty(t, dropDBArgs.AllDroppedTableIDs)
	require.NotNil(t, dropDBArgs.HasAffinityTables)
	require.True(t, *dropDBArgs.HasAffinityTables)
	resolvedDropDB, err := ddl.ResolveRetiredAffinityGroupIDs(ctx, codec, dropDBJob)
	require.NoError(t, err)
	require.Equal(t, groupIDs, resolvedDropDB)

	// Recovering the database within the GC window keeps all original affinity groups intact.
	tk.MustExec("flashback database test_affinity_db")
	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "t1", true)
	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "t2", true)
	checkAffinityGroupsInPD(t, dom, "test_affinity_db", "tp1", true)
}

func latestHistoryJobByType(t *testing.T, tk *testkit.TestKit, action model.ActionType) *model.Job {
	t.Helper()
	rows := tk.MustQuery("select job_meta from mysql.tidb_ddl_history order by job_id desc limit 20").Rows()
	for _, row := range rows {
		var job model.Job
		require.NoError(t, job.Decode([]byte(row[0].(string))))
		if job.Type == action {
			return &job
		}
	}
	require.FailNowf(t, "history job not found", "action=%s", action)
	return nil
}

// affinityPolicies returns the balance policy of each group in PD, or
// "missing" for a group that PD does not have.
func affinityPolicies(t *testing.T, ids []string) []string {
	groups, err := affinity.GetGroups(context.Background(), ids)
	require.NoError(t, err)
	policies := make([]string, 0, len(ids))
	for _, id := range ids {
		if group, ok := groups[id]; ok {
			policies = append(policies, group.BalancePolicy)
		} else {
			policies = append(policies, "missing")
		}
	}
	return policies
}

// affinityGroupIDsOf returns the affinity group IDs of a table, in the order of its partitions.
func affinityGroupIDsOf(t *testing.T, dom *domain.Domain, name string) []string {
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
	require.NoError(t, err)
	codec := dom.Store().GetCodec()
	pi := tbl.Meta().GetPartitionInfo()
	if pi == nil {
		return []string{ddl.GetTableAffinityGroupID(codec, tbl.Meta().ID)}
	}
	ids := make([]string, 0, len(pi.Definitions))
	for _, def := range pi.Definitions {
		ids = append(ids, ddl.GetPartitionAffinityGroupID(codec, tbl.Meta().ID, def.ID))
	}
	return ids
}

func TestAffinityPolicyTransientError(t *testing.T) {
	s := newAffinityDDLTest(t)
	s.tk.MustExec("create table t(a int) affinity='partition' partition by hash(a) partitions 2")
	s.cli.failPolicy.Store(true)
	var failedState atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAlterTableAffinityPolicy && s.cli.failPolicy.Swap(false) {
			failedState.Store(int64(job.State))
		}
	})
	err := s.tk.ExecToErr("alter table t affinity_policy='fixed'")
	require.Equal(t, int64(model.JobStateRunning), failedState.Load())
	require.NoError(t, err)
	// Four HTTP failures exhaust the manager retries; the next worker attempt succeeds.
	require.EqualValues(t, 5, s.cli.policyCalls.Load())
	require.Equal(t, []string{"fixed", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, s.dom, "t")))
	require.Equal(t, "synced", s.tk.MustQuery("admin show ddl jobs 1").Rows()[0][11])
}

func TestAffinityPolicyPartialCommitOnCancellation(t *testing.T) {
	s := newAffinityDDLTest(t)
	s.tk.MustExec("create table t(a int) affinity='partition' partition by hash(a) partitions 2")
	errorLimit := vardef.GetDDLErrorCountLimit()
	t.Cleanup(func() { vardef.SetDDLErrorCountLimit(errorLimit) })
	s.tk.MustExec("set global tidb_ddl_error_count_limit = 1")
	s.cli.policyChunkSize.Store(1)
	s.cli.failPolicy.Store(true)

	const alter = "alter table t affinity_policy='fixed'"
	const show = "show affinity where Table_name = 't'"
	require.Error(t, s.tk.ExecToErr(alter))
	job := s.tk.MustQuery("admin show ddl jobs 1").Rows()[0]
	require.Equal(t, "alter table affinity policy", job[3])
	require.Equal(t, "cancelled", job[11])
	// Two DDL attempts exhaust four PD requests each before cancellation.
	require.EqualValues(t, 8, s.cli.policyCalls.Load())

	// Cancellation preserves policies in the committed PD chunk. Repeating the
	// same ALTER TABLE ... AFFINITY_POLICY converges all partitions idempotently.
	policies := []string{"fixed", "auto"}
	ids := affinityGroupIDsOf(t, s.dom, "t")
	if ids[0] > ids[1] { // The DDL sends group IDs to PD in sorted order.
		policies[0], policies[1] = policies[1], policies[0]
	}
	rows := s.tk.MustQuery(show).Sort().Rows()
	require.Len(t, rows, 2)
	require.Equal(t, []any{"p0", "p1"}, []any{rows[0][2], rows[1][2]})
	require.Equal(t, []any{policies[0], policies[1]}, []any{rows[0][8], rows[1][8]})

	s.cli.failPolicy.Store(false)
	s.tk.MustExec(alter)
	rows = s.tk.MustQuery(show).Sort().Rows()
	require.Len(t, rows, 2)
	require.Equal(t, []any{"fixed", "fixed"}, []any{rows[0][8], rows[1][8]})
}

func TestAffinityReenableResetsPolicyAfterDeleteFailure(t *testing.T) {
	s := newAffinityDDLTest(t)
	s.tk.MustExec("create table t(a int) affinity='table'")
	s.tk.MustExec("alter table t affinity_policy='fixed'")
	ids := affinityGroupIDsOf(t, s.dom, "t")

	s.cli.failDelete.Store(true)
	s.tk.MustExec("alter table t affinity=''")
	const show = "show affinity where Table_name = 't'"
	s.tk.MustQuery(show).Check(testkit.Rows())
	require.Positive(t, s.cli.deleteCalls.Load())
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, ids))

	s.tk.MustExec("alter table t affinity='table'")
	rows := s.tk.MustQuery(show).Rows()
	require.Len(t, rows, 1)
	require.Equal(t, "auto", rows[0][8])
}

func TestAffinityPolicy(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	affinity.InitManager(nil)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tp(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than maxvalue)")
	tk.MustExec("create table t(a int) affinity='table'")
	tk.MustExec("create table tn(a int)")
	tk.MustExec("create table tnp(a int) partition by hash(a) partitions 2")
	showCreate := tk.MustQuery("show create table tp").Rows()

	// New groups have no policy, which PD reads as auto.
	require.Equal(t, []string{"", "", ""}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))

	// The table clause sets every group, and the value is case-insensitive.
	tk.MustExec("alter table tp algorithm=default affinity_policy = 'FIXED'")
	tk.MustQuery("show warnings").Check(testkit.Rows())
	require.Equal(t, []string{"fixed", "fixed", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
	job := tk.MustQuery("admin show ddl jobs 1").Rows()[0]
	require.Equal(t, "alter table affinity policy", job[3])
	require.Equal(t, "synced", job[11])

	// The partition clause sets one group, and repeating it changes nothing.
	tk.MustExec("alter table tp algorithm=instant partition p1 affinity_policy 'auto'")
	require.Equal(t, []string{"fixed", "auto", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
	tk.MustExec("alter table tp partition p1 affinity_policy 'auto'")
	require.Equal(t, []string{"fixed", "auto", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))

	// PD does not balance the group of a table with AFFINITY='table'.
	tk.MustExec("alter table t affinity_policy = 'fixed'")
	warnings := tk.MustQuery("show warnings").Rows()
	require.Len(t, warnings, 1)
	require.Equal(t, "Note", warnings[0][0])
	require.Contains(t, warnings[0][2], "PD does not balance the affinity group of a table with AFFINITY='table'")
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "t")))

	// LIKE copies the affinity level. Its new groups use the default policy.
	tk.MustExec("create table tp_copy like tp")
	require.Equal(t, []string{"", "", ""}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp_copy")))

	// Invalid statements change nothing.
	tk.MustGetErrMsg("alter table tp affinity_policy = ''", "[ddl:8266]AFFINITY_POLICY must be 'auto' or 'fixed', got ''")
	tk.MustGetErrMsg("alter table tp affinity_policy = 'manual'", "[ddl:8266]AFFINITY_POLICY must be 'auto' or 'fixed', got 'manual'")
	tk.MustGetErrMsg("alter table tn affinity_policy = 'fixed'", "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.")
	tk.MustGetErrMsg("alter table tnp partition p0 affinity_policy = 'fixed'", "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.")
	tk.MustGetErrMsg("alter table t partition p0 affinity_policy = 'fixed'", "[ddl:8266]Can not set AFFINITY_POLICY on a partition of a table with AFFINITY='table'.")
	tk.MustContainErrMsg("alter table tp partition p9 affinity_policy = 'fixed'", "Unknown partition 'p9'")
	tk.MustContainErrMsg("alter table missing affinity_policy = 'fixed'", "doesn't exist")
	tk.MustContainErrMsg("alter table tp add column b int affinity_policy = 'auto'", "AFFINITY_POLICY must be the only ALTER TABLE action")
	tk.MustContainErrMsg("alter table tp lock=none partition p0 affinity_policy = 'auto'", "AFFINITY_POLICY must be the only ALTER TABLE action")
	require.Equal(t, []string{"fixed", "auto", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
	tk.MustQuery("show create table tp").Check(showCreate)

	// TRUNCATE PARTITION and TRUNCATE TABLE keep the policies.
	oldIDs := affinityGroupIDsOf(t, dom, "tp")
	tk.MustExec("alter table tp truncate partition p0, p1")
	newIDs := affinityGroupIDsOf(t, dom, "tp")
	require.NotEqual(t, oldIDs[:2], newIDs[:2])
	require.Equal(t, oldIDs[2], newIDs[2])
	require.Equal(t, []string{"fixed", "auto", "fixed"}, affinityPolicies(t, newIDs))
	// Retired partition groups stay in PD with their policies until delete-range GC.
	require.Equal(t, []string{"fixed", "auto"}, affinityPolicies(t, oldIDs[:2]))
	tk.MustExec("truncate table tp")
	require.Equal(t, []string{"fixed", "auto", "fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
	tk.MustExec("truncate table t")
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "t")))

	// A missing group fails the statement, which changes no group, and
	// ALTER TABLE ... AFFINITY with the same level creates the missing group.
	ids := affinityGroupIDsOf(t, dom, "tp")
	require.NoError(t, affinity.DeleteGroups(context.Background(), ids[1:2]))
	tk.MustContainErrMsg("alter table tp affinity_policy = 'auto'",
		"an affinity group of table tp does not exist in PD, and ALTER TABLE ... AFFINITY = 'partition' creates the missing groups")
	require.Equal(t, "cancelled", tk.MustQuery("admin show ddl jobs 1").Rows()[0][11])
	require.Equal(t, []string{"fixed", "missing", "fixed"}, affinityPolicies(t, ids))
	tk.MustExec("alter table tp affinity = 'partition'")
	require.Equal(t, []string{"fixed", "", "fixed"}, affinityPolicies(t, ids))
	tk.MustExec("alter table tp affinity_policy = 'auto'")
	require.Equal(t, []string{"auto", "auto", "auto"}, affinityPolicies(t, ids))

	// Removing AFFINITY deletes the groups with their policies.
	tk.MustExec("alter table tp affinity_policy = 'fixed'")
	tk.MustExec("alter table tp affinity = ''")
	tk.MustGetErrMsg("alter table tp affinity_policy = 'fixed'", "[ddl:8266]Can not set AFFINITY_POLICY on a table without AFFINITY.")
	tk.MustExec("alter table tp affinity = 'partition'")
	require.Equal(t, []string{"auto", "auto", "auto"}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
}

// TestAffinityPolicyResolvedWhenRun checks that a policy job resolves the
// partition when it runs: a TRUNCATE PARTITION queued before it gives the
// partition a new group, and the job sets the policy of the new group.
func TestAffinityPolicyResolvedWhenRun(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	affinity.InitManager(nil)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tp(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tkPolicy := testkit.NewTestKit(t, store)
	tkPolicy.MustExec("use test")
	tkCheck := testkit.NewTestKit(t, store)

	var once atomic.Bool
	policyDone := make(chan error, 1)
	queued := make(chan error, 1)
	const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
		if job.Type != model.ActionTruncateTablePartition || job.SchemaState != model.StateWriteOnly || !once.CompareAndSwap(false, true) {
			return
		}
		// Queue the policy job while the TRUNCATE job holds the table.
		go func() { policyDone <- tkPolicy.ExecToErr("alter table tp partition p0 affinity_policy = 'fixed'") }()
		for range 500 {
			rows := tkCheck.MustQuery("admin show ddl jobs where job_type = 'alter table affinity policy' and state = 'queueing'").Rows()
			if len(rows) == 1 {
				queued <- nil
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		queued <- errors.New("the policy job is not queued")
	})
	oldIDs := affinityGroupIDsOf(t, dom, "tp")
	tk.MustExec("alter table tp truncate partition p0")
	testfailpoint.Disable(t, beforeStep)
	require.NoError(t, <-queued)
	require.NoError(t, <-policyDone)
	newIDs := affinityGroupIDsOf(t, dom, "tp")
	require.NotEqual(t, oldIDs[0], newIDs[0])
	require.Equal(t, []string{"fixed", ""}, affinityPolicies(t, newIDs))
}

// TestAffinityTruncatePartitionInheritsPolicyWhenFinishing checks that the new
// groups take the policies of the old ones when TRUNCATE PARTITION creates
// them as it finishes, as a job started by an older TiDB version does.
func TestAffinityTruncatePartitionInheritsPolicyWhenFinishing(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	affinity.InitManager(nil)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tp(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tk.MustExec("alter table tp partition p0 affinity_policy = 'fixed'")

	var once atomic.Bool
	deleted := make(chan error, 1)
	const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
		if job.Type != model.ActionTruncateTablePartition || job.SchemaState != model.StateDeleteReorganization || !once.CompareAndSwap(false, true) {
			return
		}
		// An older owner leaves the prepared flag unset and may have published
		// the replacement without having created its group.
		args, err := model.GetTruncateTableArgs(job)
		if err != nil {
			deleted <- err
			return
		}
		args.AffinityGroupsPrepared = false
		job.FillArgs(args)
		if _, err := job.Encode(true); err != nil {
			deleted <- err
			return
		}
		ids := make([]string, 0, len(args.NewPartitionIDs))
		for _, id := range args.NewPartitionIDs {
			ids = append(ids, ddl.GetPartitionAffinityGroupID(store.GetCodec(), job.TableID, id))
		}
		deleted <- affinity.DeleteGroups(context.Background(), ids)
	})
	tk.MustExec("alter table tp truncate partition p0")
	testfailpoint.Disable(t, beforeStep)
	require.NoError(t, <-deleted)
	require.Equal(t, []string{"fixed", ""}, affinityPolicies(t, affinityGroupIDsOf(t, dom, "tp")))
}

func TestAffinityCreateTransient503(t *testing.T) {
	s := newAffinityDDLTest(t)
	s.cli.fail503Once.Store(true)
	s.tk.MustExec("create table retry_create(a int) affinity='table'")
	require.EqualValues(t, 1, s.cli.createFailures.Load())
	require.EqualValues(t, 2, s.cli.createCalls.Load())
	checkAffinityGroupsInPD(t, s.dom, "test", "retry_create", true)
	s.tk.MustExec("create table retry_alter(a int)")
	s.cli.fail503Once.Store(true)
	s.tk.MustExec("alter table retry_alter affinity='table'")
	require.EqualValues(t, 2, s.cli.createFailures.Load())
	checkAffinityGroupsInPD(t, s.dom, "test", "retry_alter", true)
}

func TestAffinityReplacementTransient503(t *testing.T) {
	for _, partition := range []bool{false, true} {
		t.Run(fmt.Sprintf("partition=%v", partition), func(t *testing.T) {
			s := newAffinityDDLTest(t)
			createSQL := "create table retry_truncate(a int) affinity='table'"
			truncateSQL := "truncate table retry_truncate"
			if partition {
				createSQL = "create table retry_truncate(a int) affinity='partition' partition by range(a) (partition p0 values less than(10), partition p1 values less than maxvalue)"
				truncateSQL = "alter table retry_truncate truncate partition p0"
			}
			s.tk.MustExec(createSQL)
			s.tk.MustExec("insert into retry_truncate values(1),(11)")
			before := s.tableInfo(t, "retry_truncate")
			s.cli.fail503Once.Store(true)
			s.tk.MustExec(truncateSQL)
			require.EqualValues(t, 1, s.cli.createFailures.Load())
			after := s.tableInfo(t, "retry_truncate")
			require.Equal(t, after, s.persisted(t, after.ID).Clone())
			if partition {
				require.NotEqual(t, before.Partition.Definitions[0].ID, after.Partition.Definitions[0].ID)
				require.Equal(t, before.Partition.Definitions[1].ID, after.Partition.Definitions[1].ID)
				s.tk.MustQuery("select * from retry_truncate").Check(testkit.Rows("11"))
			} else {
				require.NotEqual(t, before.ID, after.ID)
				s.tk.MustQuery("select * from retry_truncate").Check(testkit.Rows())
			}
			checkAffinityGroupsInPD(t, s.dom, "test", "retry_truncate", true)
			s.tk.MustExec("admin check table retry_truncate")
		})
	}
}

func TestAffinityPartitionRetryAfterAsyncNotify(t *testing.T) {
	for _, action := range []model.ActionType{model.ActionDropTablePartition, model.ActionReorganizePartition} {
		t.Run(action.String(), func(t *testing.T) {
			s := newAffinityDDLTest(t)
			s.tk.MustExec("set @@global.tidb_ddl_error_count_limit=3")
			t.Cleanup(func() { s.tk.MustExec("set @@global.tidb_ddl_error_count_limit=512") })
			s.tk.MustExec("create table p(a int primary key, b int, unique key idx(b) global) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20), partition p2 values less than maxvalue)")
			s.tk.MustExec("insert into p values(1,1),(6,6),(11,11),(21,21)")
			var injected, rolledBack atomic.Bool
			var retries atomic.Int64
			var previousArgs, retryArgs string
			var previousState, retryState model.SchemaState
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type != action {
					return
				}
				if !injected.Load() {
					previousState = job.SchemaState
					previousArgs = string(job.RawArgs)
				} else if injected.Load() && retries.Load() == 1 {
					retryState, retryArgs = job.SchemaState, string(job.RawArgs)
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAsyncNotifyEvent", func(job *model.Job, err *error) {
				if job.Type == action {
					retries.Add(1)
					if injected.CompareAndSwap(false, true) {
						*err = errors.New("transient error after notifier publication")
					}
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
				if job.Type == action {
					rolledBack.Store(true)
				}
			})
			if action == model.ActionDropTablePartition {
				s.tk.MustExec("alter table p drop partition p0")
				s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("11 11", "21 21"))
				s.tk.MustQuery("select * from p use index(idx) order by a").Check(testkit.Rows("11 11", "21 21"))
			} else {
				s.tk.MustExec("alter table p reorganize partition p0 into (partition p00 values less than(5), partition p01 values less than(10))")
				s.tk.MustQuery("select * from p order by a").Check(testkit.Rows("1 1", "6 6", "11 11", "21 21"))
				s.tk.MustQuery("select * from p use index(idx) order by a").Check(testkit.Rows("1 1", "6 6", "11 11", "21 21"))
			}
			require.True(t, injected.Load())
			require.True(t, rolledBack.Load())
			require.NotEqual(t, model.StateNone, previousState)
			require.Equal(t, previousState, retryState)
			require.Equal(t, previousArgs, retryArgs, "rolled-back arguments must not be persisted")
			require.EqualValues(t, 2, retries.Load(), "the rolled-back notification must be republished")
			after := s.tableInfo(t, "p")
			require.Equal(t, after, s.persisted(t, after.ID).Clone())
			require.Equal(t, model.StateNone, after.Partition.DDLState)
			require.Equal(t, model.ActionNone, after.Partition.DDLAction)
			require.Empty(t, after.Partition.AddingDefinitions)
			require.Empty(t, after.Partition.DroppingDefinitions)
			names := make([]string, 0, len(after.Partition.Definitions))
			for _, def := range after.Partition.Definitions {
				names = append(names, def.Name.L)
			}
			if action == model.ActionDropTablePartition {
				require.Equal(t, []string{"p1", "p2"}, names)
			} else {
				require.Equal(t, []string{"p00", "p01", "p1", "p2"}, names)
			}
			s.tk.MustExec("admin check table p")
		})
	}
}

type affinity404PDClient struct {
	pdhttp.Client
}

func (*affinity404PDClient) notFoundErr() error {
	return fmt.Errorf("request pd http api failed with status: '%d %s', body: '404 page not found'", http.StatusNotFound, http.StatusText(http.StatusNotFound))
}

func (c *affinity404PDClient) CreateAffinityGroups(context.Context, map[string][]pdhttp.AffinityGroupKeyRange, ...pdhttp.CreateAffinityGroupsOption) (map[string]*pdhttp.AffinityGroupState, error) {
	return nil, c.notFoundErr()
}

func (c *affinity404PDClient) GetAffinityGroups(context.Context, []string) (map[string]*pdhttp.AffinityGroupState, error) {
	return nil, c.notFoundErr()
}

func (c *affinity404PDClient) BatchDeleteAffinityGroups(context.Context, []string, bool) error {
	return c.notFoundErr()
}

func (c *affinity404PDClient) GetAffinityGroupsByPrefix(context.Context, string) (map[string]*pdhttp.AffinityGroupState, error) {
	return nil, c.notFoundErr()
}

func TestShowAffinityAndDDLOnOldPDWithoutAffinityAPI(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_existing_aff(a int) affinity='table'")
	tk.MustExec("create table t_plain(a int)")

	// Switch to an old PD that does not serve the affinity HTTP API (returns 404).
	affinity.InitManager(&affinity404PDClient{})
	t.Cleanup(func() { affinity.InitManager(nil) })

	// SHOW AFFINITY preserves empty/NULL PD state instead of returning a SQL error.
	tk.MustQuery("show affinity like 't_existing_aff'").Check(
		testkit.Rows("test t_existing_aff <nil> <nil> <nil> <nil> <nil> <nil> <nil>"),
	)

	// Affinity-creating DDL fails with the PD 404 instead of succeeding without groups.
	tk.MustContainErrMsg("create table t_new_aff(a int) affinity='table'", "404 page not found")
	tk.MustQuery("show tables like 't_new_aff'").Check(testkit.Rows())
	tk.MustContainErrMsg("alter table t_plain affinity='table'", "404 page not found")

	// Reconciler recognizes unsupported PD and skips silently without error.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
}

func TestParseAffinityGroupID(t *testing.T) {
	ks42, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
	})
	require.NoError(t, err)
	ks43, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 43},
	})
	require.NoError(t, err)

	var validCodec tikv.Codec = &mockCodec{}
	if kerneltype.IsNextGen() {
		validCodec = ks42
	}

	const maxID int64 = 1<<63 - 1
	tableID := int64(123)
	partID := int64(456)
	tblGroup := ddl.GetTableAffinityGroupID(validCodec, tableID)
	partGroup := ddl.GetPartitionAffinityGroupID(validCodec, tableID, partID)
	maxPartGroup := ddl.GetPartitionAffinityGroupID(validCodec, maxID, maxID)

	gotTID, gotPID, isPart, ok := ddl.ParseAffinityGroupID(validCodec, tblGroup)
	require.True(t, ok)
	require.False(t, isPart)
	require.Equal(t, tableID, gotTID)
	require.Zero(t, gotPID)

	gotTID, gotPID, isPart, ok = ddl.ParseAffinityGroupID(validCodec, partGroup)
	require.True(t, ok)
	require.True(t, isPart)
	require.Equal(t, tableID, gotTID)
	require.Equal(t, partID, gotPID)

	gotTID, gotPID, isPart, ok = ddl.ParseAffinityGroupID(validCodec, maxPartGroup)
	require.True(t, ok)
	require.True(t, isPart)
	require.Equal(t, maxID, gotTID)
	require.Equal(t, maxID, gotPID)

	invalidIDs := []string{
		"",
		"_tidb_",
		"_tidb_t_",
		"_tidb_t_0",
		"_tidb_t_-1",
		"_tidb_t_+1",
		"_tidb_t_01",
		"_tidb_t_1_extra",
		"_tidb_t_9223372036854775808",
		"_tidb_pt_1",
		"_tidb_pt_1_p0",
		"_tidb_pt_0_p1",
		"_tidb_pt_01_p2",
		"_tidb_pt_1_p02",
		"_tidb_pt_1_p2_p3",
		"_tidb_pt_1_p-2",
		"custom_group_1",
		"user_t_123",
	}
	if kerneltype.IsNextGen() {
		invalidIDs = append(invalidIDs,
			"_tidb_t_123",
			"_tidb_pt_123_p456",
			ddl.GetTableAffinityGroupID(ks43, tableID),
			ddl.GetPartitionAffinityGroupID(ks43, tableID, partID),
			"_tidb_ks042_t_123",
			"_tidb_ks42_t_0",
			"_tidb_ks42_t_01",
			"_tidb_ks42_pt_123_p0",
			"_tidb_ks42_pt_0123_p456",
		)
	} else {
		invalidIDs = append(invalidIDs,
			"_tidb_ks42_t_123",
			"_tidb_ks42_pt_123_p456",
		)
	}
	for _, id := range invalidIDs {
		tid, pid, isP, valid := ddl.ParseAffinityGroupID(validCodec, id)
		require.False(t, valid, "group ID %q must be rejected", id)
		require.Zero(t, tid)
		require.Zero(t, pid)
		require.False(t, isP)
	}
}

func TestAffinityMixedVersionClusterFallback(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	s := newAffinityDDLTest(t)
	codec := s.store.GetCodec()
	ctx := context.Background()

	// Phase 1: Simulate a mixed-version rolling upgrade where an older TiDB node
	// without gc_affinity_groups can still hold GC leadership. Retired affinity
	// groups must be deleted post-commit while active replacement groups remain.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"new\":{\"gc_affinity_groups\":true},\"old\":{}}`)")

	s.tk.MustExec("create table t_mix_drop(a int) affinity='table'")
	dropGroup := ddl.GetTableAffinityGroupID(codec, s.tableInfo(t, "t_mix_drop").ID)
	s.tk.MustExec("drop table t_mix_drop")
	groups, err := affinity.GetGroups(ctx, []string{dropGroup})
	require.NoError(t, err)
	require.Empty(t, groups, "mixed cluster must delete dropped table group post-commit")

	s.tk.MustExec("create table t_mix_trunc(a int) affinity='table'")
	oldTruncGroup := ddl.GetTableAffinityGroupID(codec, s.tableInfo(t, "t_mix_trunc").ID)
	s.tk.MustExec("truncate table t_mix_trunc")
	groups, err = affinity.GetGroups(ctx, []string{oldTruncGroup})
	require.NoError(t, err)
	require.Empty(t, groups, "mixed cluster must delete old truncated table group post-commit")
	checkAffinityGroupsInPD(t, s.dom, "test", "t_mix_trunc", true)

	s.tk.MustExec("create table tp_mix(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tpBefore := s.tableInfo(t, "tp_mix")
	oldPartGroup := ddl.GetPartitionAffinityGroupID(codec, tpBefore.ID, tpBefore.Partition.Definitions[0].ID)
	s.tk.MustExec("alter table tp_mix truncate partition p0")
	groups, err = affinity.GetGroups(ctx, []string{oldPartGroup})
	require.NoError(t, err)
	require.Empty(t, groups, "mixed cluster must delete old truncated partition group post-commit")
	checkAffinityGroupsInPD(t, s.dom, "test", "tp_mix", true)

	s.tk.MustExec("create database db_mix")
	s.tk.MustExec("create table db_mix.t1(a int) affinity='table'")
	s.tk.MustExec("create table db_mix.tp1(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	s.tk.MustExec("alter table db_mix.tp1 partition p0 affinity_policy = 'fixed'")
	dbTbl, err := s.dom.InfoSchema().TableByName(ctx, ast.NewCIStr("db_mix"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	dbGroup := ddl.GetTableAffinityGroupID(codec, dbTbl.Meta().ID)
	dbPartBefore, err := s.dom.InfoSchema().TableByName(ctx, ast.NewCIStr("db_mix"), ast.NewCIStr("tp1"))
	require.NoError(t, err)
	earlierTruncPartGroup := ddl.GetPartitionAffinityGroupID(codec, dbPartBefore.Meta().ID, dbPartBefore.Meta().Partition.Definitions[0].ID)

	// Truncate p0 under an unknown topology so earlierTruncPartGroup stays in PD
	// with its fixed balance policy for flashback within the GC window.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", `return("{}")`)
	s.tk.MustExec("alter table db_mix.tp1 truncate partition p0")
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, []string{earlierTruncPartGroup}))

	// When a subsequent DROP DATABASE runs with a confirmed older server visible,
	// post-commit cleanup must remove the database's current table and partition
	// groups without deleting earlierTruncPartGroup before the safe point.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"new\":{\"gc_affinity_groups\":true},\"old\":{}}`)")
	dbPartCurrent, err := s.dom.InfoSchema().TableByName(ctx, ast.NewCIStr("db_mix"), ast.NewCIStr("tp1"))
	require.NoError(t, err)
	currentDBGroups := []string{dbGroup}
	for _, def := range dbPartCurrent.Meta().Partition.Definitions {
		currentDBGroups = append(currentDBGroups, ddl.GetPartitionAffinityGroupID(codec, dbPartCurrent.Meta().ID, def.ID))
	}
	s.tk.MustExec("drop database db_mix")
	groups, err = affinity.GetGroups(ctx, currentDBGroups)
	require.NoError(t, err)
	require.Empty(t, groups, "mixed cluster must delete dropped schema's current groups post-commit")
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, []string{earlierTruncPartGroup}),
		"eager DROP DATABASE cleanup must not delete partition groups retired by an earlier truncate")

	// Ordinary DROP DATABASE without affinity tables must skip PD affinity listing.
	s.tk.MustExec("create database db_mix_plain")
	s.tk.MustExec("create table db_mix_plain.t_plain(a int)")
	plainTimeoutsBefore := s.cli.getAllTimeouts.Load()
	s.cli.failAffinityAPI.Store(true)
	s.tk.MustExec("drop database db_mix_plain")
	s.cli.failAffinityAPI.Store(false)
	require.Equal(t, plainTimeoutsBefore, s.cli.getAllTimeouts.Load(), "non-affinity DROP DATABASE must not call GetAffinityGroupsByPrefix")

	// PD keeps timing out. Cleanup logs the error and the job still reaches
	// synced with its delete-range rows. After PD recovers, GC deletes the groups.
	s.tk.MustExec("create database db_mix_timeout")
	s.tk.MustExec("create table db_mix_timeout.t_tbl(a int) affinity='table'")
	s.tk.MustExec("create table db_mix_timeout.t_part(a int) affinity='partition' partition by hash(a) partitions 2")
	timeoutTbl, err := s.dom.InfoSchema().TableByName(ctx, ast.NewCIStr("db_mix_timeout"), ast.NewCIStr("t_tbl"))
	require.NoError(t, err)
	timeoutPart, err := s.dom.InfoSchema().TableByName(ctx, ast.NewCIStr("db_mix_timeout"), ast.NewCIStr("t_part"))
	require.NoError(t, err)
	timeoutGroups := []string{ddl.GetTableAffinityGroupID(codec, timeoutTbl.Meta().ID)}
	for _, def := range timeoutPart.Meta().Partition.Definitions {
		timeoutGroups = append(timeoutGroups, ddl.GetPartitionAffinityGroupID(codec, timeoutPart.Meta().ID, def.ID))
	}
	timeoutsBefore := s.cli.getAllTimeouts.Load()
	s.cli.failAffinityAPI.Store(true)
	s.tk.MustExec("drop database db_mix_timeout")
	s.cli.failAffinityAPI.Store(false)
	require.Greater(t, s.cli.getAllTimeouts.Load(), timeoutsBefore, "DROP DATABASE must observe the injected GetAffinityGroupsByPrefix timeout")
	timeoutJob := latestHistoryJobByType(t, s.tk, model.ActionDropSchema)
	require.Equal(t, model.JobStateSynced, timeoutJob.State)
	s.tk.MustQuery("select count(*) > 0 from mysql.gc_delete_range where job_id = ?", timeoutJob.ID).Check(testkit.Rows("1"))
	groups, err = affinity.GetGroups(ctx, timeoutGroups)
	require.NoError(t, err)
	require.Len(t, groups, len(timeoutGroups), "timed-out cleanup must leave retired groups for GC")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed", "return")
	gcWorker, err := gcworker.NewMockGCWorker(s.store)
	require.NoError(t, err)
	require.NoError(t, gcWorker.DeleteRanges(ctx, math.MaxUint64))
	groups, err = affinity.GetGroups(ctx, timeoutGroups)
	require.NoError(t, err)
	require.Empty(t, groups, "recovered PD must let the GC worker delete the retired groups")
	require.Equal(t, []string{"missing"}, affinityPolicies(t, []string{earlierTruncPartGroup}),
		"GC after safe point must delete the earlier truncated partition group")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"new\":{\"gc_affinity_groups\":true},\"old\":{}}`)")

	s.tk.MustExec("set tidb_mview_enable = on")
	s.tk.MustExec("create table mv_mix_src (a int not null)")
	s.tk.MustExec("create materialized view log on mv_mix_src (a)")
	s.tk.MustExec("create materialized view mv_mix (a, cnt) as select a, count(*) from mv_mix_src group by a")
	oldMV := s.tableInfo(t, "mv_mix")
	oldMV.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	require.NoError(t, kv.RunInNewTxn(ctx, s.store, true, func(_ context.Context, txn kv.Transaction) error {
		return meta.NewMutator(txn).UpdateTable(s.schemaID, oldMV)
	}))
	require.NoError(t, affinity.CreateGroupsIfNotExists(ctx, s.groupsOf(t, oldMV)))
	require.NoError(t, s.dom.Reload())
	shadowName := ast.NewCIStr("__mv_shadow_mix")
	shadow, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: shadowName}, oldMV, &ast.CreateTableStmt{})
	require.NoError(t, err)
	shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMV.ID}
	shadow.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	require.NoError(t, s.dom.DDLExecutor().CreateMaterializedViewShadowTable(s.tk.Session(), s.schemaID, ast.NewCIStr("test"), shadow))
	shadow = s.tableInfo(t, shadowName.O)
	mvSrc := s.tableInfo(t, "mv_mix_src")
	s.tk.MustExec("update mysql.tidb_mview_refresh_info set last_success_read_tso = null where mview_id = ?", oldMV.ID)
	s.tk.Session().SetValue(sessionctx.QueryString, "REFRESH MATERIALIZED VIEW mv_mix COMPLETE OUT OF PLACE")
	require.NoError(t, s.dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		s.tk.Session(), s.schemaID, ast.NewCIStr("test"), oldMV.Name, oldMV.ID, shadow.ID,
		123456789, []model.MViewRefreshSource{{TableID: mvSrc.ID, MLogID: mvSrc.MaterializedViewBase.MLogID}},
		nil, 0, true, nil, false,
	))
	oldMVGroup := ddl.GetTableAffinityGroupID(codec, oldMV.ID)
	groups, err = affinity.GetGroups(ctx, []string{oldMVGroup})
	require.NoError(t, err)
	require.Empty(t, groups, "mixed cluster must delete retired MV group post-commit")
	checkAffinityGroupsInPD(t, s.dom, "test", "mv_mix", true)

	// Phase 2: Once every eligible serving TiDB node advertises gc_affinity_groups
	// (even when standalone BR disable_rpc or cross-keyspace assumed entries omit it),
	// DDL defers deletion to GC so RECOVER/FLASHBACK retain affinity.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
		"return(`{\"n1\":{\"gc_affinity_groups\":true},\"n2\":{\"gc_affinity_groups\":true},\"br\":{\"disable_rpc\":true},\"assumed\":{\"assumed_keyspace\":\"SYSTEM\"}}`)")

	s.tk.MustExec("create table t_upgraded(a int) affinity='table'")
	upgradedGroup := ddl.GetTableAffinityGroupID(codec, s.tableInfo(t, "t_upgraded").ID)
	s.tk.MustExec("drop table t_upgraded")
	groups, err = affinity.GetGroups(ctx, []string{upgradedGroup})
	require.NoError(t, err)
	require.Contains(t, groups, upgradedGroup, "upgraded cluster must defer deletion to GC")

	// Phase 3: Unknown topology (such as a topology lookup error) also preserves
	// retired table-level and partition-level groups so RECOVER TABLE before the
	// GC safe point retains both the groups and their PD balance policies.
	safePoint := time.Now().Add(-48 * time.Hour).Format("20060102-15:04:05 -0700 MST")
	s.tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	s.tk.MustExec("insert into mysql.tidb values ('tikv_gc_enable', 'true', '') on duplicate key update variable_value = values(variable_value)")

	s.tk.MustExec("create table t_topo_err(a int) affinity='table'")
	s.tk.MustExec("alter table t_topo_err affinity_policy = 'fixed'")
	tblIDs := affinityGroupIDsOf(t, s.dom, "t_topo_err")
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, tblIDs))

	s.tk.MustExec("create table tp_topo_err(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	s.tk.MustExec("alter table tp_topo_err partition p0 affinity_policy = 'fixed'")
	s.tk.MustExec("alter table tp_topo_err partition p1 affinity_policy = 'auto'")
	partIDs := affinityGroupIDsOf(t, s.dom, "tp_topo_err")
	require.Equal(t, []string{"fixed", "auto"}, affinityPolicies(t, partIDs))

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo", `return("invalid json")`)
	s.tk.MustExec("drop table t_topo_err")
	s.tk.MustExec("drop table tp_topo_err")

	s.tk.MustExec("recover table t_topo_err")
	s.tk.MustExec("recover table tp_topo_err")
	require.Equal(t, tblIDs, affinityGroupIDsOf(t, s.dom, "t_topo_err"))
	require.Equal(t, []string{"fixed"}, affinityPolicies(t, tblIDs))
	require.Equal(t, partIDs, affinityGroupIDsOf(t, s.dom, "tp_topo_err"))
	require.Equal(t, []string{"fixed", "auto"}, affinityPolicies(t, partIDs))
}

func TestAffinityDDLFailsWhenPDDoesNotServeAffinityAPI(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_plain (a int)")
	tk.MustExec("create table t_aff_old (a int) affinity = 'table'")
	tk.MustExec("insert into t_aff_old values (1)")
	tk.MustExec("create table p_aff_old (a int) affinity = 'partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tk.MustExec("insert into p_aff_old values (1), (11)")
	tableIDs := tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 't_aff_old'").Rows()
	partIDs := tk.MustQuery("select tidb_partition_id from information_schema.partitions where table_name = 'p_aff_old' order by partition_name").Rows()

	usePD := func(handler http.HandlerFunc) {
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		discovery := servicediscovery.NewMockServiceDiscovery([]string{server.URL}, nil)
		require.NoError(t, discovery.Init())
		cli := pdhttp.NewClientWithServiceDiscovery("test", discovery)
		t.Cleanup(cli.Close)
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })
	}
	// The error must come from the HTTP status, whatever body PD sends.
	const notFound = "status: '404 Not Found'"

	// A PD without the affinity API answers 404 to every request.
	usePD(http.NotFound)
	tk.MustContainErrMsg("create table t_aff (a int) affinity = 'table'", notFound)
	tk.MustQuery("show tables like 't_aff'").Check(testkit.Rows())
	tk.MustContainErrMsg("alter table t_plain affinity = 'table'", notFound)
	tk.MustQuery("select count(*) from information_schema.tables where table_name = 't_plain' and tidb_affinity is not null").Check(testkit.Rows("0"))
	tk.MustContainErrMsg("truncate table t_aff_old", notFound)
	tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 't_aff_old'").Check(tableIDs)
	tk.MustQuery("select * from t_aff_old").Check(testkit.Rows("1"))
	tk.MustContainErrMsg("alter table p_aff_old truncate partition p0", notFound)
	tk.MustQuery("select tidb_partition_id from information_schema.partitions where table_name = 'p_aff_old' order by partition_name").Check(partIDs)
	tk.MustQuery("select * from p_aff_old order by a").Check(testkit.Rows("1", "11"))
}

func affinityGroupIDsForTable(t *testing.T, dom *domain.Domain, dbName, tblName string) []string {
	t.Helper()
	tblInfo, err := dom.InfoSchema().TableInfoByName(ast.NewCIStr(dbName), ast.NewCIStr(tblName))
	require.NoError(t, err)
	groups, err := ddl.BuildAffinityGroupDefinitionsForTest(dom.Store().GetCodec(), tblInfo, nil)
	require.NoError(t, err)
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	return ids
}

func requireAffinityGroupsDeleted(t *testing.T, groupIDs []string) {
	t.Helper()
	require.NotEmpty(t, groupIDs)
	require.NoError(t, affinity.DeleteGroups(context.Background(), groupIDs))
	groups, err := affinity.GetGroups(context.Background(), groupIDs)
	require.NoError(t, err)
	require.Empty(t, groups)
}

func TestAffinityRecoverRecreatesGroups(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	tk.MustExec("create database rec")
	tk.MustExec("use rec")
	tk.MustExec("create table t1(a int) affinity = 'table'")
	tk.MustExec("create table tp(a int) affinity = 'partition' partition by hash(a) partitions 2")
	tk.MustExec("create table t_plain(a int)")

	// RECOVER TABLE.
	t1Groups := affinityGroupIDsForTable(t, dom, "rec", "t1")
	tk.MustExec("drop table t1")
	requireAffinityGroupsDeleted(t, t1Groups)
	tk.MustExec("recover table t1")
	checkAffinityGroupsInPD(t, dom, "rec", "t1", true)

	// FLASHBACK TABLE ... TO a new name after TRUNCATE.
	tpOldGroups := affinityGroupIDsForTable(t, dom, "rec", "tp")
	tk.MustExec("truncate table tp")
	requireAffinityGroupsDeleted(t, tpOldGroups)
	tk.MustExec("flashback table tp to tp_old")
	checkAffinityGroupsInPD(t, dom, "rec", "tp", true)
	checkAffinityGroupsInPD(t, dom, "rec", "tp_old", true)

	// FLASHBACK DATABASE.
	dbGroups := slices.Concat(
		affinityGroupIDsForTable(t, dom, "rec", "t1"),
		affinityGroupIDsForTable(t, dom, "rec", "tp"),
		affinityGroupIDsForTable(t, dom, "rec", "tp_old"),
	)
	tk.MustExec("drop database rec")
	requireAffinityGroupsDeleted(t, dbGroups)
	tk.MustExec("flashback database rec")
	for _, tbl := range []string{"t1", "tp", "tp_old"} {
		checkAffinityGroupsInPD(t, dom, "rec", tbl, true)
	}
	checkAffinityGroupsInPD(t, dom, "rec", "t_plain", false)
}

func TestAffinityRecoverWhenGroupCreationFails(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	tk.MustExec("create database rec")
	tk.MustExec("use rec")
	tk.MustExec("create table a(x int) affinity = 'table'")
	tk.MustExec("create table b(x int) affinity = 'table'")
	tk.MustExec("insert into a values (1), (2)")
	tk.MustExec("insert into b values (3)")
	dbGroups := slices.Concat(
		affinityGroupIDsForTable(t, dom, "rec", "a"),
		affinityGroupIDsForTable(t, dom, "rec", "b"),
	)
	tk.MustExec("drop database rec")
	requireAffinityGroupsDeleted(t, dbGroups)

	const fp = "github.com/pingcap/tidb/pkg/ddl/beforeCreateRecoveredTableAffinityGroups"
	testfailpoint.EnableCall(t, fp, func(tblInfo *model.TableInfo, err *error) {
		if tblInfo.Name.L == "b" {
			*err = errors.New("mock create affinity groups error")
		}
	})
	// The recovery is not cancelled; it warns about the table without groups.
	tk.MustExec("flashback database rec")
	tk.MustQuery("show warnings").CheckContain("failed to create affinity groups for 1 recovered table(s)")
	tk.MustQuery("select * from rec.a order by x").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select * from rec.b").Check(testkit.Rows("3"))
	checkAffinityGroupsInPD(t, dom, "rec", "a", true)
	checkAffinityGroupsInPD(t, dom, "rec", "b", false)

	// The groups can be created again.
	testfailpoint.Disable(t, fp)
	tk.MustExec("alter table rec.b affinity = 'table'")
	checkAffinityGroupsInPD(t, dom, "rec", "b", true)
}

func TestAffinityRecoverWarningIsBounded(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	const tableCount = 8
	tk.MustExec("create database rec")
	for i := range tableCount {
		tk.MustExec(fmt.Sprintf("create table rec.t%d(x int) affinity = 'table'", i))
	}
	tk.MustExec("drop database rec")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeCreateRecoveredTableAffinityGroups",
		func(_ *model.TableInfo, err *error) {
			*err = errors.New(strings.Repeat("x", 64<<10))
		})
	// The PD error alone exceeds the entry size limit, so it must not be stored in the job.
	origLimit := kv.TxnEntrySizeLimit.Load()
	kv.TxnEntrySizeLimit.Store(64 << 10)
	t.Cleanup(func() { kv.TxnEntrySizeLimit.Store(origLimit) })
	tk.MustExec("flashback database rec")

	warnings := tk.MustQuery("show warnings").Rows()
	require.Len(t, warnings, 1)
	msg := warnings[0][2].(string)
	require.Contains(t, msg, fmt.Sprintf("failed to create affinity groups for %d recovered table(s)", tableCount))
	named := 0
	for i := range tableCount {
		require.True(t, dom.InfoSchema().TableExists(ast.NewCIStr("rec"), ast.NewCIStr(fmt.Sprintf("t%d", i))))
		if strings.Contains(msg, fmt.Sprintf("t%d", i)) {
			named++
		}
	}
	require.Equal(t, 5, named)
}

func TestAffinityRecoverRetriesGroupCreation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	timeBeforeDrop, timeAfterDrop, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))
	testfailpoint.Enable(t, "tikvclient/mockCommitError", `return(true)`)

	tk.MustExec("create database rec")
	tk.MustExec("use rec")
	tk.MustExec("create table a(x int) affinity = 'table'")
	tk.MustExec("insert into a values (1), (2)")
	tblInfo, err := dom.InfoSchema().TableInfoByName(ast.NewCIStr("rec"), ast.NewCIStr("a"))
	require.NoError(t, err)
	groupOfA := ddl.GetTableAffinityGroupID(dom.Store().GetCodec(), tblInfo.ID)

	// In each case, the first attempt of the recovery step fails to commit, so
	// the job runs the step again.
	var (
		attempts int
		fpErr    error
	)
	failFirstAttempt := func(failCreation bool, onFirst func()) {
		attempts, fpErr = 0, nil
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeCreateRecoveredTableAffinityGroups",
			func(_ *model.TableInfo, err *error) {
				attempts++
				if attempts == 1 {
					onFirst()
					if failCreation {
						*err = errors.New("mock create affinity groups error")
					}
					// The commit error fires once on the next commit, which is
					// the commit of this step.
					fpErr = failpoint.Enable("tikvclient/mockCommitErrorOpt", `return(true)`)
				}
			})
	}

	// The first attempt fails to create the groups; the second attempt creates
	// them and drops the warning of the first.
	tk.MustExec("drop database rec")
	requireAffinityGroupsDeleted(t, []string{groupOfA})
	failFirstAttempt(true, func() {})
	tk.MustExec("flashback database rec")
	require.NoError(t, fpErr)
	require.Equal(t, 2, attempts)
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustQuery("select * from rec.a order by x").Check(testkit.Rows("1", "2"))
	checkAffinityGroupsInPD(t, dom, "rec", "a", true)

	// The first attempt creates the groups and the second attempt is cancelled.
	// The groups are kept, because another job may recover the same table ID,
	// and a later recovery takes them over. Moving the GC safe point past the
	// drop makes the safe point check of the second attempt cancel the job.
	cancelSecondAttempt := func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec(fmt.Sprintf(safePointSQL, timeAfterDrop))
	}
	for _, c := range []struct{ drop, recover string }{
		{"drop table rec.a", "recover table rec.a"},
		{"drop database rec", "flashback database rec"},
	} {
		tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
		tk.MustExec(c.drop)
		requireAffinityGroupsDeleted(t, []string{groupOfA})
		failFirstAttempt(false, cancelSecondAttempt)
		require.Error(t, tk.ExecToErr(c.recover))
		require.NoError(t, fpErr)
		require.Equal(t, 1, attempts)
		require.False(t, dom.InfoSchema().TableExists(ast.NewCIStr("rec"), ast.NewCIStr("a")), c.recover)
		groups, err := affinity.GetGroups(context.Background(), []string{groupOfA})
		require.NoError(t, err)
		require.Contains(t, groups, groupOfA, c.recover)

		tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
		tk.MustExec(c.recover)
		tk.MustQuery("show warnings").Check(testkit.Rows())
		checkAffinityGroupsInPD(t, dom, "rec", "a", true)
	}
}

func TestAffinityRecoverCancelledByParallelRecoveryKeepsGroups(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	// Both jobs are queued before the first one runs. The second one is
	// cancelled because the first one has recovered the table, and must not
	// delete the groups of the recovered table.
	tk.MustExec("create database test_db_state")
	tk.MustExec("create table test_db_state.t (a int) affinity = 'table'")
	tGroups := affinityGroupIDsForTable(t, dom, "test_db_state", "t")
	tk.MustExec("drop table test_db_state.t")
	requireAffinityGroupsDeleted(t, tGroups)
	sql := "flashback table t to t1"
	tk1, tk2, ch := prepareTestControlParallelExecSQL(t, store)
	var err1, err2 error
	var wg util.WaitGroupWrapper
	wg.Run(func() { err1 = tk1.ExecToErr(sql) })
	wg.Run(func() {
		<-ch
		err2 = tk2.ExecToErr(sql)
	})
	wg.Wait()
	require.NoError(t, err1)
	require.ErrorContains(t, err2, "Table 't1' already exists")
	checkAffinityGroupsInPD(t, dom, "test_db_state", "t1", true)
}
