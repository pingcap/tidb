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

package affinitytablegroup

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

const (
	opCreate = "create"
	opDelete = "delete"
	opRead   = "read"
	opRanges = "ranges"
)

func pdError(status string) error {
	return fmt.Errorf("request pd http api failed with status: '%s', body: 'injected'", status)
}

// fakePD keeps affinity groups with their key ranges as PD does: creation skips
// existing IDs whatever their ranges are, and deletion ignores missing IDs.
type fakePD struct {
	pdhttp.Client
	sync.Mutex
	ranges map[string][]pdhttp.AffinityGroupKeyRange
	calls  map[string]int
	// hook runs before a request, which fails with the returned error.
	hook func(op string) error
	// commitBeforeFail commits this many groups when hook fails a creation.
	commitBeforeFail int
}

func (p *fakePD) before(op string) error {
	p.calls[op]++
	if p.hook != nil {
		return p.hook(op)
	}
	return nil
}

func (p *fakePD) states(ids []string) map[string]*pdhttp.AffinityGroupState {
	states := make(map[string]*pdhttp.AffinityGroupState)
	for _, id := range ids {
		if ranges, ok := p.ranges[id]; ok {
			states[id] = &pdhttp.AffinityGroupState{AffinityGroup: pdhttp.AffinityGroup{ID: id}, RangeCount: len(ranges)}
		}
	}
	return states
}

func (p *fakePD) CreateAffinityGroups(_ context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, _ ...pdhttp.CreateAffinityGroupsOption) (map[string]*pdhttp.AffinityGroupState, error) {
	p.Lock()
	defer p.Unlock()
	err := p.before(opCreate)
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for i, id := range ids {
		if err != nil && i >= p.commitBeforeFail {
			break
		}
		if _, ok := p.ranges[id]; !ok {
			p.ranges[id] = groups[id]
		}
	}
	return p.states(ids), err
}

func (p *fakePD) BatchDeleteAffinityGroups(_ context.Context, ids []string, _ bool) error {
	p.Lock()
	defer p.Unlock()
	if err := p.before(opDelete); err != nil {
		return err
	}
	for _, id := range ids {
		delete(p.ranges, id)
	}
	return nil
}

func (p *fakePD) GetAffinityGroups(_ context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	p.Lock()
	defer p.Unlock()
	if err := p.before(opRead); err != nil {
		return nil, err
	}
	return p.states(ids), nil
}

func (p *fakePD) GetRegionLabelRulesByIDs(_ context.Context, ruleIDs []string) ([]*pdhttp.LabelRule, error) {
	p.Lock()
	defer p.Unlock()
	if err := p.before(opRanges); err != nil {
		return nil, err
	}
	var rules []*pdhttp.LabelRule
	for _, ruleID := range ruleIDs {
		if ranges, ok := p.ranges[strings.TrimPrefix(ruleID, "affinity_group/")]; ok {
			var data []any
			for _, r := range ranges {
				data = append(data, map[string]any{
					"start_key": hex.EncodeToString(r.StartKey),
					"end_key":   hex.EncodeToString(r.EndKey),
				})
			}
			rules = append(rules, &pdhttp.LabelRule{ID: ruleID, Data: data})
		}
	}
	return rules, nil
}

func (p *fakePD) setHook(hook func(op string) error) {
	p.Lock()
	defer p.Unlock()
	p.hook = hook
	p.calls = make(map[string]int)
}

func (p *fakePD) snapshot() map[string][]pdhttp.AffinityGroupKeyRange {
	p.Lock()
	defer p.Unlock()
	res := make(map[string][]pdhttp.AffinityGroupKeyRange, len(p.ranges))
	for id, ranges := range p.ranges {
		res[id] = ranges
	}
	return res
}

type testEnv struct {
	*testing.T
	store kv.Storage
	dom   *domain.Domain
	tk    *testkit.TestKit
	pd    *fakePD
}

// newTestEnv starts a cluster that supports affinity table groups with the switch on.
func newTestEnv(t *testing.T) *testEnv {
	t.Cleanup(serverinfo.SetAffinityTableGroupCapabilityForTest())
	store, dom := testkit.CreateMockStoreAndDomain(t)
	pd := &fakePD{ranges: make(map[string][]pdhttp.AffinityGroupKeyRange), calls: make(map[string]int)}
	affinity.InitManager(pd)
	t.Cleanup(func() { affinity.InitManager(nil) })
	t.Cleanup(func() {
		vardef.EnableAffinityTableGroup.Store(false)
		vardef.AffinityTableGroupMaxGlobalID.Store(vardef.DefTiDBAffinityTableGroupMaxGlobalID)
	})
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set global tidb_enable_affinity_table_group = on")
	return &testEnv{T: t, store: store, dom: dom, tk: tk, pd: pd}
}

func (e *testEnv) meta() meta.Reader {
	return meta.NewReader(e.store.GetSnapshot(kv.MaxVersion))
}

func (e *testEnv) globalID() int64 {
	id, err := e.meta().GetGlobalID()
	require.NoError(e, err)
	return id
}

// group returns the group in the schema, which must be the same as in the meta.
func (e *testEnv) group(name string) *model.AffinityTableGroupInfo {
	group, ok := e.dom.InfoSchema().AffinityTableGroupByName(ast.NewCIStr(name))
	require.True(e, ok)
	inMeta, err := e.meta().GetAffinityTableGroup(group.ID)
	require.NoError(e, err)
	require.Equal(e, inMeta, group)
	return group
}

func (e *testEnv) requireNoGroup() {
	groups, err := e.meta().ListAffinityTableGroups()
	require.NoError(e, err)
	require.Empty(e, groups)
	require.Empty(e, e.dom.InfoSchema().AllAffinityTableGroups())
}

func (e *testEnv) ordinalID(groupID, ordinal int64) string {
	tableGroupID := ddl.GetTableAffinityGroupID(e.store.GetCodec(), groupID)
	return strings.Replace(tableGroupID, "t_", "tg_", 1) + fmt.Sprintf("_i%d", ordinal)
}

// pdGroups returns what PD must have for the group.
func (e *testEnv) pdGroups(group *model.AffinityTableGroupInfo) map[string][]pdhttp.AffinityGroupKeyRange {
	res := make(map[string][]pdhttp.AffinityGroupKeyRange)
	for i := range group.Partitions {
		start, end := e.store.GetCodec().EncodeRegionRange(
			tablecodec.EncodeTablePrefix(group.StartID+i*group.MemberSlots),
			tablecodec.EncodeTablePrefix(group.StartID+(i+1)*group.MemberSlots))
		res[e.ordinalID(group.ID, i)] = []pdhttp.AffinityGroupKeyRange{{StartKey: start, EndKey: end}}
	}
	return res
}

// lastJob returns the finished job of the last DDL statement.
func (e *testEnv) lastJob() *model.Job {
	jobs, err := ddl.GetLastNHistoryDDLJobs(e.meta(), 1)
	require.NoError(e, err)
	require.Len(e, jobs, 1)
	return jobs[0]
}

// onStep runs fn before the steps of jobs with the given type.
func (e *testEnv) onStep(tp model.ActionType, fn func(job *model.Job)) {
	testfailpoint.EnableCall(e.T, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == tp {
			fn(job)
		}
	})
}

func (e *testEnv) cancel(job *model.Job) string {
	return testkit.NewTestKit(e.T, e.store).MustQuery(fmt.Sprintf("admin cancel ddl jobs %d", job.ID)).Rows()[0][1].(string)
}

func TestCreateAndDropAffinityTableGroup(t *testing.T) {
	e := newTestEnv(t)
	for _, cacheSize := range []string{"0", "512MB"} {
		t.Run("schema cache "+cacheSize, func(t *testing.T) {
			e.tk.MustExec("set global tidb_schema_cache_size = " + cacheSize)
			e.requireNoGroup()
			before := e.globalID()
			// More groups than fit into one PD request.
			e.tk.MustExec("create affinity table group G1 partitions 130 member_slots = 8")
			group := e.group("g1")
			require.Equal(t, &model.AffinityTableGroupInfo{
				ID: before + 1, Name: ast.NewCIStr("G1"), Partitions: 130, MemberSlots: 8,
				StartID: before + 3, State: model.StatePublic,
			}, group)
			require.Equal(t, e.pdGroups(group), e.pd.snapshot())
			require.Equal(t, before+2+130*8, e.globalID())
			job := e.lastJob()
			require.Equal(t, model.JobStateSynced, job.State)
			require.Equal(t, group.ID, job.SchemaID)

			// Other DDL and a full reload keep the group, and new tables get later IDs.
			e.tk.MustExec("create table t (a int)")
			tbl, err := e.dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
			require.NoError(t, err)
			require.GreaterOrEqual(t, tbl.Meta().ID, group.StartID+group.Partitions*group.MemberSlots)
			e.tk.MustExec("drop table t")
			require.Equal(t, group, e.group("g1"))
			snapshotTS, err := e.store.CurrentVersion(kv.GlobalTxnScope)
			require.NoError(t, err)

			e.tk.MustExec("create affinity table group g2 partitions 1")
			require.EqualValues(t, model.DefAffinityTableGroupMemberSlots, e.group("g2").MemberSlots)
			e.tk.MustExec("drop affinity table group g2")

			e.tk.MustExec("drop affinity table group G1")
			e.requireNoGroup()
			require.Empty(t, e.pd.snapshot())
			snapshotIS, err := e.dom.GetSnapshotInfoSchema(snapshotTS.Ver)
			require.NoError(t, err)
			require.Equal(t, []*model.AffinityTableGroupInfo{group}, snapshotIS.AllAffinityTableGroups())
		})
	}
}

func TestAffinityTableGroupStatementChecks(t *testing.T) {
	e := newTestEnv(t)
	before := e.globalID()
	for _, options := range []string{
		"g partitions 0", "g partitions 8193", "g partitions 18446744073709551615",
		"g partitions 1 member_slots = 0", "g partitions 1 member_slots = 16777217", "g partitions 257 member_slots = 16777216", "`a*/b` partitions 1",
	} {
		e.tk.MustGetErrCode("create affinity table group "+options, errno.ErrInvalidAffinityTableGroup)
	}
	e.tk.MustGetErrCode("create affinity table group `"+strings.Repeat("组", 65)+"` partitions 1", errno.ErrTooLongIdent)
	e.tk.MustGetErrCode("drop affinity table group g", errno.ErrAffinityTableGroupNotExists)
	e.tk.MustExec("drop affinity table group if exists G")
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Note 8280 Unknown affinity table group 'G'"))
	require.Equal(t, before, e.globalID())

	e.tk.MustExec("create affinity table group `" + strings.Repeat("组", 64) + "` partitions 1 member_slots = 1")
	e.tk.MustExec("create affinity table group G partitions 2 member_slots = 4")
	e.tk.MustExec("set global tidb_affinity_table_group_max_global_id = 8589934592")
	e.tk.MustExec("create affinity table group largest partitions 256 member_slots = 16777216")
	before = e.globalID()
	e.tk.MustGetErrCode("create affinity table group g partitions 2 member_slots = 4", errno.ErrAffinityTableGroupExists)
	e.tk.MustExec("create affinity table group if not exists g partitions 2 member_slots = 4")
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Note 8279 Affinity table group 'g' already exists"))
	e.tk.MustExec("create affinity table group if not exists g partitions 2")
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Warning 8279 Affinity table group 'G' already exists with PARTITIONS 2 MEMBER_SLOTS = 4"))

	// The PD probe runs before IDs are reserved.
	e.pd.setHook(func(string) error { return pdError("404 Not Found") })
	e.tk.MustGetErrCode("create affinity table group g3 partitions 1", errno.ErrAffinityTableGroupUnavailable)
	e.pd.setHook(nil)
	require.Equal(t, before, e.globalID())

	// The switch only stops creation.
	e.tk.MustExec("set global tidb_enable_affinity_table_group = off")
	e.tk.MustGetErrCode("create affinity table group g3 partitions 1", errno.ErrAffinityTableGroupUnavailable)
	e.tk.MustExec("drop affinity table group g")
}

func TestAffinityTableGroupCapability(t *testing.T) {
	restore := serverinfo.SetAffinityTableGroupCapabilityForTest()
	restore()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	pd := &fakePD{ranges: make(map[string][]pdhttp.AffinityGroupKeyRange), calls: make(map[string]int)}
	affinity.InitManager(pd)
	t.Cleanup(func() { affinity.InitManager(nil) })
	t.Cleanup(func() { vardef.EnableAffinityTableGroup.Store(false) })
	e := &testEnv{T: t, store: store, dom: dom, tk: testkit.NewTestKit(t, store), pd: pd}

	e.tk.MustQuery("select @@global.tidb_enable_affinity_table_group").Check(testkit.Rows("0"))
	e.tk.MustGetErrCode("set global tidb_enable_affinity_table_group = on", errno.ErrAffinityTableGroupUnavailable)
	e.tk.MustQuery("select @@global.tidb_enable_affinity_table_group").Check(testkit.Rows("0"))
	e.tk.MustExec("set global tidb_enable_affinity_table_group = off")

	// Changing the system table directly turns the variable on, but creation
	// still fails before reserving IDs.
	e.tk.MustExec("update mysql.global_variables set variable_value = 'ON' where variable_name = 'tidb_enable_affinity_table_group'")
	dom.NotifyUpdateSysVarCache(true)
	require.True(t, vardef.EnableAffinityTableGroup.Load())
	before := e.globalID()
	e.tk.MustGetErrCode("create affinity table group g partitions 1", errno.ErrAffinityTableGroupUnavailable)
	require.Equal(t, before, e.globalID())

	// The owner checks again, because a node may join after the submission.
	restore = serverinfo.SetAffinityTableGroupCapabilityForTest()
	t.Cleanup(func() { restore() })
	e.tk.MustExec("create affinity table group g partitions 1 member_slots = 1")
	for _, tc := range []struct {
		tp  model.ActionType
		sql string
	}{
		{model.ActionCreateAffinityTableGroup, "create affinity table group g2 partitions 1 member_slots = 1"},
		{model.ActionDropAffinityTableGroup, "drop affinity table group g"},
	} {
		groups := pd.snapshot()
		e.onStep(tc.tp, func(*model.Job) { restore() })
		e.tk.MustGetErrCode(tc.sql, errno.ErrAffinityTableGroupUnavailable)
		require.Equal(t, groups, pd.snapshot())
		// The executor rejects the statement as well.
		e.tk.MustGetErrCode(tc.sql, errno.ErrAffinityTableGroupUnavailable)
		restore = serverinfo.SetAffinityTableGroupCapabilityForTest()
	}
	require.Equal(t, model.StatePublic, e.group("g").State)
}

func TestCreateAffinityTableGroupFailures(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("create affinity table group keep partitions 2 member_slots = 2")
	keep := e.group("keep")
	t.Cleanup(func() { e.tk.MustExec("set global tidb_ddl_error_count_limit = default") })
	// The statement probes PD once, so the first request of the job is the second read.
	afterProbe := func(fail func(op string) error) func(op string) error {
		probed := false
		return func(op string) error {
			if !probed {
				probed = true
				return nil
			}
			return fail(op)
		}
	}
	requireRolledBack := func(t *testing.T, extra map[string][]pdhttp.AffinityGroupKeyRange) {
		job := e.lastJob()
		require.Equal(t, model.ActionCreateAffinityTableGroup, job.Type)
		require.Equal(t, model.JobStateRollbackDone, job.State)
		_, ok := e.dom.InfoSchema().AffinityTableGroupByName(ast.NewCIStr("g"))
		require.False(t, ok)
		groups, err := e.meta().ListAffinityTableGroups()
		require.NoError(t, err)
		require.Equal(t, []*model.AffinityTableGroupInfo{keep}, groups)
		expected := e.pdGroups(keep)
		for id, ranges := range extra {
			expected[id] = ranges
		}
		require.Equal(t, expected, e.pd.snapshot())
	}

	t.Run("retry after a partial creation", func(t *testing.T) {
		e.pd.commitBeforeFail = 2
		failures := 5 // More than the retries in one step.
		e.pd.setHook(func(op string) error {
			if op == opCreate && failures > 0 {
				failures--
				return pdError("503 Service Unavailable")
			}
			return nil
		})
		e.tk.MustExec("create affinity table group g partitions 5 member_slots = 2")
		group := e.group("g")
		groups := e.pd.snapshot()
		for id, ranges := range e.pdGroups(group) {
			require.Equal(t, ranges, groups[id])
		}
		require.Positive(t, e.lastJob().ErrorCount)
		e.pd.setHook(nil)
		e.tk.MustExec("drop affinity table group g")
	})

	t.Run("deterministic error", func(t *testing.T) {
		e.pd.commitBeforeFail = 2
		e.pd.setHook(func(op string) error {
			if op == opCreate {
				return pdError("400 Bad Request")
			}
			return nil
		})
		err := e.tk.ExecToErr("create affinity table group g partitions 5 member_slots = 2")
		require.ErrorContains(t, err, "[ddl:8284]")
		require.ErrorContains(t, err, "400 Bad Request")
		require.Equal(t, 1, e.pd.calls[opCreate], "a rejected request must not be retried")
		requireRolledBack(t, nil)
	})

	t.Run("API disappears after the probe", func(t *testing.T) {
		e.pd.setHook(afterProbe(func(string) error { return pdError("404 Not Found") }))
		err := e.tk.ExecToErr("create affinity table group g partitions 5 member_slots = 2")
		require.ErrorContains(t, err, "[ddl:8284]")
		require.ErrorContains(t, err, "404 Not Found")
		requireRolledBack(t, nil)
	})

	t.Run("error count limit", func(t *testing.T) {
		e.tk.MustExec("set global tidb_ddl_error_count_limit = 1")
		defer e.tk.MustExec("set global tidb_ddl_error_count_limit = default")
		e.pd.commitBeforeFail = 3
		e.pd.setHook(func(op string) error {
			if op == opCreate {
				return pdError("503 Service Unavailable")
			}
			return nil
		})
		err := e.tk.ExecToErr("create affinity table group g partitions 5 member_slots = 2")
		require.ErrorContains(t, err, "503 Service Unavailable")
		requireRolledBack(t, nil)
	})

	t.Run("conflicting range", func(t *testing.T) {
		e.pd.commitBeforeFail = 0
		// Another range already has the ID of ordinal 3. Reads fail for a while
		// during the rollback, and must neither end it nor hide the conflict.
		conflict := map[string][]pdhttp.AffinityGroupKeyRange{
			e.ordinalID(e.globalID()+1, 3): {{StartKey: []byte("a"), EndKey: []byte("b")}},
		}
		var persisted []*model.Job
		rollbackReads := 0
		created := false
		e.pd.setHook(func(op string) error {
			if op == opCreate && !created {
				created = true
				for id, ranges := range conflict {
					e.pd.ranges[id] = ranges
				}
			}
			if len(persisted) > 0 && op == opRead {
				if rollbackReads++; rollbackReads <= 6 {
					return pdError("503 Service Unavailable")
				}
			}
			return nil
		})
		e.onStep(model.ActionCreateAffinityTableGroup, func(job *model.Job) {
			if job.State != model.JobStateRollingback {
				return
			}
			rows := testkit.NewTestKit(t, e.store).MustQuery(fmt.Sprintf("select job_meta from mysql.tidb_ddl_job where job_id = %d", job.ID)).Rows()
			stored := &model.Job{}
			require.NoError(t, stored.Decode([]byte(rows[0][0].(string))))
			persisted = append(persisted, stored)
		})
		err := e.tk.ExecToErr("create affinity table group g partitions 5 member_slots = 2")
		for id := range conflict {
			require.ErrorContains(t, err, id)
		}
		require.ErrorContains(t, err, "[ddl:8284]")
		require.GreaterOrEqual(t, rollbackReads, 7)
		requireRolledBack(t, conflict)

		// Every persisted rollback step keeps the state and the complete args.
		require.GreaterOrEqual(t, len(persisted), 2)
		for _, job := range persisted {
			require.Equal(t, model.JobStateRollingback, job.State)
			args, err := model.GetAffinityTableGroupArgs(job)
			require.NoError(t, err)
			require.Equal(t, "g", args.GroupInfo.Name.L)
			require.EqualValues(t, 5, args.GroupInfo.Partitions)
			require.NotZero(t, args.GroupInfo.StartID)
		}
		e.pd.setHook(nil)
		for id := range conflict {
			require.NoError(t, e.pd.BatchDeleteAffinityGroups(context.Background(), []string{id}, true))
		}
	})

	t.Run("API disappears during rollback", func(t *testing.T) {
		rejected := false
		e.pd.setHook(afterProbe(func(op string) error {
			if op == opCreate {
				rejected = true
				return pdError("400 Bad Request")
			}
			if rejected {
				return pdError("404 Not Found")
			}
			return nil
		}))
		require.ErrorContains(t, e.tk.ExecToErr("create affinity table group g partitions 5 member_slots = 2"), "400 Bad Request")
		requireRolledBack(t, nil)
	})
}

func TestCancelAffinityTableGroupJobs(t *testing.T) {
	e := newTestEnv(t)
	const createSQL = "create affinity table group g partitions 3 member_slots = 2"

	// Cancel before the first step, and after groups are created in PD.
	for _, afterPDWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("create after PD write %v", afterPDWrite), func(t *testing.T) {
			e.pd.commitBeforeFail = 2
			e.pd.setHook(func(op string) error {
				if op == opCreate {
					return pdError("503 Service Unavailable")
				}
				return nil
			})
			cancelled := false
			e.onStep(model.ActionCreateAffinityTableGroup, func(job *model.Job) {
				if !cancelled && (!afterPDWrite || len(e.pd.snapshot()) > 0) {
					cancelled = true
					require.Equal(t, "successful", e.cancel(job))
				}
			})
			err := e.tk.ExecToErr(createSQL)
			require.True(t, cancelled)
			if afterPDWrite {
				// The result keeps the error that the job hit before.
				require.ErrorContains(t, err, "503 Service Unavailable")
			} else {
				require.ErrorContains(t, err, "[ddl:8214]")
			}
			require.Equal(t, model.JobStateRollbackDone, e.lastJob().State)
			e.requireNoGroup()
			require.Empty(t, e.pd.snapshot())
		})
	}
	e.pd.setHook(nil)
	e.onStep(model.ActionCreateAffinityTableGroup, func(*model.Job) {})
	e.tk.MustExec(createSQL)
	group := e.group("g")

	// A drop can be cancelled until the group is delete-only.
	var cancelState model.SchemaState
	var result string
	e.onStep(model.ActionDropAffinityTableGroup, func(job *model.Job) {
		if result == "" && job.SchemaState == cancelState {
			result = e.cancel(job)
		}
	})
	cancelState = model.StatePublic
	e.tk.MustGetErrCode("drop affinity table group g", errno.ErrCancelledDDLJob)
	require.Equal(t, "successful", result)
	require.Equal(t, group, e.group("g"))
	require.Equal(t, e.pdGroups(group), e.pd.snapshot())

	cancelState, result = model.StateDeleteOnly, ""
	e.tk.MustExec("drop affinity table group g")
	require.Contains(t, result, "[ddl:8226]")
	e.requireNoGroup()
	require.Empty(t, e.pd.snapshot())
}

func TestDropAffinityTableGroupMovesForward(t *testing.T) {
	e := newTestEnv(t)
	e.tk.MustExec("set global tidb_ddl_error_count_limit = 1")
	defer e.tk.MustExec("set global tidb_ddl_error_count_limit = default")
	e.tk.MustExec("create affinity table group g partitions 3 member_slots = 2")
	group := e.group("g")
	// The ranges of a group do not matter for dropping it.
	e.pd.ranges[e.ordinalID(group.ID, 1)] = nil

	// While the group is delete-only, statements with the same name wait for the
	// job instead of using the old group.
	type result struct {
		name string
		tk   *testkit.TestKit
		err  error
	}
	results := make(chan result, 3)
	started, failures := false, 0
	e.onStep(model.ActionDropAffinityTableGroup, func(job *model.Job) {
		if started || job.SchemaState != model.StateDeleteOnly {
			return
		}
		started = true
		require.Equal(t, model.StateDeleteOnly, e.group("g").State)
		for _, sql := range []string{
			"create affinity table group if not exists g partitions 3 member_slots = 4",
			"create affinity table group if not exists g partitions 3 member_slots = 5",
		} {
			go func() {
				tk := testkit.NewTestKit(t, e.store)
				results <- result{sql, tk, tk.ExecToErr(sql)}
			}()
		}
		go func() {
			tk := testkit.NewTestKit(t, e.store)
			// This job refers to the group that is already being dropped.
			sql := "drop affinity table group if exists g"
			results <- result{sql, tk, tk.ExecToErr(sql)}
		}()
		require.Eventually(t, func() bool {
			rows := testkit.NewTestKit(t, e.store).MustQuery("select count(*) from mysql.tidb_ddl_job").Rows()
			return rows[0][0] == "4"
		}, 10*time.Second, 10*time.Millisecond)
		// PD fails for longer than the error limit. A 404 response, which a
		// deletion takes for success, must not complete the job either.
		e.pd.setHook(func(string) error {
			if failures++; failures <= 12 {
				return pdError("503 Service Unavailable")
			} else if failures <= 14 {
				return pdError("404 Not Found")
			}
			return nil
		})
	})
	e.tk.MustExec("drop affinity table group g")
	require.True(t, started)
	warnings := 0
	for range 3 {
		res := <-results
		require.NoError(t, res.err, res.name)
		warnings += len(res.tk.Session().GetSessionVars().StmtCtx.GetWarnings())
	}
	// The concurrent creations also call the PD hook, so read this after they finish.
	require.Greater(t, failures, 14)
	// One creation succeeds. The other one finds the new group, and the second
	// drop finds that its group is gone.
	require.Equal(t, 2, warnings)
	recreated := e.group("g")
	require.NotEqual(t, group.ID, recreated.ID)
	require.Equal(t, model.StatePublic, recreated.State)
	require.Equal(t, e.pdGroups(recreated), e.pd.snapshot())
}

func TestAffinityTableGroupOwnerChange(t *testing.T) {
	e := newTestEnv(t)
	resigned := false
	resignOnce := func(job *model.Job) {
		if !resigned && job.State != model.JobStateQueueing {
			resigned = true
			require.NoError(t, e.dom.DDL().OwnerManager().ResignOwner(context.Background()))
		}
	}
	// PD commits some groups, but the owner loses the responses and then its role.
	e.pd.commitBeforeFail = 2
	e.pd.setHook(func(op string) error {
		if op == opCreate && !resigned {
			return context.DeadlineExceeded
		}
		return nil
	})
	e.onStep(model.ActionCreateAffinityTableGroup, resignOnce)
	e.tk.MustExec("create affinity table group g partitions 3 member_slots = 2")
	require.True(t, resigned)
	group := e.group("g")
	require.Equal(t, e.pdGroups(group), e.pd.snapshot())

	resigned = false
	e.onStep(model.ActionDropAffinityTableGroup, func(job *model.Job) {
		if job.SchemaState == model.StateDeleteOnly {
			resignOnce(job)
		}
	})
	e.tk.MustExec("drop affinity table group g")
	require.True(t, resigned)
	e.requireNoGroup()
	require.Empty(t, e.pd.snapshot())
}

func TestAffinityTableGroupIDBudget(t *testing.T) {
	e := newTestEnv(t)
	advanceTo := func(id int64) {
		require.NoError(t, kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), e.store, true,
			func(_ context.Context, txn kv.Transaction) error {
				_, err := meta.NewMutator(txn).AdvanceGlobalIDs(int(id - e.globalID()))
				return err
			}))
	}
	// Leave room for one group with 1000 physical IDs, but not for two.
	advanceTo(vardef.DefTiDBAffinityTableGroupMaxGlobalID - 1500)
	before := e.globalID()
	e.tk.MustGetErrCode("create affinity table group g partitions 2 member_slots = 1000", errno.ErrAffinityTableGroupIDBudget)
	require.Equal(t, before, e.globalID())

	// Submit all jobs in one batch. The group that does not fit must not fail the others.
	sqls := []string{
		"create table t1 (a int)",
		"create affinity table group g1 partitions 1 member_slots = 1000",
		"create affinity table group g2 partitions 1 member_slots = 1000",
		"create table t2 (a int)",
	}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", func(ch chan *ddl.JobWrapper) {
		// Do not use require, which would stop the submitter and hang the statements.
		assert.Eventually(t, func() bool { return len(ch) == len(sqls)-1 || e.globalID() != before }, 10*time.Second, time.Millisecond)
	})
	errs := make([]error, len(sqls))
	var wg sync.WaitGroup
	for i, sql := range sqls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk := testkit.NewTestKit(t, e.store)
			tk.MustExec("use test")
			errs[i] = tk.ExecToErr(sql)
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[3])
	require.Len(t, e.dom.InfoSchema().AllAffinityTableGroups(), 1)
	failed := errs[1]
	if failed == nil {
		failed = errs[2]
	}
	// DDLExec reports 8028 instead if the other group has already changed the schema version.
	require.Error(t, failed)
	require.Regexp(t, `^\[(ddl:8283|domain:8028)\]`, failed.Error())

	// Raising the limit allows new groups again, up to half of the global IDs.
	sql := "create affinity table group g partitions 2 member_slots = 1000"
	require.ErrorContains(t, e.tk.ExecToErr(sql), "tidb_affinity_table_group_max_global_id = 2147483648")
	e.tk.MustExec("set global tidb_affinity_table_group_max_global_id = 18446744073709551615")
	e.tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1292 Truncated incorrect tidb_affinity_table_group_max_global_id value: '18446744073709551615'"))
	e.tk.MustQuery("select @@global.tidb_affinity_table_group_max_global_id").Check(testkit.Rows("140737488355328"))
	e.tk.MustExec(sql)

	// The maximum still blocks new groups, but not other DDL.
	advanceTo(vardef.MaxTiDBAffinityTableGroupMaxGlobalID - 1500)
	e.tk.MustGetErrCode("create affinity table group h partitions 2 member_slots = 1000", errno.ErrAffinityTableGroupIDBudget)
	e.tk.MustExec("create table t3 (a int)")
}
