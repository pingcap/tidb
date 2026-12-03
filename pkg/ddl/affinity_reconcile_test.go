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
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
)

type reconcilePDClient struct {
	pdhttp.Client
	mu                    sync.Mutex
	groups                map[string]*pdhttp.AffinityGroupState
	ranges                map[string][]pdhttp.AffinityGroupKeyRange
	getAllErr             error
	getAllCalls           int
	getLabelRulesErr      error
	getLabelRulesCalls    int
	createErr             error
	createCalls           [][]string
	deleteErr             error
	deleteErrOnceOn       string
	deleteBatches         [][]string
	onAfterCreate         func(ids []string)
	onBeforeCreate        func(ids []string)
	onBeforeDelete        func(ids []string)
	onBeforeGetLabelRules func(ruleIDs []string)
}

func newReconcilePDClient() *reconcilePDClient {
	return &reconcilePDClient{
		groups: make(map[string]*pdhttp.AffinityGroupState),
		ranges: make(map[string][]pdhttp.AffinityGroupKeyRange),
	}
}

func encodePhysicalTableRange(codec tikv.Codec, physicalID int64) pdhttp.AffinityGroupKeyRange {
	startKey := tablecodec.EncodeTablePrefix(physicalID)
	endKey := tablecodec.EncodeTablePrefix(physicalID + 1)
	if codec != nil {
		startKey, endKey = codec.EncodeRegionRange(startKey, endKey)
	}
	return pdhttp.AffinityGroupKeyRange{
		StartKey: startKey,
		EndKey:   endKey,
	}
}

func cloneTestKeyRanges(ranges []pdhttp.AffinityGroupKeyRange) []pdhttp.AffinityGroupKeyRange {
	if ranges == nil {
		return nil
	}
	cloned := make([]pdhttp.AffinityGroupKeyRange, len(ranges))
	for i, r := range ranges {
		cloned[i] = pdhttp.AffinityGroupKeyRange{
			StartKey: slices.Clone(r.StartKey),
			EndKey:   slices.Clone(r.EndKey),
		}
	}
	return cloned
}

func parseTestGroupPhysicalID(tail string) (int64, bool) {
	if rawTblID, ok := strings.CutPrefix(tail, "t_"); ok {
		tid, err := strconv.ParseInt(rawTblID, 10, 64)
		if err != nil || tid <= 0 {
			return 0, false
		}
		return tid, true
	}
	if rawPart, ok := strings.CutPrefix(tail, "pt_"); ok {
		rawTblID, rawPartID, found := strings.Cut(rawPart, "_p")
		if !found {
			return 0, false
		}
		tid, err1 := strconv.ParseInt(rawTblID, 10, 64)
		pid, err2 := strconv.ParseInt(rawPartID, 10, 64)
		if err1 != nil || err2 != nil || tid <= 0 || pid <= 0 {
			return 0, false
		}
		return pid, true
	}
	return 0, false
}

func defaultRangesForSeededGroupID(id string) []pdhttp.AffinityGroupKeyRange {
	if rest, ok := strings.CutPrefix(id, "_tidb_ks"); ok {
		ksRaw, tail, found := strings.Cut(rest, "_")
		if found {
			if ksID, err := strconv.ParseUint(ksRaw, 10, 24); err == nil {
				if ksCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: uint32(ksID)},
				}); err == nil {
					if physicalID, ok := parseTestGroupPhysicalID(tail); ok {
						return []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(ksCodec, physicalID)}
					}
				}
			}
		}
	}
	if tail, ok := strings.CutPrefix(id, "_tidb_"); ok {
		if physicalID, ok := parseTestGroupPhysicalID(tail); ok {
			v1Codec := tikv.NewCodecV1(tikv.ModeTxn)
			return []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(v1Codec, physicalID)}
		}
	}
	return []pdhttp.AffinityGroupKeyRange{{StartKey: []byte("custom_a"), EndKey: []byte("custom_b")}}
}

func (c *reconcilePDClient) seedGroup(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		ranges := defaultRangesForSeededGroupID(id)
		c.groups[id] = &pdhttp.AffinityGroupState{
			AffinityGroup: pdhttp.AffinityGroup{ID: id},
			RangeCount:    len(ranges),
		}
		c.ranges[id] = ranges
	}
}

func (c *reconcilePDClient) seedGroupWithRanges(id string, ranges []pdhttp.AffinityGroupKeyRange, policy string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[id] = &pdhttp.AffinityGroupState{
		AffinityGroup: pdhttp.AffinityGroup{
			ID:            id,
			BalancePolicy: policy,
		},
		RangeCount: len(ranges),
	}
	c.ranges[id] = cloneTestKeyRanges(ranges)
}

func (c *reconcilePDClient) seedGroupWithoutLabelRule(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[id] = &pdhttp.AffinityGroupState{
		AffinityGroup: pdhttp.AffinityGroup{ID: id},
		RangeCount:    1,
	}
	delete(c.ranges, id)
}

func (c *reconcilePDClient) hasGroup(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.groups[id]
	return ok
}

func (c *reconcilePDClient) groupPolicy(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st, ok := c.groups[id]; ok {
		return st.BalancePolicy
	}
	return ""
}

func (c *reconcilePDClient) deleteGroupDirect(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		delete(c.groups, id)
		delete(c.ranges, id)
	}
}

func (c *reconcilePDClient) CreateAffinityGroups(_ context.Context, groups map[string][]pdhttp.AffinityGroupKeyRange, _ ...pdhttp.CreateAffinityGroupsOption) (map[string]*pdhttp.AffinityGroupState, error) {
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	c.mu.Lock()
	beforeHook := c.onBeforeCreate
	c.mu.Unlock()
	if beforeHook != nil {
		beforeHook(ids)
	}

	c.mu.Lock()
	c.createCalls = append(c.createCalls, slices.Clone(ids))
	if c.createErr != nil {
		err := c.createErr
		c.mu.Unlock()
		return nil, err
	}
	res := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id, ranges := range groups {
		if _, exists := c.groups[id]; !exists {
			c.groups[id] = &pdhttp.AffinityGroupState{
				AffinityGroup: pdhttp.AffinityGroup{ID: id},
				RangeCount:    len(ranges),
			}
			c.ranges[id] = cloneTestKeyRanges(ranges)
		}
		res[id] = c.groups[id]
	}
	afterHook := c.onAfterCreate
	c.mu.Unlock()

	if afterHook != nil {
		afterHook(ids)
	}
	return res, nil
}

func (c *reconcilePDClient) BatchDeleteAffinityGroups(_ context.Context, ids []string, _ bool) error {
	c.mu.Lock()
	beforeHook := c.onBeforeDelete
	c.mu.Unlock()
	if beforeHook != nil {
		beforeHook(slices.Clone(ids))
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.deleteBatches = append(c.deleteBatches, slices.Clone(ids))
	if c.deleteErr != nil {
		return c.deleteErr
	}
	if c.deleteErrOnceOn != "" {
		for _, id := range ids {
			if id == c.deleteErrOnceOn {
				c.deleteErrOnceOn = ""
				return fmt.Errorf("injected batch delete failure on %s", id)
			}
		}
	}
	for _, id := range ids {
		delete(c.groups, id)
		delete(c.ranges, id)
	}
	return nil
}

func (c *reconcilePDClient) GetAffinityGroups(_ context.Context, ids []string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := make(map[string]*pdhttp.AffinityGroupState, len(ids))
	for _, id := range ids {
		if st, ok := c.groups[id]; ok {
			copied := *st
			res[id] = &copied
		}
	}
	return res, nil
}

func (c *reconcilePDClient) UpdateAffinityGroupPolicies(_ context.Context, ids []string, policy string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := make(map[string]*pdhttp.AffinityGroupState, len(ids))
	for _, id := range ids {
		if st, ok := c.groups[id]; ok {
			st.BalancePolicy = policy
			copied := *st
			res[id] = &copied
		}
	}
	return res, nil
}

func (c *reconcilePDClient) GetAffinityGroupsByPrefix(_ context.Context, prefix string) (map[string]*pdhttp.AffinityGroupState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getAllCalls++
	if c.getAllErr != nil {
		return nil, c.getAllErr
	}
	res := make(map[string]*pdhttp.AffinityGroupState, len(c.groups))
	for id, st := range c.groups {
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		copied := *st
		res[id] = &copied
	}
	return res, nil
}

func (c *reconcilePDClient) GetRegionLabelRulesByIDs(_ context.Context, ruleIDs []string) ([]*pdhttp.LabelRule, error) {
	c.mu.Lock()
	beforeHook := c.onBeforeGetLabelRules
	c.mu.Unlock()
	if beforeHook != nil {
		beforeHook(slices.Clone(ruleIDs))
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.getLabelRulesCalls++
	if c.getLabelRulesErr != nil {
		return nil, c.getLabelRulesErr
	}
	rules := make([]*pdhttp.LabelRule, 0, len(ruleIDs))
	for _, ruleID := range ruleIDs {
		groupID, ok := strings.CutPrefix(ruleID, "affinity_group/")
		if !ok {
			continue
		}
		ranges, exists := c.ranges[groupID]
		if !exists {
			continue
		}
		data := make([]any, len(ranges))
		for i, r := range ranges {
			data[i] = map[string]any{
				"start_key": hex.EncodeToString(r.StartKey),
				"end_key":   hex.EncodeToString(r.EndKey),
			}
		}
		rules = append(rules, &pdhttp.LabelRule{
			ID:       ruleID,
			RuleType: "key-range",
			Data:     data,
		})
	}
	return rules, nil
}

func insertFakeDDLJobRow(t *testing.T, tk *testkit.TestKit, jobID int64, jobType model.ActionType, schemaIDs, tableIDs string) {
	t.Helper()
	tk.MustExec("insert into mysql.tidb_ddl_job (job_id, reorg, schema_ids, table_ids, job_meta, type, processing) values (?, 0, ?, ?, '', ?, 0)",
		jobID, schemaIDs, tableIDs, int(jobType))
}

func deleteFakeDDLJob(t *testing.T, tk *testkit.TestKit, jobID int64) {
	t.Helper()
	tk.MustExec("delete from mysql.tidb_ddl_job where job_id = ?", jobID)
}

func setupReconcileTest(t *testing.T) (kv.Storage, *domain.Domain, *testkit.TestKit, *reconcilePDClient) {
	t.Helper()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	cli := newReconcilePDClient()
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	return store, dom, tk, cli
}

func TestAffinityReconcileRepairAndUnsupportedPD(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	tk.MustExec("create table t1(a int) affinity='table'")
	tk.MustExec("create table tp1(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")

	t1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tp1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp1"))
	require.NoError(t, err)

	codec := store.GetCodec()
	t1Group := ddl.GetTableAffinityGroupID(codec, t1.Meta().ID)
	p0Group := ddl.GetPartitionAffinityGroupID(codec, tp1.Meta().ID, tp1.Meta().Partition.Definitions[0].ID)
	p1Group := ddl.GetPartitionAffinityGroupID(codec, tp1.Meta().ID, tp1.Meta().Partition.Definitions[1].ID)

	// Simulate PD losing groups; reconcile must recreate them.
	cli.deleteGroupDirect(t1Group, p0Group)
	require.False(t, cli.hasGroup(t1Group))
	require.False(t, cli.hasGroup(p0Group))
	require.True(t, cli.hasGroup(p1Group))

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(t1Group))
	require.True(t, cli.hasGroup(p0Group))
	require.True(t, cli.hasGroup(p1Group))

	// Old PD returning 404 unsupported must short-circuit at T1 after 1 PD RPC
	// with 0 CreateAffinityGroups calls and 0 tidb_ddl_job queries.
	cli.mu.Lock()
	cli.getAllErr = fmt.Errorf("request pd http api failed with status: '404 Not Found', body: '404 page not found'")
	cli.getAllCalls = 0
	cli.createCalls = nil
	cli.mu.Unlock()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	defer testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	require.Equal(t, 1, cli.getAllCalls)
	require.Empty(t, cli.createCalls)
	cli.mu.Unlock()
}

func TestAffinityReconcileTwoRoundOwnerSwitchAndDeleteBatching(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	orphans := make([]string, 105)
	for i := range orphans {
		orphans[i] = ddl.GetTableAffinityGroupID(codec, int64(900001+i))
	}
	slices.Sort(orphans)
	cli.seedGroup(orphans...)

	// Round 1: orphans are recorded as suspect, none deleted yet.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphans[0]))
	require.True(t, cli.hasGroup(orphans[104]))

	// Owner retirement clears suspectOrphans, so the next round is treated as Round 1 again.
	ddl.ClearAffinityReconcilerForTest(dom.DDL())
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphans[0]))
	require.True(t, cli.hasGroup(orphans[104]))

	// Round 2 chunks into [100, 5]; fail chunk 2 after chunk 1 succeeds.
	cli.mu.Lock()
	cli.deleteErrOnceOn = orphans[100]
	cli.deleteBatches = nil
	cli.mu.Unlock()
	err := ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
	require.Error(t, err)
	cli.mu.Lock()
	require.Len(t, cli.deleteBatches, 2)
	require.Len(t, cli.deleteBatches[0], 100)
	require.Equal(t, orphans[100:], cli.deleteBatches[1])
	cli.deleteBatches = nil
	cli.mu.Unlock()
	require.False(t, cli.hasGroup(orphans[0]))
	require.False(t, cli.hasGroup(orphans[99]))
	require.True(t, cli.hasGroup(orphans[100]))
	require.True(t, cli.hasGroup(orphans[104]))

	// Round 3: failed chunk stayed in suspectOrphans and succeeds on the next pass.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	require.Equal(t, [][]string{orphans[100:]}, cli.deleteBatches)
	cli.mu.Unlock()
	for _, id := range orphans {
		require.False(t, cli.hasGroup(id))
	}
}

func TestAffinityReconcileKeyspaceIsolation(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)

	ks42, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
	})
	require.NoError(t, err)
	ks43, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 43},
	})
	require.NoError(t, err)

	activeCodec := store.GetCodec()
	if kerneltype.IsNextGen() {
		restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{Codec: ks42})
		t.Cleanup(restore)
		activeCodec = ks42
	}

	ownOrphanTable := ddl.GetTableAffinityGroupID(activeCodec, 880001)
	ownOrphanPart := ddl.GetPartitionAffinityGroupID(activeCodec, 880002, 880003)
	thirdParty := "custom_app_group_1"
	otherClassic := "_tidb_t_880004"
	otherKS := "_tidb_ks43_t_880005"
	if kerneltype.IsNextGen() {
		otherKS = ddl.GetTableAffinityGroupID(ks43, 880005)
	}

	cli.seedGroup(ownOrphanTable, ownOrphanPart, thirdParty, otherKS)
	if kerneltype.IsNextGen() {
		cli.seedGroup(otherClassic)
	} else {
		// In Classic mode, NextGen-prefixed groups must never be touched.
		cli.seedGroup("_tidb_ks42_t_880006")
	}

	// Two rounds delete ONLY current namespace orphans.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	require.False(t, cli.hasGroup(ownOrphanTable))
	require.False(t, cli.hasGroup(ownOrphanPart))
	require.True(t, cli.hasGroup(thirdParty), "third-party group must never be deleted")
	require.True(t, cli.hasGroup(otherKS), "other keyspace group must never be deleted")
	if kerneltype.IsNextGen() {
		require.True(t, cli.hasGroup(otherClassic), "classic group must never be deleted by NextGen keyspace")
	} else {
		require.True(t, cli.hasGroup("_tidb_ks42_t_880006"), "NextGen keyspace group must never be deleted by Classic TiDB")

		// Classic mode configured with an API V2 keyspace writes unprefixed _tidb_t_* IDs,
		// so reconciler must skip rather than delete across shared-PD keyspaces.
		classicKSOrphan := "_tidb_t_880099"
		cli.seedGroup(classicKSOrphan)
		restoreKS := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{Codec: ks42})
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		restoreKS()
		require.True(t, cli.hasGroup(classicKSOrphan), "Classic + API V2 keyspace guard must skip reconciliation")
	}
}

func TestAffinityReconcileProtectsPendingGCDeleteRange(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	// Table and partition in mysql.gc_delete_range (pending GC).
	pendingTblID := int64(910001)
	pendingPartParentID := int64(910002)
	pendingPartID := int64(910003)
	// Table only in mysql.gc_delete_range_done (already GC'ed, NOT protected).
	doneTblID := int64(910004)

	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99001, 1, hex.EncodeToString(tablecodec.EncodeTablePrefix(pendingTblID)), hex.EncodeToString(tablecodec.EncodeTablePrefix(pendingTblID+1)), uint64(100))
	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99002, 1, hex.EncodeToString(tablecodec.EncodeTablePrefix(pendingPartID)), hex.EncodeToString(tablecodec.EncodeTablePrefix(pendingPartID+1)), uint64(100))
	tk.MustExec("insert into mysql.gc_delete_range_done (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99003, 1, hex.EncodeToString(tablecodec.EncodeTablePrefix(doneTblID)), hex.EncodeToString(tablecodec.EncodeTablePrefix(doneTblID+1)), uint64(100))
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.gc_delete_range where job_id in (99001, 99002)")
		tk.MustExec("delete from mysql.gc_delete_range_done where job_id = 99003")
	})

	pendingTblGroup := ddl.GetTableAffinityGroupID(codec, pendingTblID)
	pendingPartGroup := ddl.GetPartitionAffinityGroupID(codec, pendingPartParentID, pendingPartID)
	doneTblGroup := ddl.GetTableAffinityGroupID(codec, doneTblID)
	cli.seedGroup(pendingTblGroup, pendingPartGroup, doneTblGroup)

	// Two rounds: pending GC groups stay protected; gc_delete_range_done group is deleted.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	require.True(t, cli.hasGroup(pendingTblGroup))
	require.True(t, cli.hasGroup(pendingPartGroup))
	require.False(t, cli.hasGroup(doneTblGroup))
}

func TestAffinityReconcileProtectsInFlightDDLAndConcurrentCommit(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner: func() bool { return true },
	})
	t.Cleanup(restore)

	// Stop DDL owner scheduler so synthetic jobs in mysql.tidb_ddl_job stay in-flight.
	require.NoError(t, dom.DDL().Stop())

	// 1. In-flight CREATE TABLE, TRUNCATE TABLE ("old,new"), TRUNCATE PARTITION, RECOVER TABLE.
	createGroup := ddl.GetTableAffinityGroupID(codec, 920001)
	truncOldGroup := ddl.GetTableAffinityGroupID(codec, 920002)
	truncNewGroup := ddl.GetTableAffinityGroupID(codec, 920003)
	truncPartNewGroup := ddl.GetPartitionAffinityGroupID(codec, 920004, 920005)
	recoverGroup := ddl.GetTableAffinityGroupID(codec, 920006)
	realOrphan := ddl.GetTableAffinityGroupID(codec, 920099)

	cli.seedGroup(createGroup, truncOldGroup, truncNewGroup, truncPartNewGroup, recoverGroup, realOrphan)

	inFlightRows := []struct {
		id       int64
		tp       model.ActionType
		tableIDs string
	}{
		{id: 880001, tp: model.ActionCreateTable, tableIDs: "920001"},
		{id: 880002, tp: model.ActionTruncateTable, tableIDs: "920002,920003"},
		{id: 880003, tp: model.ActionTruncateTablePartition, tableIDs: "920004"},
		{id: 880004, tp: model.ActionRecoverTable, tableIDs: "920006"},
	}
	for _, r := range inFlightRows {
		insertFakeDDLJobRow(t, tk, r.id, r.tp, "1", r.tableIDs)
		jobID := r.id
		t.Cleanup(func() { deleteFakeDDLJob(t, tk, jobID) })
	}

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	require.True(t, cli.hasGroup(createGroup))
	require.True(t, cli.hasGroup(truncOldGroup))
	require.True(t, cli.hasGroup(truncNewGroup))
	require.True(t, cli.hasGroup(truncPartNewGroup))
	require.True(t, cli.hasGroup(recoverGroup))
	require.False(t, cli.hasGroup(realOrphan))

	// 2. SQL-enqueued ActionCreateTables with table_ids="0" suppresses orphan deletion.
	batchOrphan := ddl.GetTableAffinityGroupID(codec, 920098)
	cli.seedGroup(batchOrphan)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	insertFakeDDLJobRow(t, tk, 880005, model.ActionCreateTables, "1", "0")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(batchOrphan), "table_ids='0' must suppress orphan deletion")
	deleteFakeDDLJob(t, tk, 880005)
	// First round after suppression must not delete batchOrphan because suspects were reset.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(batchOrphan))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(batchOrphan))

	// 3. FlashbackCluster skips the entire round and resets suspects.
	flashbackOrphan := ddl.GetTableAffinityGroupID(codec, 920100)
	cli.seedGroup(flashbackOrphan)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	insertFakeDDLJobRow(t, tk, 880006, model.ActionFlashbackCluster, "0", "0")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(flashbackOrphan))
	deleteFakeDDLJob(t, tk, 880006)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(flashbackOrphan))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(flashbackOrphan))
}

func TestAffinityReconcileReverseLifecycleConcurrentCommit(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	// Scenario B: DROP TABLE commits right after tidb_ddl_job read inside loadReconcileSnapshot ->
	// single-txn StartTS = S keeps InfoSchema and gc_delete_range consistent without tearing.
	tk.MustExec("create table t_drop_race(a int) affinity='table'")
	tDrop, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_drop_race"))
	require.NoError(t, err)
	dropGroupID := ddl.GetTableAffinityGroupID(codec, tDrop.Meta().ID)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var droppedOnce atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs", func() {
		if droppedOnce.CompareAndSwap(false, true) {
			tk2.MustExec("drop table t_drop_race")
		}
	})

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, droppedOnce.Load())
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(dropGroupID), "table dropped concurrently with snapshot must stay protected")

	// Scenario A: CREATE TABLE creates its PD group and pauses BEFORE the job finishes;
	// reconciler reads that group in T1, then CREATE finishes before snapshot S so InfoSchema protects it.
	pdGroupCreatedCh := make(chan string, 1)
	releaseCreateCh := make(chan struct{})
	releaseCreate := sync.OnceFunc(func() { close(releaseCreateCh) })
	createDoneCh := make(chan error, 1)
	var pausedOnce atomic.Bool
	cli.mu.Lock()
	cli.onAfterCreate = func(ids []string) {
		if pausedOnce.CompareAndSwap(false, true) && len(ids) == 1 {
			pdGroupCreatedCh <- ids[0]
			<-releaseCreateCh
		}
	}
	cli.mu.Unlock()
	t.Cleanup(func() {
		releaseCreate()
		cli.mu.Lock()
		cli.onAfterCreate = nil
		cli.mu.Unlock()
	})

	go func() {
		_, execErr := tk2.Exec("create table t_create_race(a int) affinity='table'")
		createDoneCh <- execErr
	}()

	createGroupID := <-pdGroupCreatedCh
	require.True(t, cli.hasGroup(createGroupID), "PD group must exist before T1 snapshot")

	var releasedOnce atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadPD", func() {
		if releasedOnce.CompareAndSwap(false, true) {
			releaseCreate()
			require.NoError(t, <-createDoneCh)
		}
	})

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, releasedOnce.Load())
	require.True(t, cli.hasGroup(createGroupID), "table created before snapshot S must stay protected by InfoSchema")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(createGroupID))
}

func TestAffinityReconcileConcurrentRecoverTablePreservesGroupAndPolicy(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	safePoint := time.Now().Add(-time.Hour).Format("20060102-15:04:05 -0700")
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.tidb where variable_name = 'tikv_gc_safe_point'")
	})

	t.Run("recover commits during atomic snapshot without backward-transition tearing", func(t *testing.T) {
		tk.MustExec("create table t_rec_snap(a int) affinity='table'")
		tk.MustExec("alter table t_rec_snap affinity_policy='fixed'")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_rec_snap"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
		require.Equal(t, "fixed", cli.groupPolicy(groupID))
		tk.MustExec("drop table t_rec_snap")

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		var recovered atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs", func() {
			if recovered.CompareAndSwap(false, true) {
				tk2.MustExec("recover table t_rec_snap")
			}
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, recovered.Load())
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, cli.hasGroup(groupID), "recovered table group must never be deleted")
		require.Equal(t, "fixed", cli.groupPolicy(groupID), "recovered table custom policy must remain intact")
	})

	t.Run("recover commits before delete gate after prior suspect observation", func(t *testing.T) {
		tk.MustExec("create table t_rec_gate(a int)")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_rec_gate"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)

		// Round 1: leftover PD group for t_rec_gate (AFFINITY='') enters suspectOrphans.
		cli.seedGroup(groupID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		// Round 2: groupID enters toDelete, then before delete gate acquires pdGate,
		// t_rec_gate enables affinity + custom policy, drops, and recovers.
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		var recovered atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			if recovered.CompareAndSwap(false, true) {
				tk2.MustExec("alter table t_rec_gate affinity='table'")
				tk2.MustExec("alter table t_rec_gate affinity_policy='fixed'")
				tk2.MustExec("drop table t_rec_gate")
				tk2.MustExec("recover table t_rec_gate")
			}
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, recovered.Load())
		require.True(t, cli.hasGroup(groupID), "gate recheck must preserve recovered active table's PD group")
		require.Equal(t, "fixed", cli.groupPolicy(groupID), "custom AFFINITY_POLICY must not be lost")

		// Subsequent clean round also keeps the recovered group and policy intact.
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, cli.hasGroup(groupID))
		require.Equal(t, "fixed", cli.groupPolicy(groupID))
	})
}

func TestAffinityReconcileLaggingInfoCacheFailsClosed(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, 10*time.Minute)
	cli := newReconcilePDClient()
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_lag(a int)")
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_lag"))
	require.NoError(t, err)

	orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 925001)
	cli.seedGroup(orphanID)

	// Round 1 marks orphanID suspect.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// Advance KV schema version + non-empty SchemaDiff without updating InfoCache (simulating SyncLoop lag).
	var schVer int64
	adminCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnAdmin)
	require.NoError(t, kv.RunInNewTxn(adminCtx, store, true, func(_ context.Context, txn kv.Transaction) error {
		mu := meta.NewMutator(txn)
		var genErr error
		schVer, genErr = mu.GenSchemaVersion()
		if genErr != nil {
			return genErr
		}
		return mu.SetSchemaDiff(&model.SchemaDiff{
			Version:  schVer,
			Type:     model.ActionModifyTableComment,
			SchemaID: dbInfo.ID,
			TableID:  tbl.Meta().ID,
		})
	}))
	require.Less(t, dom.InfoSchema().SchemaMetaVersion(), schVer)

	// Lagging InfoCache must fail closed (nil error, no Reload(), resets suspects).
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.Less(t, dom.InfoSchema().SchemaMetaVersion(), schVer, "reconcileOnce must not call Reload()")
	require.True(t, cli.hasGroup(orphanID))

	// Cancelled context exits immediately without calling PD.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	cli.mu.Lock()
	callsBefore := cli.getAllCalls
	cli.mu.Unlock()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(cancelledCtx, dom.DDL(), tk.Session()))
	cli.mu.Lock()
	require.Equal(t, callsBefore, cli.getAllCalls)
	cli.mu.Unlock()

	// Catch up InfoCache; orphanID must still require 2 consecutive clean rounds because lagging round reset suspects.
	require.NoError(t, dom.Reload())
	require.Equal(t, schVer, dom.InfoSchema().SchemaMetaVersion())
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID), "orphan must survive 1st clean round after lagging InfoCache reset")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID))
}

func TestAffinityReconcileSteadyStateSkipsGCRangeAndBatchesRepair(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	// 1. Steady state (pdGroups == expectedGroups) must NOT scan mysql.gc_delete_range or query PD label rules.
	tk.MustExec("create table t_steady(a int) affinity='table'")
	cli.mu.Lock()
	cli.getLabelRulesCalls = 0
	cli.mu.Unlock()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")
	cli.mu.Lock()
	require.Zero(t, cli.getLabelRulesCalls)
	cli.mu.Unlock()

	// 2. >100 missing partition groups are repaired in chunks of <= 100.
	partDefs := make([]string, 0, 120)
	for i := range 120 {
		partDefs = append(partDefs, fmt.Sprintf("partition p%d values less than (%d)", i, (i+1)*10))
	}
	tk.MustExec(fmt.Sprintf("create table tp_many(a int) affinity='partition' partition by range(a) (%s)", strings.Join(partDefs, ", ")))
	tpMany, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp_many"))
	require.NoError(t, err)
	require.Len(t, tpMany.Meta().Partition.Definitions, 120)

	missingIDs := make([]string, 0, 120)
	for _, def := range tpMany.Meta().Partition.Definitions {
		missingIDs = append(missingIDs, ddl.GetPartitionAffinityGroupID(codec, tpMany.Meta().ID, def.ID))
	}
	cli.deleteGroupDirect(missingIDs...)
	cli.mu.Lock()
	cli.createCalls = nil
	cli.mu.Unlock()

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	require.Len(t, cli.createCalls, 2)
	require.Len(t, cli.createCalls[0], 100)
	require.Len(t, cli.createCalls[1], 20)
	cli.mu.Unlock()
	for _, id := range missingIDs {
		require.True(t, cli.hasGroup(id))
	}
}

func TestAffinityReconcileFailClosedAndAlterFallback(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	orphanID := ddl.GetTableAffinityGroupID(codec, 930001)
	cli.seedGroup(orphanID)

	// 1. tidb_ddl_job query error -> fail-closed, 0 deletions, invalidates prior suspects.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")
	require.True(t, cli.hasGroup(orphanID))

	// 1st clean round after tidb_ddl_job error must NOT delete orphanID (suspects were reset),
	// and re-seeds orphanID into suspectOrphans for the next check.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// 2. gc_delete_range query error -> fail-closed, 0 deletions, invalidates prior suspects.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")
	require.True(t, cli.hasGroup(orphanID))

	// 3. Repair failure aborts round, does NOT delete prior suspect orphan, and resets suspects.
	tk.MustExec("create table t_repair_err(a int) affinity='table'")
	tRepairErr, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_repair_err"))
	require.NoError(t, err)
	repairGroupID := ddl.GetTableAffinityGroupID(codec, tRepairErr.Meta().ID)

	// Round 1 observes orphanID while repairGroupID is still healthy.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// Round 2 fails PD CreateAffinityGroups when repairGroupID is missing.
	cli.deleteGroupDirect(repairGroupID)
	cli.mu.Lock()
	cli.createErr = fmt.Errorf("request pd http api failed with status: '%d Bad Request', body: 'injected repair failure'", http.StatusBadRequest)
	cli.deleteBatches = nil
	cli.mu.Unlock()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.createErr = nil
	require.Empty(t, cli.deleteBatches, "repair failure must abort round before orphan deletion")
	cli.mu.Unlock()
	require.True(t, cli.hasGroup(orphanID))

	// 4. ALTER TABLE ... AFFINITY = '' with PD delete failure -> DDL still succeeds, reconcile cleans up.
	tk.MustExec("create table t_alter(a int) affinity='table'")
	tAlter, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_alter"))
	require.NoError(t, err)
	alterGroupID := ddl.GetTableAffinityGroupID(codec, tAlter.Meta().ID)
	require.True(t, cli.hasGroup(alterGroupID))

	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'")
	cli.mu.Unlock()
	tk.MustExec("alter table t_alter affinity=''")
	require.True(t, cli.hasGroup(alterGroupID))

	// Recover PD: Round 3 repairs repairGroupID and does NOT delete orphanID yet (suspects were reset by repair failure);
	// Round 4 confirms two consecutive clean rounds and deletes both alterGroupID and orphanID.
	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(repairGroupID))
	require.True(t, cli.hasGroup(alterGroupID))
	require.True(t, cli.hasGroup(orphanID), "orphan must survive 1st clean round after repair failure reset")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(alterGroupID))
	require.False(t, cli.hasGroup(orphanID))
}

func TestAffinityReconcileSuppressesRepairDuringAlterAffinity(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	tk.MustExec("create table t_mut(a int) affinity='table'")
	tMut, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_mut"))
	require.NoError(t, err)
	groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tMut.Meta().ID)

	restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner: func() bool { return true },
	})
	t.Cleanup(restore)
	require.NoError(t, dom.DDL().Stop())
	cli.deleteGroupDirect(groupID)
	insertFakeDDLJobRow(t, tk, 880010, model.ActionAlterTableAffinity, "1", fmt.Sprint(tMut.Meta().ID))
	t.Cleanup(func() { deleteFakeDDLJob(t, tk, 880010) })

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(groupID), "reconcile must suppress repair while ALTER AFFINITY is in-flight")
}

func TestAffinityReconcileRepairPreventsZombieResurrection(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutation  string
		expectHas bool
	}{
		{name: "alter affinity off after snapshot", mutation: "alter table t_zombie affinity=''", expectHas: false},
		{name: "drop table after snapshot", mutation: "drop table t_zombie", expectHas: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddlutil.EmulatorGCDisable()
			t.Cleanup(ddlutil.EmulatorGCEnable)

			store, dom, tk, cli := setupReconcileTest(t)
			tk.MustExec("create table t_zombie(a int) affinity='table'")
			tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_zombie"))
			require.NoError(t, err)
			groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
			cli.deleteGroupDirect(groupID)
			require.False(t, cli.hasGroup(groupID))

			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			var mutated atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadInfoSchema", func() {
				if mutated.CompareAndSwap(false, true) {
					tk2.MustExec(tc.mutation)
				}
			})

			require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
			require.True(t, mutated.Load())
			require.Equal(t, tc.expectHas, cli.hasGroup(groupID), "repair must not resurrect a group disabled or dropped after initial snapshot")
		})
	}
}

func TestAffinityReconcileEmptyPDSkipsGCRangeAndResetsSuspects(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	// Seed an orphan and mark it suspect in round 1.
	orphanID := ddl.GetTableAffinityGroupID(codec, 940001)
	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// Remove all PD groups; with len(pdGroups)==0, reconcile must clear suspectOrphans
	// and skip scanning gc_delete_range (even if configured to fail).
	cli.deleteGroupDirect(orphanID)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")

	// Re-seeding orphanID requires 2 full rounds because empty-PD round reset suspects.
	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID))
}

func TestAffinityReconcileFlashbackOnSecondDDLReadAbortsEntirePass(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	tk.MustExec("create table t_fb(a int) affinity='table'")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_fb"))
	require.NoError(t, err)
	codec := store.GetCodec()
	tableGroup := ddl.GetTableAffinityGroupID(codec, tbl.Meta().ID)

	restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner: func() bool { return true },
	})
	t.Cleanup(restore)
	require.NoError(t, dom.DDL().Stop())

	// Round 1 marks an orphan suspect.
	orphanID := ddl.GetTableAffinityGroupID(codec, 950001)
	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// Delete t_fb's group so round 2 enters repairMissingGroups (second snapshot under gate).
	cli.deleteGroupDirect(tableGroup)

	tk2 := testkit.NewTestKit(t, store)
	var injected atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadInfoSchema", func() {
		if injected.CompareAndSwap(false, true) {
			insertFakeDDLJobRow(t, tk2, 880099, model.ActionFlashbackCluster, "0", "0")
		}
	})
	t.Cleanup(func() { deleteFakeDDLJob(t, tk2, 880099) })

	// Round 2 detects FLASHBACK CLUSTER under repair gate: aborts entire pass and resets suspects.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, injected.Load())
	require.False(t, cli.hasGroup(tableGroup), "repair must be aborted when FLASHBACK CLUSTER is queued")
	require.True(t, cli.hasGroup(orphanID), "orphan deletion must be aborted when FLASHBACK CLUSTER is detected")

	// Remove FLASHBACK CLUSTER: orphanID still needs 2 consecutive rounds because suspects were cleared.
	deleteFakeDDLJob(t, tk2, 880099)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(tableGroup))
	require.True(t, cli.hasGroup(orphanID))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID))
}

func TestAffinityReconcileDropIndexDoesNotProtectTable(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	tk.MustExec("create table t_idx_gc(a int, b int, index idx_b(b)) affinity='table'")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_idx_gc"))
	require.NoError(t, err)
	tblGroup := ddl.GetTableAffinityGroupID(codec, tbl.Meta().ID)
	require.True(t, cli.hasGroup(tblGroup))

	// DROP INDEX inserts an index-only range into mysql.gc_delete_range for t_idx_gc.
	tk.MustExec("alter table t_idx_gc drop index idx_b")
	rows := tk.MustQuery("select count(*) from mysql.gc_delete_range").Rows()
	require.NotEqual(t, "0", rows[0][0])

	// Partially-resumed table delete range (start_key inside _i, end_key at t<id+1>) still protects its retired table ID.
	partialTblID := int64(960001)
	partialGroup := ddl.GetTableAffinityGroupID(codec, partialTblID)
	cli.seedGroup(partialGroup)
	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99050, 1,
		hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(partialTblID, 1)),
		hex.EncodeToString(tablecodec.EncodeTablePrefix(partialTblID+1)),
		uint64(100))
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.gc_delete_range where job_id = 99050")
	})

	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary'")
	cli.mu.Unlock()
	tk.MustExec("alter table t_idx_gc affinity=''")
	require.True(t, cli.hasGroup(tblGroup))

	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(tblGroup))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(tblGroup), "pending DROP INDEX range must not block orphan cleanup")
	require.True(t, cli.hasGroup(partialGroup), "partially-resumed table delete range must remain protected")
}

func TestAffinityReconcileSerializedWithAlterTableAffinity(t *testing.T) {
	t.Run("repair vs alter disable: alter commits first", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		tk.MustExec("create table t_race1(a int) affinity='table'")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_race1"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
		cli.deleteGroupDirect(groupID)

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		var altered atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepairGate", func() {
			if altered.CompareAndSwap(false, true) {
				tk2.MustExec("alter table t_race1 affinity=''")
			}
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, altered.Load())
		require.False(t, cli.hasGroup(groupID), "repair must recheck under gate and skip creating stale group")
	})

	t.Run("repair vs alter disable: repair enters gate first", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		tk.MustExec("create table t_race2(a int) affinity='table'")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_race2"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
		cli.deleteGroupDirect(groupID)

		repairInCreate := make(chan struct{})
		releaseRepair := make(chan struct{})
		unblockRepair := sync.OnceFunc(func() { close(releaseRepair) })
		var paused atomic.Bool
		cli.mu.Lock()
		cli.onBeforeCreate = func(ids []string) {
			if slices.Contains(ids, groupID) && paused.CompareAndSwap(false, true) {
				close(repairInCreate)
				<-releaseRepair
			}
		}
		cli.mu.Unlock()
		t.Cleanup(func() {
			unblockRepair()
			cli.mu.Lock()
			cli.onBeforeCreate = nil
			cli.mu.Unlock()
		})

		reconcileDone := make(chan error, 1)
		go func() {
			reconcileDone <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
		}()

		<-repairInCreate
		alterAtGate := make(chan struct{})
		var alterSignaled atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityDDLPDOp", func() {
			if alterSignaled.CompareAndSwap(false, true) {
				close(alterAtGate)
			}
		})
		alterDone := make(chan error, 1)
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		go func() {
			_, execErr := tk2.Exec("alter table t_race2 affinity=''")
			alterDone <- execErr
		}()

		<-alterAtGate
		unblockRepair()
		require.NoError(t, <-reconcileDone)
		require.NoError(t, <-alterDone)
		require.False(t, cli.hasGroup(groupID), "ALTER post-commit cleanup must delete group created by repair")
	})

	t.Run("orphan delete vs alter re-enable: alter commits first", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		tk.MustExec("create table t_race3(a int)")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_race3"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)

		cli.seedGroup(groupID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		var altered atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			if altered.CompareAndSwap(false, true) {
				tk2.MustExec("alter table t_race3 affinity='table'")
			}
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, altered.Load())
		require.True(t, cli.hasGroup(groupID), "orphan delete must recheck under gate and skip deleting newly active group")
	})

	t.Run("orphan delete vs alter re-enable: delete enters gate first", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		tk.MustExec("create table t_race4(a int)")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_race4"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)

		cli.seedGroup(groupID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		deleteInProgress := make(chan struct{})
		releaseDelete := make(chan struct{})
		unblockDelete := sync.OnceFunc(func() { close(releaseDelete) })
		var paused atomic.Bool
		cli.mu.Lock()
		cli.onBeforeDelete = func(ids []string) {
			if slices.Contains(ids, groupID) && paused.CompareAndSwap(false, true) {
				close(deleteInProgress)
				<-releaseDelete
			}
		}
		cli.mu.Unlock()
		t.Cleanup(func() {
			unblockDelete()
			cli.mu.Lock()
			cli.onBeforeDelete = nil
			cli.mu.Unlock()
		})

		reconcileDone := make(chan error, 1)
		go func() {
			reconcileDone <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
		}()

		<-deleteInProgress
		alterAtGate := make(chan struct{})
		var alterSignaled atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityDDLPDOp", func() {
			if alterSignaled.CompareAndSwap(false, true) {
				close(alterAtGate)
			}
		})
		alterDone := make(chan error, 1)
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		go func() {
			_, execErr := tk2.Exec("alter table t_race4 affinity='table'")
			alterDone <- execErr
		}()

		<-alterAtGate
		unblockDelete()
		require.NoError(t, <-reconcileDone)
		require.NoError(t, <-alterDone)
		require.True(t, cli.hasGroup(groupID), "ALTER must create group after orphan delete releases gate")
	})
}

func TestAffinityReconcileRechecksPendingGCUnderGate(t *testing.T) {
	t.Run("drop before delete gate preserves group for RECOVER TABLE", func(t *testing.T) {
		ddlutil.EmulatorGCDisable()
		t.Cleanup(ddlutil.EmulatorGCEnable)

		store, dom, tk, cli := setupReconcileTest(t)
		safePoint := time.Now().Add(-time.Hour).Format("20060102-15:04:05 -0700")
		tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
		t.Cleanup(func() {
			tk.MustExec("delete from mysql.tidb where variable_name = 'tikv_gc_safe_point'")
		})
		tk.MustExec("create table t_drop_before_gate(a int)")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_drop_before_gate"))
		require.NoError(t, err)
		tableID := tbl.Meta().ID
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tableID)

		cli.seedGroup(groupID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		var dropped atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			if dropped.CompareAndSwap(false, true) {
				tk2.MustExec("alter table t_drop_before_gate affinity='table'")
				tk2.MustExec("drop table t_drop_before_gate")
			}
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, dropped.Load())
		require.True(t, cli.hasGroup(groupID), "group protected by fresh gc_delete_range row under gate must not be deleted")

		tk.MustExec("recover table t_drop_before_gate")
		recovered, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_drop_before_gate"))
		require.NoError(t, err)
		require.Equal(t, tableID, recovered.Meta().ID)
		require.NotNil(t, recovered.Meta().Affinity)
		require.True(t, cli.hasGroup(groupID))
	})

	t.Run("gc_delete_range read failure under delete gate fails closed and clears suspects", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 980001)

		cli.seedGroup(orphanID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		var injected atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			if injected.CompareAndSwap(false, true) {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
			}
		})
		err := ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")
		require.Error(t, err)
		require.True(t, injected.Load())
		require.True(t, cli.hasGroup(orphanID), "orphan must not be deleted when gate gc_delete_range recheck fails")

		// Suspects were cleared: 1st clean round keeps orphanID; 2nd deletes it.
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, cli.hasGroup(orphanID))
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, cli.hasGroup(orphanID))
	})

	t.Run("panic under delete gate releases the gate", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 980002)
		cli.seedGroup(orphanID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		var injected atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			if injected.CompareAndSwap(false, true) {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "panic")
			}
		})
		require.Panics(t, func() {
			_ = ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
		})
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")
		require.True(t, injected.Load())

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		done := make(chan error, 1)
		go func() {
			_, err := tk2.Exec("create table t_after_gate_panic(a int) affinity='table'")
			done <- err
		}()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "affinity DDL is blocked by a leaked PD gate")
		}
	})
}

func TestAffinityReconcileSessionAcquireFailureClearsSuspects(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 981001)

	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	// Round 2 fails sessPool.Get() -> suspectOrphans must be cleared.
	ddl.RunAffinityReconcileTickWithClosedPoolForTest(context.Background(), dom.DDL())
	require.True(t, cli.hasGroup(orphanID))

	// Round 3 is the first re-observation -> must NOT delete yet; Round 4 deletes.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID))
}

func TestAffinityReconcileOwnerLossInsideGateAbortsPDWrite(t *testing.T) {
	t.Run("repair aborts without calling PD when ownership is lost inside gate", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		tk.MustExec("create table t_owner_repair(a int) affinity='table'")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_owner_repair"))
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)
		orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 982001)

		var isOwner atomic.Bool
		isOwner.Store(true)
		restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
			IsOwner: func() bool { return isOwner.Load() },
		})
		t.Cleanup(restore)

		// Round 1 marks orphanID suspect so we also verify suspectOrphans is cleared on abort.
		cli.seedGroup(orphanID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		cli.deleteGroupDirect(groupID)
		var createCalled atomic.Bool
		cli.mu.Lock()
		cli.onBeforeCreate = func(_ []string) { createCalled.Store(true) }
		cli.mu.Unlock()
		t.Cleanup(func() {
			cli.mu.Lock()
			cli.onBeforeCreate = nil
			cli.mu.Unlock()
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepairGate", func() {
			isOwner.Store(false)
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, isOwner.Load())
		require.False(t, createCalled.Load(), "PD CreateAffinityGroups must not be called after ownership loss inside gate")
		require.False(t, cli.hasGroup(groupID))
		require.True(t, cli.hasGroup(orphanID))

		// Restore ownership: orphanID still requires 2 rounds because abort cleared suspects.
		isOwner.Store(true)
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepairGate")
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, cli.hasGroup(groupID))
		require.True(t, cli.hasGroup(orphanID))
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, cli.hasGroup(orphanID))
	})

	t.Run("delete aborts without calling PD when ownership is lost inside gate", func(t *testing.T) {
		store, dom, tk, cli := setupReconcileTest(t)
		orphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 982002)

		var isOwner atomic.Bool
		isOwner.Store(true)
		restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
			IsOwner: func() bool { return isOwner.Load() },
		})
		t.Cleanup(restore)

		cli.seedGroup(orphanID)
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

		var deleteCalled atomic.Bool
		cli.mu.Lock()
		cli.onBeforeDelete = func(_ []string) { deleteCalled.Store(true) }
		cli.mu.Unlock()
		t.Cleanup(func() {
			cli.mu.Lock()
			cli.onBeforeDelete = nil
			cli.mu.Unlock()
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
			isOwner.Store(false)
		})

		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, isOwner.Load())
		require.False(t, deleteCalled.Load(), "PD BatchDeleteAffinityGroups must not be called after ownership loss inside gate")
		require.True(t, cli.hasGroup(orphanID))

		// Restore ownership: orphanID still requires 2 rounds because abort cleared suspects.
		isOwner.Store(true)
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate")
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.True(t, cli.hasGroup(orphanID))
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, cli.hasGroup(orphanID))
	})
}

func TestAffinityReconcileClassicSharedPDKeyRangeOwnership(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	if kerneltype.IsNextGen() {
		ks42, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
		})
		require.NoError(t, err)
		restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{Codec: ks42})
		t.Cleanup(restore)

		orphanID := ddl.GetTableAffinityGroupID(ks42, 881001)
		cli.seedGroup(orphanID)
		cli.mu.Lock()
		cli.getLabelRulesCalls = 0
		cli.mu.Unlock()
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		require.False(t, cli.hasGroup(orphanID))
		cli.mu.Lock()
		require.Zero(t, cli.getLabelRulesCalls, "NextGen keyspace-prefixed IDs must not fetch PD label rules")
		cli.mu.Unlock()
		return
	}

	// Null-keyspace Classic V1 owner sharing PD with named Classic API V2 keyspaces
	// (including "DEFAULT" ksID=0), custom multi-range/sub-range groups, and missing-rule groups.
	ks0, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 0},
		Name:     "DEFAULT",
	})
	require.NoError(t, err)
	ks42, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
		Name:     "ks42",
	})
	require.NoError(t, err)

	ks42TblGroup := "_tidb_t_881001"
	ks42PartGroup := "_tidb_pt_881002_p881003"
	ks0DefaultGroup := "_tidb_t_881004"
	multiRangeGroup := "_tidb_t_881005"
	subRangeGroup := "_tidb_t_881007"
	missingRuleGroup := "_tidb_t_881009"

	cli.seedGroupWithRanges(ks42TblGroup, []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(ks42, 881001)}, "fixed")
	cli.seedGroupWithRanges(ks42PartGroup, []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(ks42, 881003)}, "fixed")
	cli.seedGroupWithRanges(ks0DefaultGroup, []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(ks0, 881004)}, "fixed")
	cli.seedGroupWithRanges(multiRangeGroup, []pdhttp.AffinityGroupKeyRange{
		encodePhysicalTableRange(codec, 881005),
		encodePhysicalTableRange(codec, 881006),
	}, "fixed")
	cli.seedGroupWithRanges(subRangeGroup, []pdhttp.AffinityGroupKeyRange{{
		StartKey: encodePhysicalTableRange(codec, 881007).StartKey,
		EndKey:   encodePhysicalTableRange(codec, 881008).EndKey,
	}}, "fixed")
	cli.seedGroupWithoutLabelRule(missingRuleGroup)

	protectedNonOwned := []string{
		ks42TblGroup,
		ks42PartGroup,
		ks0DefaultGroup,
		multiRangeGroup,
		subRangeGroup,
		missingRuleGroup,
	}

	// 1. Non-owned groups must never enter suspectOrphans or acquire the delete gate.
	var deleteGateEntered atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
		deleteGateEntered.Store(true)
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate")
	require.False(t, deleteGateEntered.Load(), "non-owned Classic groups must never trigger delete gate")
	cli.mu.Lock()
	require.Empty(t, cli.deleteBatches)
	cli.mu.Unlock()
	for _, id := range protectedNonOwned {
		require.True(t, cli.hasGroup(id), "group %s must remain untouched", id)
	}

	// 2. Owned V1 orphans + GetRegionLabelRulesByIDs error resets suspects and fails closed.
	v1TblOrphan := "_tidb_t_881099"
	v1PartOrphan := "_tidb_pt_881100_p881101"
	cli.seedGroup(v1TblOrphan, v1PartOrphan)

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.getLabelRulesErr = errors.New("injected PD label rules failure")
	cli.mu.Unlock()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.getLabelRulesErr = nil
	require.Empty(t, cli.deleteBatches)
	cli.mu.Unlock()
	require.True(t, cli.hasGroup(v1TblOrphan))
	require.True(t, cli.hasGroup(v1PartOrphan))

	// Suspects were reset by the label-rule error: 1st clean round keeps V1 orphans, 2nd deletes ONLY them.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(v1TblOrphan))
	require.True(t, cli.hasGroup(v1PartOrphan))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(v1TblOrphan))
	require.False(t, cli.hasGroup(v1PartOrphan))
	for _, id := range protectedNonOwned {
		require.True(t, cli.hasGroup(id), "non-owned group %s must survive V1 orphan cleanup", id)
	}
	require.Equal(t, "fixed", cli.groupPolicy(ks42TblGroup))
	require.Equal(t, "fixed", cli.groupPolicy(ks0DefaultGroup))

	// 3. Under-gate re-verification skips any group whose range changed to another keyspace
	// before pdGate acquisition, and clears suspects if under-gate GetRegionLabelRulesByIDs fails.
	gateSwapGroup := "_tidb_t_881201"
	gateOwnedGroup := "_tidb_t_881202"
	cli.seedGroup(gateSwapGroup, gateOwnedGroup)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	var swappedUnderGate atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
		if swappedUnderGate.CompareAndSwap(false, true) {
			cli.seedGroupWithRanges(gateSwapGroup, []pdhttp.AffinityGroupKeyRange{encodePhysicalTableRange(ks0, 881201)}, "fixed")
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate")
	require.True(t, swappedUnderGate.Load())
	require.True(t, cli.hasGroup(gateSwapGroup), "group re-created by DEFAULT keyspace before gate must be spared")
	require.Equal(t, "fixed", cli.groupPolicy(gateSwapGroup))
	require.False(t, cli.hasGroup(gateOwnedGroup))

	// Also verify GetRegionLabelRulesByIDs error inside deleteOrphansUnderGate fails closed and clears suspects.
	gateErrOrphan := "_tidb_t_881203"
	cli.seedGroup(gateErrOrphan)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
		cli.mu.Lock()
		cli.getLabelRulesErr = errors.New("injected gate label rules error")
		cli.mu.Unlock()
	})
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate")
	cli.mu.Lock()
	cli.getLabelRulesErr = nil
	cli.mu.Unlock()
	require.True(t, cli.hasGroup(gateErrOrphan))

	// Requires 2 clean rounds after gate error reset.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(gateErrOrphan))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(gateErrOrphan))
}

func TestAffinityReconcileSamplesMinJobIDBeforeSnapshotBegin(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	var currMinJobID atomic.Int64
	restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner:  func() bool { return true },
		MinJobID: func() int64 { return currMinJobID.Load() },
	})
	t.Cleanup(restore)
	require.NoError(t, dom.DDL().Stop())

	tk2 := testkit.NewTestKit(t, store)

	// 1. Initial snapshot: group1 is suspect from Round 1; before Round 2 begins, job 882001
	// is active in mysql.tidb_ddl_job at currMinJobID=882001. Right after se.Begin establishes
	// StartTS = S, job 882001 finishes/deletes in tk2 and currMinJobID advances to 882002.
	// Pre-Begin minJobID sampling (882001) must still see job 882001 at StartTS = S and protect group1.
	group1 := ddl.GetTableAffinityGroupID(codec, 992001)
	cli.seedGroup(group1)
	currMinJobID.Store(0)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(group1))

	insertFakeDDLJobRow(t, tk2, 882001, model.ActionRecoverTable, "1", "992001")
	t.Cleanup(func() { deleteFakeDDLJob(t, tk2, 882001) })
	currMinJobID.Store(882001)

	var racedInitial atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func(initial bool) {
		if initial && racedInitial.CompareAndSwap(false, true) {
			deleteFakeDDLJob(t, tk2, 882001)
			currMinJobID.Store(882002)
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn")
	require.True(t, racedInitial.Load())
	require.True(t, cli.hasGroup(group1), "initial snapshot must use pre-Begin minJobID and protect group1")

	// 2. Under-gate recheck snapshot: group2 and realOrphan are confirmed in Round 2's initial snapshot.
	// Before pdGate is acquired, job 882010 starts for 992002 at currMinJobID=882010, then right after
	// under-gate se.Begin(gateCtx), job 882010 deletes and currMinJobID advances to 882011.
	cli.deleteGroupDirect(group1)
	group2 := ddl.GetTableAffinityGroupID(codec, 992002)
	realOrphan := ddl.GetTableAffinityGroupID(codec, 992003)
	cli.seedGroup(group2, realOrphan)
	currMinJobID.Store(0)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	var queuedBeforeGate, racedRecheck atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
		if queuedBeforeGate.CompareAndSwap(false, true) {
			insertFakeDDLJobRow(t, tk2, 882010, model.ActionRecoverTable, "1", "992002")
			currMinJobID.Store(882010)
		}
	})
	t.Cleanup(func() { deleteFakeDDLJob(t, tk2, 882010) })
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func(initial bool) {
		if !initial && racedRecheck.CompareAndSwap(false, true) {
			deleteFakeDDLJob(t, tk2, 882010)
			currMinJobID.Store(882011)
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, queuedBeforeGate.Load())
	require.True(t, racedRecheck.Load())
	require.True(t, cli.hasGroup(group2), "under-gate recheck must use pre-Begin minJobID and protect group2")
	require.False(t, cli.hasGroup(realOrphan))
}

func TestAffinityReconcileInfoCacheVersionGapFailsClosed(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	tk.MustExec("create table t_gap_base(a int)")
	isBefore := dom.InfoSchema()
	verBefore := isBefore.SchemaMetaVersion()

	orphanID := ddl.GetTableAffinityGroupID(codec, 993001)
	cli.seedGroup(orphanID)

	// Round 1 marks orphanID suspect.
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))

	// Create active affinity table at version N (verTarget).
	tk.MustExec("create table t_gap_active(a int) affinity='table'")
	tblActive, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_gap_active"))
	require.NoError(t, err)
	activeGroupID := ddl.GetTableAffinityGroupID(codec, tblActive.Meta().ID)
	verTarget := dom.InfoSchema().SchemaMetaVersion()
	require.Greater(t, verTarget, verBefore)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var injectedGap atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func(initial bool) {
		if initial && injectedGap.CompareAndSwap(false, true) {
			// Advance cluster to N+1 after snapshot StartTS fixed neededVer = N,
			// then populate InfoCache with [N+1, N-1] so GetByVersion(N) returns N-1.
			tk2.MustExec("create table t_gap_newer(a int)")
			isNewer := dom.InfoSchema()
			require.Greater(t, isNewer.SchemaMetaVersion(), verTarget)

			dom.InfoCache().Reset(16)
			require.True(t, dom.InfoCache().Insert(isBefore, 1))
			require.True(t, dom.InfoCache().Insert(isNewer, 2))

			got := dom.InfoCache().GetByVersion(verTarget)
			require.NotNil(t, got)
			require.Equal(t, verBefore, got.SchemaMetaVersion())
		}
	})

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn")
	require.True(t, injectedGap.Load())
	require.True(t, cli.hasGroup(activeGroupID))
	require.True(t, cli.hasGroup(orphanID), "cache version gap must skip deletion and clear suspects")

	// Sync InfoCache cleanly and verify orphanID still requires 2 full consecutive rounds.
	require.NoError(t, dom.Reload())
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(activeGroupID))
	require.True(t, cli.hasGroup(orphanID), "orphan must survive 1st round after version-gap reset")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(activeGroupID))
	require.False(t, cli.hasGroup(orphanID))
}

type wrappedKVTransaction struct {
	kv.Transaction
	getSeq int
	onGet  func(ctx context.Context, seq int, next func(context.Context) (kv.ValueEntry, error)) (kv.ValueEntry, error)
}

func (t *wrappedKVTransaction) Get(ctx context.Context, k kv.Key, options ...kv.GetOption) (kv.ValueEntry, error) {
	t.getSeq++
	seq := t.getSeq
	next := func(callCtx context.Context) (kv.ValueEntry, error) {
		return t.Transaction.Get(callCtx, k, options...)
	}
	if t.onGet != nil {
		return t.onGet(ctx, seq, next)
	}
	return next(ctx)
}

type wrappedTxnSessionCtx struct {
	sessionctx.Context
	onGet func(ctx context.Context, seq int, next func(context.Context) (kv.ValueEntry, error)) (kv.ValueEntry, error)
}

func (w *wrappedTxnSessionCtx) Txn(active bool) (kv.Transaction, error) {
	txn, err := w.Context.Txn(active)
	if err != nil || txn == nil {
		return txn, err
	}
	return &wrappedKVTransaction{Transaction: txn, onGet: w.onGet}, nil
}

func TestAffinityReconcilePropagatesContextToMetaReaderGets(t *testing.T) {
	for _, tc := range []struct {
		name      string
		targetSeq int
		fgTable   string
		orphanID  int64
	}{
		{name: "schema_version_key_get", targetSeq: 1, fgTable: "t_fg_meta_ver", orphanID: 994001},
		{name: "schema_diff_key_get", targetSeq: 2, fgTable: "t_fg_meta_diff", orphanID: 994002},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom, tk, cli := setupReconcileTest(t)
			orphanGroup := ddl.GetTableAffinityGroupID(store.GetCodec(), tc.orphanID)
			cli.seedGroup(orphanGroup)

			// Round 1 marks orphanGroup suspect while verifying initial-snapshot KV Gets also carry ctx.Done().
			initRoundCtx, cancelInit := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelInit()
			var initialGetsWithDeadline atomic.Int32
			initWrapped := &wrappedTxnSessionCtx{
				Context: tk.Session(),
				onGet: func(ctx context.Context, _ int, next func(context.Context) (kv.ValueEntry, error)) (kv.ValueEntry, error) {
					if ctx.Done() != nil {
						if _, ok := ctx.Deadline(); ok {
							initialGetsWithDeadline.Add(1)
						}
					}
					return next(ctx)
				},
			}
			require.NoError(t, ddl.ReconcileAffinityOnceForTest(initRoundCtx, dom.DDL(), initWrapped))
			require.Equal(t, int32(2), initialGetsWithDeadline.Load())

			var inDeleteGate atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDeleteGate", func() {
				inDeleteGate.Store(true)
			})

			blockedInMetaGet := make(chan struct{})
			signalBlocked := sync.OnceFunc(func() { close(blockedInMetaGet) })
			gateWrapped := &wrappedTxnSessionCtx{
				Context: tk.Session(),
				onGet: func(ctx context.Context, seq int, next func(context.Context) (kv.ValueEntry, error)) (kv.ValueEntry, error) {
					if ctx.Done() == nil {
						return kv.ValueEntry{}, fmt.Errorf("meta.NewReader KV Get must receive cancellable context, not context.TODO()")
					}
					if _, hasDeadline := ctx.Deadline(); !hasDeadline {
						return kv.ValueEntry{}, fmt.Errorf("meta.NewReader KV Get must carry reconciler deadline")
					}
					if inDeleteGate.Load() && seq == tc.targetSeq {
						signalBlocked()
						<-ctx.Done()
						return kv.ValueEntry{}, ctx.Err()
					}
					return next(ctx)
				},
			}

			reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelReconcile()
			reconcileDone := make(chan error, 1)
			go func() {
				reconcileDone <- ddl.ReconcileAffinityOnceForTest(reconcileCtx, dom.DDL(), gateWrapped)
			}()

			select {
			case <-blockedInMetaGet:
			case err := <-reconcileDone:
				require.NoError(t, err)
				require.FailNow(t, "reconcile finished without blocking in meta KV Get")
			case <-time.After(10 * time.Second):
				require.FailNow(t, "timed out waiting for reconcile to enter meta KV Get inside delete gate")
			}

			fgAtGate := make(chan struct{})
			var fgSignaled atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityDDLPDOp", func() {
				if fgSignaled.CompareAndSwap(false, true) {
					close(fgAtGate)
				}
			})
			tkFG := testkit.NewTestKit(t, store)
			tkFG.MustExec("use test")
			fgDone := make(chan error, 1)
			go func() {
				_, err := tkFG.Exec(fmt.Sprintf("create table %s(a int) affinity='table'", tc.fgTable))
				fgDone <- err
			}()

			<-fgAtGate
			// Cancelling reconcileCtx must unblock the stuck KV Get immediately, release pdGate,
			// and let foreground affinity DDL proceed without waiting for gate timeout.
			cancelReconcile()

			select {
			case err := <-reconcileDone:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				require.FailNow(t, "reconcile did not unblock on context cancellation during meta KV Get")
			}

			select {
			case err := <-fgDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				require.FailNow(t, "foreground affinity DDL remained blocked on pdGate")
			}

			require.True(t, cli.hasGroup(orphanGroup), "cancelled gate recheck must not delete orphan")
		})
	}
}

func TestAffinityReconcileConcurrentForegroundDDLsSharePDGate(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	tk.MustExec("create table t_conc_a(a int)")
	tk.MustExec("create table t_conc_b(a int) affinity='table'")

	tblA, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_conc_a"))
	require.NoError(t, err)
	tblB, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_conc_b"))
	require.NoError(t, err)
	groupA := ddl.GetTableAffinityGroupID(codec, tblA.Meta().ID)
	groupB := ddl.GetTableAffinityGroupID(codec, tblB.Meta().ID)
	require.True(t, cli.hasGroup(groupB))

	tableAInCreate := make(chan struct{})
	releaseTableA := make(chan struct{})
	unblockTableA := sync.OnceFunc(func() { close(releaseTableA) })
	var pausedA atomic.Bool
	cli.mu.Lock()
	cli.onBeforeCreate = func(ids []string) {
		if slices.Contains(ids, groupA) && pausedA.CompareAndSwap(false, true) {
			close(tableAInCreate)
			<-releaseTableA
		}
	}
	cli.mu.Unlock()
	t.Cleanup(func() {
		unblockTableA()
		cli.mu.Lock()
		cli.onBeforeCreate = nil
		cli.mu.Unlock()
	})

	tkA := testkit.NewTestKit(t, store)
	tkA.MustExec("use test")
	alterADone := make(chan error, 1)
	go func() {
		_, execErr := tkA.Exec("alter table t_conc_a affinity='table'")
		alterADone <- execErr
	}()

	<-tableAInCreate

	// While table A's ALTER holds pdGate.rLock inside PD CreateAffinityGroups,
	// table B's ALTER ... AFFINITY='' must acquire pdGate.rLock concurrently and delete groupB immediately.
	tkB := testkit.NewTestKit(t, store)
	tkB.MustExec("use test")
	alterBDone := make(chan error, 1)
	go func() {
		_, execErr := tkB.Exec("alter table t_conc_b affinity=''")
		alterBDone <- execErr
	}()

	select {
	case err := <-alterBDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "unrelated foreground affinity DDL was serialized behind blocked PD request")
	}
	require.False(t, cli.hasGroup(groupB), "concurrent foreground cleanup must delete groupB without waiting on table A")

	unblockTableA()
	require.NoError(t, <-alterADone)
	require.True(t, cli.hasGroup(groupA))
}

func TestAffinityReconcileEmptyPDInfoSchemaV1FastPath(t *testing.T) {
	_, dom, tk, cli := setupReconcileTest(t)

	origCacheSize := tk.MustQuery("select @@global.tidb_schema_cache_size").Rows()[0][0]
	t.Cleanup(func() {
		tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %v", origCacheSize))
	})
	tk.MustExec("set @@global.tidb_schema_cache_size = 0")
	tk.MustExec("create table t_v1_no_affinity(a int)")

	latest := dom.InfoSchema()
	isV2, _ := infoschema.IsV2(latest)
	require.False(t, isV2, "tidb_schema_cache_size=0 must switch InfoSchema to V1")
	attrResults := latest.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute)
	require.NotEmpty(t, attrResults, "InfoSchema V1 returns per-schema TableInfoResult entries even with 0 affinity tables")

	// Seed an orphan in round 1 so suspectOrphans is non-empty, then remove it so len(pdGroups) == 0.
	orphanID := ddl.GetTableAffinityGroupID(dom.Store().GetCodec(), 996001)
	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.deleteGroupDirect(orphanID)

	// With 0 PD groups and 0 affinity tables in InfoSchema V1, reconcileOnce must take
	// the fast path (skipping tidb_ddl_job SQL) and still reset suspectOrphans.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")

	// Re-seeding orphanID requires 2 full rounds because the fast-path round cleared suspects.
	cli.seedGroup(orphanID)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(orphanID))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID))
}
