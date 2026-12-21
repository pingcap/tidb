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
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"slices"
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
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
)

type reconcilePDClient struct {
	pdhttp.Client
	mu              sync.Mutex
	groups          map[string]*pdhttp.AffinityGroupState
	ranges          map[string][]pdhttp.AffinityGroupKeyRange
	getAllErr       error
	getAllCalls     int
	createErr       error
	createCalls     [][]string
	deleteErr       error
	deleteErrOnceOn string
	deleteBatches   [][]string
	onAfterCreate   func(ids []string)
	onBeforeCreate  func(ids []string)
	onBeforeDelete  func(ids []string)
}

func newReconcilePDClient() *reconcilePDClient {
	return &reconcilePDClient{
		groups: make(map[string]*pdhttp.AffinityGroupState),
		ranges: make(map[string][]pdhttp.AffinityGroupKeyRange),
	}
}

func (c *reconcilePDClient) seedGroupWithRanges(id string, ranges []pdhttp.AffinityGroupKeyRange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[id] = &pdhttp.AffinityGroupState{
		AffinityGroup: pdhttp.AffinityGroup{ID: id},
		RangeCount:    len(ranges),
	}
	c.ranges[id] = slices.Clone(ranges)
}

func rangesOverlap(a, b pdhttp.AffinityGroupKeyRange) bool {
	return bytes.Compare(a.StartKey, b.EndKey) < 0 && bytes.Compare(b.StartKey, a.EndKey) < 0
}

func (c *reconcilePDClient) seedGroup(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		c.groups[id] = &pdhttp.AffinityGroupState{
			AffinityGroup: pdhttp.AffinityGroup{ID: id},
			RangeCount:    1,
		}
	}
}

func (c *reconcilePDClient) seedGroupWithRangeCount(id string, rangeCount int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[id] = &pdhttp.AffinityGroupState{
		AffinityGroup: pdhttp.AffinityGroup{ID: id},
		RangeCount:    rangeCount,
	}
}

func (c *reconcilePDClient) seedNilGroup(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[id] = nil
}

func (c *reconcilePDClient) hasGroup(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.groups[id]
	return ok && st != nil
}

func (c *reconcilePDClient) groupPolicy(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st, ok := c.groups[id]; ok && st != nil {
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

func (c *reconcilePDClient) snapshotCalls() (getAllCalls int, createCalls, deleteBatches [][]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	getAllCalls = c.getAllCalls
	createCalls = make([][]string, len(c.createCalls))
	for i, batch := range c.createCalls {
		createCalls[i] = slices.Clone(batch)
	}
	deleteBatches = make([][]string, len(c.deleteBatches))
	for i, batch := range c.deleteBatches {
		deleteBatches[i] = slices.Clone(batch)
	}
	return getAllCalls, createCalls, deleteBatches
}

func (c *reconcilePDClient) resetCalls() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getAllCalls = 0
	c.createCalls = nil
	c.deleteBatches = nil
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
	// Mirror PD's validateNoOverlapLocked: reject creating a group whose key range
	// overlaps with any existing distinct group.
	for newID, newRanges := range groups {
		if existing, exists := c.groups[newID]; exists && existing != nil {
			continue
		}
		for existingID, existingRanges := range c.ranges {
			if existingID == newID {
				continue
			}
			for _, nr := range newRanges {
				for _, er := range existingRanges {
					if rangesOverlap(nr, er) {
						c.mu.Unlock()
						return nil, fmt.Errorf("request pd http api failed with status: '400 Bad Request', body: '[PD:affinity:ErrAffinityGroupContent]key range overlaps between groups: %s and %s'", newID, existingID)
					}
				}
			}
		}
	}
	res := make(map[string]*pdhttp.AffinityGroupState, len(groups))
	for id, ranges := range groups {
		if existing, exists := c.groups[id]; !exists || existing == nil {
			c.groups[id] = &pdhttp.AffinityGroupState{
				AffinityGroup: pdhttp.AffinityGroup{ID: id},
				RangeCount:    len(ranges),
			}
			c.ranges[id] = slices.Clone(ranges)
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
		if st, ok := c.groups[id]; ok && st != nil {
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
		if st, ok := c.groups[id]; ok && st != nil {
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
		if st == nil {
			res[id] = nil
			continue
		}
		copied := *st
		res[id] = &copied
	}
	return res, nil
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
	restoreBG := ddl.DisableAffinityReconcileBackgroundForTest(dom.DDL())
	t.Cleanup(restoreBG)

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
	tk.MustExec("create table t_zero_range(a int) affinity='table'")

	t1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tp1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp1"))
	require.NoError(t, err)
	tZero, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_zero_range"))
	require.NoError(t, err)

	codec := store.GetCodec()
	t1Group := ddl.GetTableAffinityGroupID(codec, t1.Meta().ID)
	p0Group := ddl.GetPartitionAffinityGroupID(codec, tp1.Meta().ID, tp1.Meta().Partition.Definitions[0].ID)
	p1Group := ddl.GetPartitionAffinityGroupID(codec, tp1.Meta().ID, tp1.Meta().Partition.Definitions[1].ID)
	zeroRangeGroup := ddl.GetTableAffinityGroupID(codec, tZero.Meta().ID)

	// Simulate PD losing groups, a nil state entry, and an existing shell with RangeCount == 0.
	cli.deleteGroupDirect(t1Group, p0Group)
	cli.seedNilGroup(t1Group)
	cli.seedGroupWithRangeCount(zeroRangeGroup, 0)
	require.False(t, cli.hasGroup(t1Group))
	require.False(t, cli.hasGroup(p0Group))
	require.True(t, cli.hasGroup(p1Group))

	cli.resetCalls()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(t1Group), "nil PD state must be treated as missing and repaired")
	require.True(t, cli.hasGroup(p0Group))
	require.True(t, cli.hasGroup(p1Group))
	// Existing RangeCount == 0 shell is logged, not passed to CreateGroupsIfNotExists (which would fail batch validation).
	_, createCalls, _ := cli.snapshotCalls()
	require.Len(t, createCalls, 1)
	require.NotContains(t, createCalls[0], zeroRangeGroup)

	// Old PD returning 404 unsupported must short-circuit at T1 after 1 PD RPC
	// with 0 CreateAffinityGroups calls and 0 tidb_ddl_job queries.
	cli.mu.Lock()
	cli.getAllErr = fmt.Errorf("request pd http api failed with status: '404 Not Found', body: '404 page not found'")
	cli.mu.Unlock()
	cli.resetCalls()
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	defer testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	getAllCalls, createCalls, _ := cli.snapshotCalls()
	require.Equal(t, 1, getAllCalls)
	require.Empty(t, createCalls)
}

func TestAffinityReconcileDeleteBatchingAndPartialRetry(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	orphans := make([]string, 105)
	for i := range orphans {
		orphans[i] = ddl.GetTableAffinityGroupID(codec, int64(900001+i))
	}
	slices.Sort(orphans)
	cli.seedGroup(orphans...)

	// Round 1 chunks into [100, 5]; fail chunk 2 after chunk 1 succeeds.
	cli.mu.Lock()
	cli.deleteErrOnceOn = orphans[100]
	cli.mu.Unlock()
	cli.resetCalls()
	err := ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
	require.Error(t, err)
	_, _, deleteBatches := cli.snapshotCalls()
	require.Len(t, deleteBatches, 2)
	require.Len(t, deleteBatches[0], 100)
	require.Equal(t, orphans[100:], deleteBatches[1])
	require.False(t, cli.hasGroup(orphans[0]))
	require.False(t, cli.hasGroup(orphans[99]))
	require.True(t, cli.hasGroup(orphans[100]))
	require.True(t, cli.hasGroup(orphans[104]))

	// Round 2 retries and deletes the remaining 5 orphans.
	cli.resetCalls()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	_, _, deleteBatches = cli.snapshotCalls()
	require.Equal(t, [][]string{orphans[100:]}, deleteBatches)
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
		cli.seedGroup("_tidb_ks42_t_880006")
	}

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
		func() {
			restoreKS := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{Codec: ks42})
			defer restoreKS()
			require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
		}()
		require.True(t, cli.hasGroup(classicKSOrphan), "Classic + API V2 keyspace guard must skip reconciliation")
	}
}

func TestAffinityReconcileProtectsPendingGCDeleteRange(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	pendingTblID := int64(910001)
	pendingPartParentID := int64(910002)
	pendingPartID := int64(910003)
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

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	require.True(t, cli.hasGroup(pendingTblGroup))
	require.True(t, cli.hasGroup(pendingPartGroup))
	require.False(t, cli.hasGroup(doneTblGroup))
}

func TestAffinityReconcileIndexGCDeleteRangeDoesNotProtectTable(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	indexTblID := int64(940001)
	tableTblID := int64(940002)
	partialTblID := int64(940003)

	indexStart := tablecodec.EncodeTableIndexPrefix(indexTblID, 1)
	indexEnd := tablecodec.EncodeTableIndexPrefix(indexTblID, 2)
	tableStart := tablecodec.EncodeTablePrefix(tableTblID)
	tableEnd := tablecodec.EncodeTablePrefix(tableTblID + 1)
	// GC advances start_key into an index key and leaves end_key at the next table prefix.
	partialStart := tablecodec.EncodeTableIndexPrefix(partialTblID, 1)
	partialEnd := tablecodec.EncodeTablePrefix(partialTblID + 1)

	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99101, 1, hex.EncodeToString(indexStart), hex.EncodeToString(indexEnd), uint64(100))
	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99102, 1, hex.EncodeToString(tableStart), hex.EncodeToString(tableEnd), uint64(100))
	tk.MustExec("insert into mysql.gc_delete_range (job_id, element_id, start_key, end_key, ts) values (?, ?, ?, ?, ?)",
		99103, 1, hex.EncodeToString(partialStart), hex.EncodeToString(partialEnd), uint64(100))
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.gc_delete_range where job_id in (99101, 99102, 99103)")
	})

	indexGroup := ddl.GetTableAffinityGroupID(codec, indexTblID)
	tableGroup := ddl.GetTableAffinityGroupID(codec, tableTblID)
	partialGroup := ddl.GetTableAffinityGroupID(codec, partialTblID)
	cli.seedGroup(indexGroup, tableGroup, partialGroup)

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(indexGroup), "index-only gc_delete_range row must not protect the table group")
	require.True(t, cli.hasGroup(tableGroup), "table prefix gc_delete_range row must protect the table group")
	require.True(t, cli.hasGroup(partialGroup), "index start with next-table end must still protect the table group")
}

func TestAffinityReconcileRechecksSchemaBeforeDelete(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()
	safePoint := time.Now().Add(-time.Hour).Format("20060102-15:04:05 -0700")
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.tidb where variable_name = 'tikv_gc_safe_point'")
	})

	// 1. Re-enabling affinity and setting AFFINITY_POLICY='fixed' after snapshot S
	// advances schema version, so orphan deletion defers and preserves 'fixed'.
	tk.MustExec("create table t_recheck(a int) affinity='table'")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_recheck"))
	require.NoError(t, err)
	groupID := ddl.GetTableAffinityGroupID(codec, tbl.Meta().ID)
	require.True(t, cli.hasGroup(groupID))

	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'")
	cli.mu.Unlock()
	tk.MustExec("alter table t_recheck affinity=''")
	require.True(t, cli.hasGroup(groupID), "failed PD delete leaves the group after affinity is removed")
	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	cli.resetCalls()

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk3 := testkit.NewTestKit(t, store)
	tk3.MustExec("use test")

	// 1. Even after reconcile passes its schema-version check and enters the PD
	// delete call, a concurrent ALTER TABLE ... AFFINITY='table' waits on
	// roundGate until the in-flight delete completes, so the re-enabled group and
	// subsequent AFFINITY_POLICY='fixed' cannot be clobbered by the stale delete.
	deleteStarted := make(chan struct{})
	releaseDelete := make(chan struct{})
	var delHookOnce sync.Once
	cli.mu.Lock()
	cli.onBeforeDelete = func([]string) {
		delHookOnce.Do(func() { close(deleteStarted) })
		<-releaseDelete
	}
	cli.mu.Unlock()
	t.Cleanup(func() {
		cli.mu.Lock()
		cli.onBeforeDelete = nil
		cli.onBeforeCreate = nil
		cli.mu.Unlock()
	})

	recDoneCh := make(chan error, 1)
	go func() {
		recDoneCh <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
	}()
	select {
	case <-deleteStarted:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for reconcile delete RPC")
	}

	alterDoneCh := make(chan error, 1)
	go func() {
		if err := tk2.ExecToErr("alter table t_recheck affinity='table'"); err != nil {
			alterDoneCh <- err
			return
		}
		alterDoneCh <- tk2.ExecToErr("alter table t_recheck affinity_policy='fixed'")
	}()
	require.Eventually(t, func() bool {
		rows := tk3.MustQuery("select count(*) from mysql.tidb_ddl_job where type = ?", int(model.ActionAlterTableAffinity)).Rows()
		return len(rows) == 1 && rows[0][0] != "0"
	}, 10*time.Second, 10*time.Millisecond, "ALTER TABLE ... AFFINITY job must enter queue and wait on roundGate")
	select {
	case err := <-alterDoneCh:
		require.FailNowf(t, "ALTER TABLE ... AFFINITY finished while reconcile delete was in-flight", "err=%v", err)
	default:
	}

	close(releaseDelete)
	require.NoError(t, <-recDoneCh)
	require.NoError(t, <-alterDoneCh)
	cli.mu.Lock()
	cli.onBeforeDelete = nil
	cli.mu.Unlock()
	require.True(t, cli.hasGroup(groupID))
	require.Equal(t, "fixed", cli.groupPolicy(groupID))
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(groupID))
	require.Equal(t, "fixed", cli.groupPolicy(groupID))

	// 2. Re-enabling affinity, setting 'fixed', and dropping the table into
	// mysql.gc_delete_range concurrently with an in-flight delete must serialize
	// cleanly so RECOVER TABLE and a subsequent reconcile both preserve 'fixed'.
	tk.MustExec("create table t_recheck_gc(a int) affinity='table'")
	tblGC, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_recheck_gc"))
	require.NoError(t, err)
	gcGroupID := ddl.GetTableAffinityGroupID(codec, tblGC.Meta().ID)
	require.True(t, cli.hasGroup(gcGroupID))

	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'")
	cli.mu.Unlock()
	tk.MustExec("alter table t_recheck_gc affinity=''")
	require.True(t, cli.hasGroup(gcGroupID))
	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	cli.resetCalls()

	gcDeleteStarted := make(chan struct{})
	gcReleaseDelete := make(chan struct{})
	var gcDelOnce sync.Once
	cli.mu.Lock()
	cli.onBeforeDelete = func([]string) {
		gcDelOnce.Do(func() { close(gcDeleteStarted) })
		<-gcReleaseDelete
	}
	cli.mu.Unlock()

	gcRecDoneCh := make(chan error, 1)
	go func() {
		gcRecDoneCh <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
	}()
	select {
	case <-gcDeleteStarted:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for gc reconcile delete RPC")
	}

	gcAlterDoneCh := make(chan error, 1)
	go func() {
		if err := tk2.ExecToErr("alter table t_recheck_gc affinity='table'"); err != nil {
			gcAlterDoneCh <- err
			return
		}
		if err := tk2.ExecToErr("alter table t_recheck_gc affinity_policy='fixed'"); err != nil {
			gcAlterDoneCh <- err
			return
		}
		gcAlterDoneCh <- tk2.ExecToErr("drop table t_recheck_gc")
	}()
	require.Eventually(t, func() bool {
		rows := tk3.MustQuery("select count(*) from mysql.tidb_ddl_job where type = ?", int(model.ActionAlterTableAffinity)).Rows()
		return len(rows) == 1 && rows[0][0] != "0"
	}, 10*time.Second, 10*time.Millisecond)
	close(gcReleaseDelete)
	require.NoError(t, <-gcRecDoneCh)
	require.NoError(t, <-gcAlterDoneCh)
	cli.mu.Lock()
	cli.onBeforeDelete = nil
	cli.mu.Unlock()
	require.True(t, cli.hasGroup(gcGroupID), "dropped table moved into gc_delete_range must keep its group")
	require.Equal(t, "fixed", cli.groupPolicy(gcGroupID))

	tk.MustExec("recover table t_recheck_gc")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(gcGroupID))
	require.Equal(t, "fixed", cli.groupPolicy(gcGroupID), "recovered table must retain custom policy across subsequent reconcile")

	// 3. Stale repair serialization: even if reconcile has already entered PD
	// CreateAffinityGroups for a missing partition group, a concurrent
	// ALTER AFFINITY='' waits on roundGate, deletes the recreated partition group,
	// and lets EXCHANGE PARTITION + standalone ALTER AFFINITY='table' succeed
	// without PD range overlap.
	tk.MustExec("create table tp_exch(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tk.MustExec("create table t_exch_target(a int)")
	tpExch, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp_exch"))
	require.NoError(t, err)
	p0GroupID := ddl.GetPartitionAffinityGroupID(codec, tpExch.Meta().ID, tpExch.Meta().Partition.Definitions[0].ID)
	cli.deleteGroupDirect(p0GroupID)
	cli.resetCalls()

	exchCreateStarted := make(chan struct{})
	exchReleaseCreate := make(chan struct{})
	var exchCreateOnce sync.Once
	cli.mu.Lock()
	cli.onBeforeCreate = func([]string) {
		exchCreateOnce.Do(func() { close(exchCreateStarted) })
		<-exchReleaseCreate
	}
	cli.mu.Unlock()

	exchRecDoneCh := make(chan error, 1)
	go func() {
		exchRecDoneCh <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
	}()
	select {
	case <-exchCreateStarted:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for reconcile create RPC")
	}

	exchAlterDoneCh := make(chan error, 1)
	go func() {
		if err := tk2.ExecToErr("alter table tp_exch affinity=''"); err != nil {
			exchAlterDoneCh <- err
			return
		}
		exchAlterDoneCh <- tk2.ExecToErr("alter table tp_exch exchange partition p0 with table t_exch_target")
	}()
	require.Eventually(t, func() bool {
		rows := tk3.MustQuery("select count(*) from mysql.tidb_ddl_job where type = ?", int(model.ActionAlterTableAffinity)).Rows()
		return len(rows) == 1 && rows[0][0] != "0"
	}, 10*time.Second, 10*time.Millisecond)
	close(exchReleaseCreate)
	require.NoError(t, <-exchRecDoneCh)
	require.NoError(t, <-exchAlterDoneCh)
	cli.mu.Lock()
	cli.onBeforeCreate = nil
	cli.mu.Unlock()
	require.False(t, cli.hasGroup(p0GroupID))
	// Subsequent ALTER TABLE ... AFFINITY='table' on t_exch_target must succeed without PD range overlap.
	tk.MustExec("alter table t_exch_target affinity='table'")
	tExchTarget, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_exch_target"))
	require.NoError(t, err)
	require.True(t, cli.hasGroup(ddl.GetTableAffinityGroupID(codec, tExchTarget.Meta().ID)))

	// 4. An unrelated DDL advancing schema version defers the current round, and
	// the next round with a fresh snapshot converges cleanly.
	deferredOrphan := ddl.GetTableAffinityGroupID(codec, 995100)
	cli.seedGroup(deferredOrphan)
	var unrelatedOnce atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDelete", func() {
		if unrelatedOnce.CompareAndSwap(false, true) {
			tk2.MustExec("create table t_unrelated_bump(a int)")
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDelete")
	require.True(t, unrelatedOnce.Load())
	require.True(t, cli.hasGroup(deferredOrphan), "unrelated DDL mid-round defers deletion")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(deferredOrphan), "next round converges and deletes deferred orphan")

	// 5. Classic FLASHBACK CLUSTER waits on roundGate at StateDeleteOnly before
	// checkFlashbackAffinityGroups runs, so an in-flight orphan delete finishes
	// first and flashback fails closed instead of silently losing 'fixed'.
	if !kerneltype.IsNextGen() {
		t.Run("flashback cluster waits for in-flight orphan delete before validation", func(t *testing.T) {
			tk.MustExec("create table t_fb_fixed(a int) affinity='table'")
			tk.MustExec("alter table t_fb_fixed affinity_policy='fixed'")
			tblFB, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_fb_fixed"))
			require.NoError(t, err)
			fbGroupID := ddl.GetTableAffinityGroupID(codec, tblFB.Meta().ID)
			require.True(t, cli.hasGroup(fbGroupID))
			require.Equal(t, "fixed", cli.groupPolicy(fbGroupID))

			time.Sleep(10 * time.Millisecond)
			fbTS, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
			require.NoError(t, err)
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
				fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(fbTS).Add(10*time.Second))))

			cli.mu.Lock()
			cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'")
			cli.mu.Unlock()
			tk.MustExec("alter table t_fb_fixed affinity=''")
			require.True(t, cli.hasGroup(fbGroupID))
			require.Equal(t, "fixed", cli.groupPolicy(fbGroupID))
			cli.mu.Lock()
			cli.deleteErr = nil
			cli.mu.Unlock()
			cli.resetCalls()

			fbDeleteStarted := make(chan struct{})
			fbReleaseDelete := make(chan struct{})
			var fbDelOnce sync.Once
			cli.mu.Lock()
			cli.onBeforeDelete = func([]string) {
				fbDelOnce.Do(func() { close(fbDeleteStarted) })
				<-fbReleaseDelete
			}
			cli.mu.Unlock()
			t.Cleanup(func() {
				cli.mu.Lock()
				cli.onBeforeDelete = nil
				cli.mu.Unlock()
			})

			fbRecDoneCh := make(chan error, 1)
			go func() {
				fbRecDoneCh <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
			}()
			select {
			case <-fbDeleteStarted:
			case <-time.After(10 * time.Second):
				require.FailNow(t, "timed out waiting for flashback reconcile delete RPC")
			}

			fbSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(fbTS).Format(types.TimeFSPFormat))
			fbDoneCh := make(chan error, 1)
			go func() {
				fbDoneCh <- tk2.ExecToErr(fbSQL)
			}()

			// Wait until FLASHBACK CLUSTER reaches StateDeleteOnly and blocks on waitIdle.
			require.Eventually(t, func() bool {
				rows := tk3.MustQuery("admin show ddl jobs 5").Rows()
				for _, row := range rows {
					if len(row) >= 5 && fmt.Sprint(row[3]) == "flashback cluster" && fmt.Sprint(row[4]) == "delete only" {
						return true
					}
				}
				return false
			}, 10*time.Second, 10*time.Millisecond, "flashback cluster must reach delete only and wait on roundGate")
			select {
			case err := <-fbDoneCh:
				require.FailNowf(t, "flashback cluster finished while reconcile delete was in-flight", "err=%v", err)
			default:
			}

			close(fbReleaseDelete)
			require.NoError(t, <-fbRecDoneCh)
			fbErr := <-fbDoneCh
			require.ErrorContains(t, fbErr, "Detected affinity changes of table")
			require.False(t, cli.hasGroup(fbGroupID))
		})
	}

	// 6. waitIdle honours context cancellation while a reconcile round holds roundGate.
	t.Run("waitIdle returns immediately on context cancellation", func(t *testing.T) {
		cancelOrphan := ddl.GetTableAffinityGroupID(codec, 995101)
		cli.seedGroup(cancelOrphan)
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		cli.mu.Lock()
		cli.onBeforeDelete = func([]string) {
			once.Do(func() { close(started) })
			<-release
		}
		cli.mu.Unlock()
		t.Cleanup(func() {
			cli.mu.Lock()
			cli.onBeforeDelete = nil
			cli.mu.Unlock()
		})

		doneCh := make(chan error, 1)
		go func() {
			doneCh <- ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session())
		}()
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "timed out waiting for reconcile delete RPC")
		}

		waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, ddl.WaitAffinityReconcileIdleForTest(waitCtx, dom.DDL()), context.DeadlineExceeded)

		close(release)
		require.NoError(t, <-doneCh)
		require.False(t, cli.hasGroup(cancelOrphan))
	})
}

func TestAffinityReconcilePDReadBeforeSnapshot(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	ctx := context.Background()
	// One unrelated orphan keeps the round off the empty fast path.
	// The call count below shows PD was read before this snapshot transaction;
	// schema version advancing after S also defers deletion in the current round.
	cli.seedGroup(ddl.GetTableAffinityGroupID(store.GetCodec(), 995001))
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var once atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func() {
		if once.CompareAndSwap(false, true) {
			calls, _, _ := cli.snapshotCalls()
			require.Equal(t, 1, calls, "PD read must precede snapshot")
			tk2.MustExec("create table t_after_s(a int) affinity='table'")
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(ctx, dom.DDL(), tk.Session()))
	require.True(t, once.Load())
	tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t_after_s"))
	require.NoError(t, err)
	require.True(t, cli.hasGroup(ddl.GetTableAffinityGroupID(store.GetCodec(), tbl.Meta().ID)),
		"group created after snapshot S must not be deleted")
}

// deadlineCtx reports context.DeadlineExceeded after done is closed.
type deadlineCtx struct {
	context.Context
	done chan struct{}
}

func (d deadlineCtx) Err() error {
	select {
	case <-d.done:
		return context.DeadlineExceeded
	default:
		return d.Context.Err()
	}
}

func (d deadlineCtx) Done() <-chan struct{} {
	select {
	case <-d.done:
		return d.done
	default:
		return d.Context.Done()
	}
}

func TestAffinityReconcileRepairBisectPreservesContextError(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()
	tk.MustExec("create table t_bisect_left(a int) affinity='table'")
	tk.MustExec("create table t_bisect_right(a int) affinity='table'")
	leftTbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_bisect_left"))
	require.NoError(t, err)
	rightTbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_bisect_right"))
	require.NoError(t, err)
	leftID := ddl.GetTableAffinityGroupID(codec, leftTbl.Meta().ID)
	rightID := ddl.GetTableAffinityGroupID(codec, rightTbl.Meta().ID)
	cli.deleteGroupDirect(leftID, rightID)
	cli.resetCalls()

	expired := make(chan struct{})
	roundCtx := deadlineCtx{Context: context.Background(), done: expired}
	cli.mu.Lock()
	cli.createErr = fmt.Errorf("request pd http api failed with status: '400 Bad Request', body: 'overlap'")
	cli.onBeforeCreate = func(ids []string) {
		if len(ids) != 1 {
			return
		}
		cli.mu.Lock()
		cli.createErr = nil
		cli.mu.Unlock()
	}
	cli.onAfterCreate = func([]string) {
		close(expired)
	}
	cli.mu.Unlock()
	t.Cleanup(func() {
		cli.mu.Lock()
		cli.onBeforeCreate = nil
		cli.onAfterCreate = nil
		cli.createErr = nil
		cli.mu.Unlock()
	})

	err = ddl.ReconcileAffinityOnceForTest(roundCtx, dom.DDL(), tk.Session())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ids := []string{leftID, rightID}
	slices.Sort(ids)
	require.True(t, cli.hasGroup(ids[0]), "left half of a bisect must be created before the context ends")
	require.False(t, cli.hasGroup(ids[1]), "right half must not run after the context ends")
	_, createCalls, _ := cli.snapshotCalls()
	require.Len(t, createCalls, 2)
	require.Equal(t, ids, createCalls[0])
	require.Equal(t, []string{ids[0]}, createCalls[1])

	t.Run("two-pass repair finishes healthy chunks before per-group fallback", func(t *testing.T) {
		cli := newReconcilePDClient()
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		// Chunk 1 (100 groups, IDs 1000..1099) all overlap a retained third-party range;
		// Chunk 2 (10 groups, IDs 1100..1109) are healthy.
		// Pass 1 must repair Chunk 2 before Pass 2 retries Chunk 1 per-group.
		missing := make(map[string][]pdhttp.AffinityGroupKeyRange, 110)
		for i := range 110 {
			id := fmt.Sprintf("_tidb_t_%03d", 1000+i)
			start := tablecodec.EncodeTablePrefix(int64(1000 + i))
			end := tablecodec.EncodeTablePrefix(int64(1000 + i + 1))
			missing[id] = []pdhttp.AffinityGroupKeyRange{{StartKey: start, EndKey: end}}
		}
		cli.seedGroupWithRanges("custom_all_chunk1", []pdhttp.AffinityGroupKeyRange{{
			StartKey: tablecodec.EncodeTablePrefix(1000),
			EndKey:   tablecodec.EncodeTablePrefix(1100),
		}})

		err := ddl.RepairMissingAffinityGroupsForTest(context.Background(), missing)
		require.Error(t, err)
		require.ErrorContains(t, err, "400 Bad Request")
		for i := 100; i < 110; i++ {
			require.True(t, cli.hasGroup(fmt.Sprintf("_tidb_t_%03d", 1000+i)), "healthy chunk 2 must not be starved by conflicting chunk 1")
		}
		require.True(t, cli.hasGroup("custom_all_chunk1"))
		_, calls, _ := cli.snapshotCalls()
		// Pass 1 attempts Chunk 1 and Chunk 2 first; Pass 2 is bounded by Chunk 1 size (100).
		require.LessOrEqual(t, len(calls), 2+100)
		require.Len(t, calls[0], 100)
		require.Len(t, calls[1], 10)
	})

	t.Run("per-group fallback repairs lone healthy group in 99-of-100 conflicting chunk", func(t *testing.T) {
		cli := newReconcilePDClient()
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		// Single 100-group chunk: 2000..2098 overlap a retained third-party range;
		// only 2099 is healthy. Pass 2 per-group fallback must create 2099 in round 1.
		missing := make(map[string][]pdhttp.AffinityGroupKeyRange, 100)
		for i := range 100 {
			id := fmt.Sprintf("_tidb_t_%03d", 2000+i)
			start := tablecodec.EncodeTablePrefix(int64(2000 + i))
			end := tablecodec.EncodeTablePrefix(int64(2000 + i + 1))
			missing[id] = []pdhttp.AffinityGroupKeyRange{{StartKey: start, EndKey: end}}
		}
		cli.seedGroupWithRanges("custom_99_of_100", []pdhttp.AffinityGroupKeyRange{{
			StartKey: tablecodec.EncodeTablePrefix(2000),
			EndKey:   tablecodec.EncodeTablePrefix(2099),
		}})

		err := ddl.RepairMissingAffinityGroupsForTest(context.Background(), missing)
		require.Error(t, err)
		require.ErrorContains(t, err, "400 Bad Request")
		require.True(t, cli.hasGroup("_tidb_t_2099"), "healthy group 2099 must not starve behind 99 persistent conflicts")
		for i := range 99 {
			require.False(t, cli.hasGroup(fmt.Sprintf("_tidb_t_%03d", 2000+i)))
		}
		require.True(t, cli.hasGroup("custom_99_of_100"))
	})

	t.Run("per-group fallback repairs right-half healthy groups when left half all conflicts", func(t *testing.T) {
		cli := newReconcilePDClient()
		affinity.InitManager(cli)
		t.Cleanup(func() { affinity.InitManager(nil) })

		missing := make(map[string][]pdhttp.AffinityGroupKeyRange, 100)
		for i := range 100 {
			id := fmt.Sprintf("_tidb_t_%03d", 2000+i)
			start := tablecodec.EncodeTablePrefix(int64(2000 + i))
			end := tablecodec.EncodeTablePrefix(int64(2000 + i + 1))
			missing[id] = []pdhttp.AffinityGroupKeyRange{{StartKey: start, EndKey: end}}
		}
		cli.seedGroupWithRanges("custom_left_half", []pdhttp.AffinityGroupKeyRange{{
			StartKey: tablecodec.EncodeTablePrefix(2000),
			EndKey:   tablecodec.EncodeTablePrefix(2050),
		}})

		err := ddl.RepairMissingAffinityGroupsForTest(context.Background(), missing)
		require.Error(t, err)
		require.ErrorContains(t, err, "400 Bad Request")
		for i := 50; i < 100; i++ {
			require.True(t, cli.hasGroup(fmt.Sprintf("_tidb_t_%03d", 2000+i)), "healthy right half must be repaired in the first round")
		}
		for i := range 50 {
			require.False(t, cli.hasGroup(fmt.Sprintf("_tidb_t_%03d", 2000+i)))
		}
	})
}

func TestAffinityReconcileProtectsInFlightDDL(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	tk.MustExec("create table t_mut(a int) affinity='table'")
	tMut, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_mut"))
	require.NoError(t, err)
	mutGroupID := ddl.GetTableAffinityGroupID(codec, tMut.Meta().ID)

	restore := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner: func() bool { return true },
	})
	t.Cleanup(restore)

	// Stop DDL owner scheduler so synthetic jobs in mysql.tidb_ddl_job stay in-flight.
	require.NoError(t, dom.DDL().Stop())

	// 1. In-flight CREATE TABLE, TRUNCATE TABLE ("old,new"), TRUNCATE PARTITION, RECOVER TABLE,
	//    and ALTER AFFINITY (suppresses repair of mutGroupID).
	createGroup := ddl.GetTableAffinityGroupID(codec, 920001)
	truncOldGroup := ddl.GetTableAffinityGroupID(codec, 920002)
	truncNewGroup := ddl.GetTableAffinityGroupID(codec, 920003)
	truncPartNewGroup := ddl.GetPartitionAffinityGroupID(codec, 920004, 920005)
	recoverGroup := ddl.GetTableAffinityGroupID(codec, 920006)
	realOrphan := ddl.GetTableAffinityGroupID(codec, 920099)

	cli.deleteGroupDirect(mutGroupID)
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
		{id: 880010, tp: model.ActionAlterTableAffinity, tableIDs: fmt.Sprint(tMut.Meta().ID)},
	}
	for _, r := range inFlightRows {
		insertFakeDDLJobRow(t, tk, r.id, r.tp, "1", r.tableIDs)
		jobID := r.id
		t.Cleanup(func() { deleteFakeDDLJob(t, tk, jobID) })
	}

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))

	require.True(t, cli.hasGroup(createGroup))
	require.True(t, cli.hasGroup(truncOldGroup))
	require.True(t, cli.hasGroup(truncNewGroup))
	require.True(t, cli.hasGroup(truncPartNewGroup))
	require.True(t, cli.hasGroup(recoverGroup))
	require.False(t, cli.hasGroup(realOrphan))
	require.False(t, cli.hasGroup(mutGroupID), "reconcile must suppress repair while ALTER AFFINITY is in-flight")

	// 2. ActionCreateTables with table_ids="0" suppresses orphan deletion, while
	// unrelated zero-table-ID actions (e.g. a paused CREATE DATABASE) do not.
	batchOrphan := ddl.GetTableAffinityGroupID(codec, 920098)
	cli.seedGroup(batchOrphan)
	insertFakeDDLJobRow(t, tk, 880005, model.ActionCreateTables, "1", "0")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(batchOrphan), "ActionCreateTables must suppress orphan deletion")
	deleteFakeDDLJob(t, tk, 880005)
	insertFakeDDLJobRow(t, tk, 880007, model.ActionCreateSchema, "99", "0")
	t.Cleanup(func() { deleteFakeDDLJob(t, tk, 880007) })
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(batchOrphan), "paused CREATE DATABASE must not disable orphan deletion")
	deleteFakeDDLJob(t, tk, 880007)

	// 3. ActionFlashbackCluster skips the entire round (neither repairs nor deletes).
	flashbackOrphan := ddl.GetTableAffinityGroupID(codec, 920100)
	cli.seedGroup(flashbackOrphan)
	deleteFakeDDLJob(t, tk, 880010)
	insertFakeDDLJobRow(t, tk, 880006, model.ActionFlashbackCluster, "0", "0")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(flashbackOrphan))
	require.False(t, cli.hasGroup(mutGroupID))
	deleteFakeDDLJob(t, tk, 880006)
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(flashbackOrphan))
	require.True(t, cli.hasGroup(mutGroupID))
}

func TestAffinityReconcileConcurrentCommitAndRecover(t *testing.T) {
	ddlutil.EmulatorGCDisable()
	t.Cleanup(ddlutil.EmulatorGCEnable)

	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()
	safePoint := time.Now().Add(-time.Hour).Format("20060102-15:04:05 -0700")
	tk.MustExec("insert into mysql.tidb values ('tikv_gc_safe_point', ?, '') on duplicate key update variable_value = values(variable_value)", safePoint)
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.tidb where variable_name = 'tikv_gc_safe_point'")
	})

	// 1. DROP TABLE commits right after tidb_ddl_job read inside loadReconcileSnapshot ->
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
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs")
	require.True(t, droppedOnce.Load())
	require.True(t, cli.hasGroup(dropGroupID), "table dropped concurrently with snapshot must stay protected")

	// 2. CREATE TABLE creates its PD group and pauses BEFORE finishing; reconciler reads that group
	// in T1, then CREATE finishes before snapshot S so InfoSchema protects it.
	pdGroupCreatedCh := make(chan string, 1)
	releaseCreateCh := make(chan struct{})
	releaseCreate := sync.OnceFunc(func() { close(releaseCreateCh) })
	createCtx, cancelCreate := context.WithCancel(context.Background())
	createDoneCh := make(chan error, 1)
	createFinished := make(chan struct{})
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
		cli.mu.Lock()
		cli.onAfterCreate = nil
		cli.mu.Unlock()
		cancelCreate()
		releaseCreate()
		select {
		case <-createFinished:
		case <-time.After(5 * time.Second):
			_ = dom.DDL().Stop()
			select {
			case <-createFinished:
			case <-time.After(10 * time.Second):
				t.Error("timed out waiting for CREATE TABLE worker to exit")
			}
		}
	})

	go func() {
		defer close(createFinished)
		_, execErr := tk2.ExecWithContext(createCtx, "create table t_create_race(a int) affinity='table'")
		createDoneCh <- execErr
	}()

	var createGroupID string
	select {
	case createGroupID = <-pdGroupCreatedCh:
	case execErr := <-createDoneCh:
		require.FailNowf(t, "create table exited before reaching PD hook", "err=%v", execErr)
	case <-time.After(15 * time.Second):
		cancelCreate()
		releaseCreate()
		require.FailNow(t, "timed out waiting for CREATE TABLE to reach PD hook")
	}
	require.True(t, cli.hasGroup(createGroupID), "PD group must exist before T1 snapshot")

	var releasedOnce atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadPD", func() {
		if releasedOnce.CompareAndSwap(false, true) {
			releaseCreate()
			select {
			case err := <-createDoneCh:
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				require.FailNow(t, "timed out waiting for CREATE TABLE to finish")
			}
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadPD")
	require.True(t, releasedOnce.Load())
	require.True(t, cli.hasGroup(createGroupID), "table created before snapshot S must stay protected by InfoSchema")

	// 3. RECOVER TABLE commits during atomic snapshot without backward-transition tearing,
	// preserving both the PD group and its custom AFFINITY_POLICY.
	tk.MustExec("create table t_rec_snap(a int) affinity='table'")
	tk.MustExec("alter table t_rec_snap affinity_policy='fixed'")
	tblRec, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_rec_snap"))
	require.NoError(t, err)
	recGroupID := ddl.GetTableAffinityGroupID(codec, tblRec.Meta().ID)
	require.Equal(t, "fixed", cli.groupPolicy(recGroupID))
	tk.MustExec("drop table t_rec_snap")

	var recovered atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs", func() {
		if recovered.CompareAndSwap(false, true) {
			tk2.MustExec("recover table t_rec_snap")
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs")
	require.True(t, recovered.Load())
	require.True(t, cli.hasGroup(recGroupID), "recovered table group must never be deleted")
	require.Equal(t, "fixed", cli.groupPolicy(recGroupID), "recovered table custom policy must remain intact")
}

func TestAffinityReconcileLaggingInfoCacheAndConsecutiveEmptyDiffs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, 10*time.Minute)
	restoreBG := ddl.DisableAffinityReconcileBackgroundForTest(dom.DDL())
	t.Cleanup(restoreBG)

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

	// Ensure InfoCache has caught up to CREATE TABLE's schema version and no pending
	// SyncLoop global-version notification can race with the synthetic diff written below.
	adminCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnAdmin)
	var baseVer int64
	require.NoError(t, kv.RunInNewTxn(adminCtx, store, false, func(_ context.Context, txn kv.Transaction) error {
		var verErr error
		baseVer, verErr = meta.NewReader(txn).GetSchemaVersion()
		return verErr
	}))
	require.Eventually(t, func() bool {
		return dom.InfoSchema().SchemaMetaVersion() >= baseVer
	}, 5*time.Second, 10*time.Millisecond)
	globalVerCh := dom.DDL().SchemaSyncer().GlobalVersionCh()
drainGlobalVerCh:
	for {
		select {
		case _, ok := <-globalVerCh:
			if !ok {
				break drainGlobalVerCh
			}
		default:
			break drainGlobalVerCh
		}
	}
	require.NoError(t, dom.Reload())

	// 1. Advance KV schema version + non-empty SchemaDiff without updating InfoCache.
	var schVer int64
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

	// Lagging InfoCache must fail closed without calling Reload().
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.Less(t, dom.InfoSchema().SchemaMetaVersion(), schVer, "reconcileOnce must not call Reload()")
	require.True(t, cli.hasGroup(orphanID))

	// Cancelled context exits immediately without calling PD.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	callsBefore, _, _ := cli.snapshotCalls()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(cancelledCtx, dom.DDL(), tk.Session()))
	callsAfter, _, _ := cli.snapshotCalls()
	require.Equal(t, callsBefore, callsAfter)

	// Catch up InfoCache, then create 130 consecutive empty schema versions (simulating
	// >128 failed/cancelled DDLs). Reconciler must skip all empty diffs without wedging.
	require.NoError(t, dom.Reload())
	require.Equal(t, schVer, dom.InfoSchema().SchemaMetaVersion())
	for range 130 {
		require.NoError(t, kv.RunInNewTxn(adminCtx, store, true, func(_ context.Context, txn kv.Transaction) error {
			_, genErr := meta.NewMutator(txn).GenSchemaVersion()
			return genErr
		}))
	}
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(orphanID), "consecutive empty schema diffs must not wedge reconciliation")

	// 2. InfoCache version gap: InfoCache has [N+1, N-1] while snapshot needs non-empty version N -> fails closed.
	isBefore := dom.InfoSchema()
	verBefore := isBefore.SchemaMetaVersion()
	tk.MustExec("create table t_gap_active(a int) affinity='table'")
	tblActive, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_gap_active"))
	require.NoError(t, err)
	activeGroupID := ddl.GetTableAffinityGroupID(store.GetCodec(), tblActive.Meta().ID)
	verTarget := dom.InfoSchema().SchemaMetaVersion()
	require.Greater(t, verTarget, verBefore)

	gapOrphanID := ddl.GetTableAffinityGroupID(store.GetCodec(), 993001)
	cli.seedGroup(gapOrphanID)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var injectedGap atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func() {
		if injectedGap.CompareAndSwap(false, true) {
			tk2.MustExec("create table t_gap_newer(a int)")
			isNewer := dom.InfoSchema()
			require.Greater(t, isNewer.SchemaMetaVersion(), verTarget)

			dom.InfoCache().Reset(16)
			require.True(t, dom.InfoCache().Insert(isBefore, 1))
			require.True(t, dom.InfoCache().Insert(isNewer, 2))
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn")
	require.True(t, injectedGap.Load())
	require.True(t, cli.hasGroup(activeGroupID))
	require.True(t, cli.hasGroup(gapOrphanID), "cache version gap must fail closed and skip deletion")

	require.NoError(t, dom.Reload())
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(activeGroupID))
	require.False(t, cli.hasGroup(gapOrphanID))
}

func TestAffinityReconcileSteadyStateAndFastPath(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	// 1. Empty PD + InfoSchema V1 with 0 affinity tables takes the fast path without querying tidb_ddl_job.
	origCacheSize := tk.MustQuery("select @@global.tidb_schema_cache_size").Rows()[0][0]
	t.Cleanup(func() {
		tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %v", origCacheSize))
	})
	tk.MustExec("set @@global.tidb_schema_cache_size = 0")
	tk.MustExec("create table t_v1_no_affinity(a int)")
	latest := dom.InfoSchema()
	isV2, _ := infoschema.IsV2(latest)
	require.False(t, isV2, "tidb_schema_cache_size=0 must switch InfoSchema to V1")
	require.NotEmpty(t, latest.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute))

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")
	tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %v", origCacheSize))

	// 2. Steady state (pdGroups == expectedGroups) must NOT scan mysql.gc_delete_range.
	tk.MustExec("create table t_steady(a int) affinity='table'")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")

	// 3. >100 missing partition groups are repaired in chunks of <= 100.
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
	cli.resetCalls()

	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	_, createCalls, _ := cli.snapshotCalls()
	require.Len(t, createCalls, 2)
	require.Len(t, createCalls[0], 100)
	require.Len(t, createCalls[1], 20)
	for _, id := range missingIDs {
		require.True(t, cli.hasGroup(id))
	}
}

func TestAffinityReconcileFailClosedAlterFallbackAndOwnerLoss(t *testing.T) {
	store, dom, tk, cli := setupReconcileTest(t)
	codec := store.GetCodec()

	orphanID := ddl.GetTableAffinityGroupID(codec, 930001)
	cli.seedGroup(orphanID)

	// 1. tidb_ddl_job query error -> fail-closed, 0 deletions.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr", "return(true)")
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr")
	require.True(t, cli.hasGroup(orphanID))

	// 2. gc_delete_range query error -> fail-closed, 0 deletions.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr", "return(true)")
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr")
	require.True(t, cli.hasGroup(orphanID))

	// 3. Delete runs before repair so PITR/restore key-range overlaps converge in one pass:
	// an orphan partition group holding [t<id>, t<id+1>) must be deleted before creating
	// the live table's group on the same range (PD rejects overlapping ranges with HTTP 400).
	tk.MustExec("create table t_pitr_overlap(a int) affinity='table'")
	tPITR, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_pitr_overlap"))
	require.NoError(t, err)
	pitrTableID := tPITR.Meta().ID
	liveGroupID := ddl.GetTableAffinityGroupID(codec, pitrTableID)
	conflictingOrphanID := ddl.GetPartitionAffinityGroupID(codec, pitrTableID+1000, pitrTableID)
	startKey := tablecodec.EncodeTablePrefix(pitrTableID)
	endKey := tablecodec.EncodeTablePrefix(pitrTableID + 1)
	if codec != nil {
		startKey, endKey = codec.EncodeRegionRange(startKey, endKey)
	}
	cli.deleteGroupDirect(liveGroupID)
	cli.seedGroupWithRanges(conflictingOrphanID, []pdhttp.AffinityGroupKeyRange{{StartKey: startKey, EndKey: endKey}})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.False(t, cli.hasGroup(conflictingOrphanID), "conflicting orphan must be deleted before repair")
	require.True(t, cli.hasGroup(liveGroupID), "live group must be created once conflicting orphan is removed")

	// 3b. A single persistent HTTP 400 overlap (e.g. against a third-party PD group)
	// falls back to per-group creation so unrelated healthy missing tables still converge,
	// whereas transient 5xx/429 errors must not split a multi-group batch into per-group RPCs.
	tk.MustExec("create table t_overlap_bad(a int) affinity='table'")
	tk.MustExec("create table t_overlap_good1(a int) affinity='table'")
	tk.MustExec("create table t_overlap_good2(a int) affinity='table'")
	tOverlapBad, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_overlap_bad"))
	require.NoError(t, err)
	tOverlapGood1, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_overlap_good1"))
	require.NoError(t, err)
	tOverlapGood2, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_overlap_good2"))
	require.NoError(t, err)
	badOverlapID := ddl.GetTableAffinityGroupID(codec, tOverlapBad.Meta().ID)
	goodOverlapID1 := ddl.GetTableAffinityGroupID(codec, tOverlapGood1.Meta().ID)
	goodOverlapID2 := ddl.GetTableAffinityGroupID(codec, tOverlapGood2.Meta().ID)
	cli.deleteGroupDirect(badOverlapID, goodOverlapID1, goodOverlapID2)
	badStart := tablecodec.EncodeTablePrefix(tOverlapBad.Meta().ID)
	badEnd := tablecodec.EncodeTablePrefix(tOverlapBad.Meta().ID + 1)
	if codec != nil {
		badStart, badEnd = codec.EncodeRegionRange(badStart, badEnd)
	}
	cli.seedGroupWithRanges("custom_app_overlap", []pdhttp.AffinityGroupKeyRange{{StartKey: badStart, EndKey: badEnd}})
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup("custom_app_overlap"), "third-party group must never be deleted")
	require.False(t, cli.hasGroup(badOverlapID))
	require.True(t, cli.hasGroup(goodOverlapID1), "healthy table in same batch must still be repaired via per-group fallback")
	require.True(t, cli.hasGroup(goodOverlapID2), "healthy table in same batch must still be repaired via per-group fallback")
	// Remove third-party blocker and verify transient 503 does not split a multi-group batch.
	cli.deleteGroupDirect("custom_app_overlap", goodOverlapID1, goodOverlapID2)
	cli.mu.Lock()
	cli.createErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary outage'")
	cli.mu.Unlock()
	cli.resetCalls()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.createErr = nil
	cli.mu.Unlock()
	_, createCalls503, _ := cli.snapshotCalls()
	require.NotEmpty(t, createCalls503)
	for _, call := range createCalls503 {
		require.Len(t, call, 3, "transient 5xx must not split multi-group create batch")
	}
	cli.mu.Lock()
	cli.createErr = fmt.Errorf("request pd http api failed with status: '429 Too Many Requests', body: 'slow down'")
	cli.mu.Unlock()
	cli.resetCalls()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.createErr = nil
	cli.mu.Unlock()
	_, createCalls429, _ := cli.snapshotCalls()
	require.NotEmpty(t, createCalls429)
	for _, call := range createCalls429 {
		require.Len(t, call, 3, "429 must not split multi-group create batch")
	}
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(badOverlapID))
	require.True(t, cli.hasGroup(goodOverlapID1))
	require.True(t, cli.hasGroup(goodOverlapID2))

	// 4. Delete failure does not starve missing-group repair, and repair failure does not starve orphan deletion.
	tk.MustExec("create table t_repair_err(a int) affinity='table'")
	tRepairErr, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_repair_err"))
	require.NoError(t, err)
	repairGroupID := ddl.GetTableAffinityGroupID(codec, tRepairErr.Meta().ID)
	orphanDuringRepairErr := ddl.GetTableAffinityGroupID(codec, 930003)
	cli.seedGroup(orphanDuringRepairErr)
	require.True(t, cli.hasGroup(orphanDuringRepairErr))
	cli.deleteGroupDirect(repairGroupID)
	cli.mu.Lock()
	cli.createErr = fmt.Errorf("request pd http api failed with status: '%d Bad Request', body: 'injected repair failure'", http.StatusBadRequest)
	cli.mu.Unlock()
	cli.resetCalls()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	cli.mu.Lock()
	cli.createErr = nil
	cli.mu.Unlock()
	require.False(t, cli.hasGroup(orphanDuringRepairErr), "orphan deletion must still complete even when repair fails")
	require.False(t, cli.hasGroup(repairGroupID))

	// Delete failure must not prevent repairing missing groups.
	orphanDuringDelErr := ddl.GetTableAffinityGroupID(codec, 930002)
	cli.seedGroup(orphanDuringDelErr)
	cli.mu.Lock()
	cli.deleteErr = fmt.Errorf("request pd http api failed with status: '503 Service Unavailable', body: 'temporary error'")
	cli.mu.Unlock()
	require.Error(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(repairGroupID), "repair must still succeed when orphan delete fails")
	require.True(t, cli.hasGroup(orphanDuringDelErr))

	// 5. ALTER TABLE ... AFFINITY = '' with PD delete failure -> DDL succeeds, reconcile cleans up.
	tk.MustExec("create table t_alter(a int) affinity='table'")
	tAlter, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_alter"))
	require.NoError(t, err)
	alterGroupID := ddl.GetTableAffinityGroupID(codec, tAlter.Meta().ID)
	require.True(t, cli.hasGroup(alterGroupID))

	tk.MustExec("alter table t_alter affinity=''")
	require.True(t, cli.hasGroup(alterGroupID))

	cli.mu.Lock()
	cli.deleteErr = nil
	cli.mu.Unlock()
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	require.True(t, cli.hasGroup(repairGroupID))
	require.False(t, cli.hasGroup(alterGroupID))
	require.False(t, cli.hasGroup(orphanDuringDelErr))

	// 6. Ownership loss before PD delete/repair aborts without calling PD.
	var isOwner atomic.Bool
	isOwner.Store(true)
	restoreOwner := ddl.ConfigureAffinityReconcilerForTest(dom.DDL(), ddl.AffinityReconcilerConfigForTest{
		IsOwner: func() bool { return isOwner.Load() },
	})
	t.Cleanup(restoreOwner)

	cli.deleteGroupDirect(repairGroupID)
	ownerOrphanID := ddl.GetTableAffinityGroupID(codec, 982001)
	cli.seedGroup(ownerOrphanID)
	cli.resetCalls()

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDelete", func() {
		isOwner.Store(false)
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDelete")
	_, createCalls, deleteBatches := cli.snapshotCalls()
	require.Empty(t, deleteBatches)
	require.Empty(t, createCalls, "losing ownership during delete must skip repair as well")
	require.False(t, cli.hasGroup(repairGroupID))
	require.True(t, cli.hasGroup(ownerOrphanID))

	isOwner.Store(true)
	cli.deleteGroupDirect(ownerOrphanID)
	cli.resetCalls()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepair", func() {
		isOwner.Store(false)
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepair")
	_, createCalls, _ = cli.snapshotCalls()
	require.Empty(t, createCalls)
	require.False(t, cli.hasGroup(repairGroupID))

	// 7. Round context cancellation/timeout between delete and repair returns ctx.Err()
	// instead of nil so runOneTick logs the incomplete round.
	isOwner.Store(true)
	ctxCancelOrphan := ddl.GetTableAffinityGroupID(codec, 982002)
	cli.seedGroup(ctxCancelOrphan)
	roundCtx, cancelRound := context.WithCancel(context.Background())
	cli.mu.Lock()
	cli.onBeforeDelete = func([]string) {
		cancelRound()
	}
	cli.mu.Unlock()
	t.Cleanup(func() {
		cli.mu.Lock()
		cli.onBeforeDelete = nil
		cli.mu.Unlock()
		cancelRound()
	})
	cli.resetCalls()
	err = ddl.ReconcileAffinityOnceForTest(roundCtx, dom.DDL(), tk.Session())
	cli.mu.Lock()
	cli.onBeforeDelete = nil
	cli.mu.Unlock()
	require.ErrorIs(t, err, context.Canceled)
	_, createCalls, deleteBatches = cli.snapshotCalls()
	require.Len(t, deleteBatches, 1)
	require.Empty(t, createCalls, "cancelled round must skip repair")
	require.False(t, cli.hasGroup(ctxCancelOrphan))
	require.False(t, cli.hasGroup(repairGroupID))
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
	group1 := ddl.GetTableAffinityGroupID(codec, 992001)
	cli.seedGroup(group1)
	insertFakeDDLJobRow(t, tk2, 882001, model.ActionRecoverTable, "1", "992001")
	t.Cleanup(func() { deleteFakeDDLJob(t, tk2, 882001) })
	currMinJobID.Store(882001)

	var raced atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", func() {
		if raced.CompareAndSwap(false, true) {
			deleteFakeDDLJob(t, tk2, 882001)
			currMinJobID.Store(882002)
		}
	})
	require.NoError(t, ddl.ReconcileAffinityOnceForTest(context.Background(), dom.DDL(), tk.Session()))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn")
	require.True(t, raced.Load())
	require.True(t, cli.hasGroup(group1), "snapshot must use pre-Begin minJobID and protect group1")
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
	store, dom, tk, cli := setupReconcileTest(t)
	orphanGroup := ddl.GetTableAffinityGroupID(store.GetCodec(), 994001)
	cli.seedGroup(orphanGroup)

	reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelReconcile()

	var sawMetaGet atomic.Bool
	wrapped := &wrappedTxnSessionCtx{
		Context: tk.Session(),
		onGet: func(ctx context.Context, seq int, next func(context.Context) (kv.ValueEntry, error)) (kv.ValueEntry, error) {
			if ctx.Done() == nil {
				return kv.ValueEntry{}, fmt.Errorf("meta.NewReader KV Get must receive cancellable context, not context.TODO()")
			}
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				return kv.ValueEntry{}, fmt.Errorf("meta.NewReader KV Get must carry reconciler deadline")
			}
			if seq == 2 {
				sawMetaGet.Store(true)
				cancelReconcile()
				select {
				case <-ctx.Done():
					return kv.ValueEntry{}, ctx.Err()
				case <-time.After(time.Second):
					return kv.ValueEntry{}, fmt.Errorf("meta.NewReader KV Get context was not derived from reconciler context")
				}
			}
			return next(ctx)
		},
	}

	err := ddl.ReconcileAffinityOnceForTest(reconcileCtx, dom.DDL(), wrapped)
	require.True(t, sawMetaGet.Load(), "reconcile must enter meta KV Get")
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, cli.hasGroup(orphanGroup), "cancelled snapshot must not delete orphan")
}
