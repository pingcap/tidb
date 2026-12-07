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

package ddl

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const affinityCleanupTimeout = 10 * time.Second

// GetTableAffinityGroupID returns the affinity group ID for a table, including
// the keyspace ID when the table uses a NextGen keyspace codec.
// Classic format: _tidb_t_{tableID}.
// NextGen format: _tidb_ks{keyspaceID}_t_{tableID}.
func GetTableAffinityGroupID(codec tikv.Codec, tableID int64) string {
	if label.UseKeyspaceAwareRules(codec) {
		return fmt.Sprintf("_tidb_ks%d_t_%d", codec.GetKeyspaceID(), tableID)
	}
	return fmt.Sprintf("_tidb_t_%d", tableID)
}

// GetPartitionAffinityGroupID returns the affinity group ID for a partition,
// including the keyspace ID when the partition uses a NextGen keyspace codec.
// Classic format: _tidb_pt_{tableID}_p{partitionID}.
// NextGen format: _tidb_ks{keyspaceID}_pt_{tableID}_p{partitionID}.
func GetPartitionAffinityGroupID(codec tikv.Codec, tableID, partitionID int64) string {
	if label.UseKeyspaceAwareRules(codec) {
		return fmt.Sprintf("_tidb_ks%d_pt_%d_p%d", codec.GetKeyspaceID(), tableID, partitionID)
	}
	return fmt.Sprintf("_tidb_pt_%d_p%d", tableID, partitionID)
}

// affinityGroupIDPrefix returns the group ID prefix shared by all affinity
// groups in the namespace of codec (Classic or the current NextGen keyspace).
func affinityGroupIDPrefix(codec tikv.Codec) string {
	if label.UseKeyspaceAwareRules(codec) {
		return fmt.Sprintf("_tidb_ks%d_", codec.GetKeyspaceID())
	}
	return "_tidb_"
}

// ParseAffinityGroupID strictly parses an affinity group ID belonging to the
// namespace of codec (Classic or the current NextGen keyspace).
// It rejects IDs from other keyspaces, Classic IDs under NextGen, NextGen IDs
// under Classic, non-_tidb_ IDs, non-positive IDs, leading zeros, and trailing data.
func ParseAffinityGroupID(codec tikv.Codec, groupID string) (tableID, partitionID int64, isPartition, ok bool) {
	rest, hasPrefix := strings.CutPrefix(groupID, affinityGroupIDPrefix(codec))
	if !hasPrefix {
		return 0, 0, false, false
	}

	if rawTableID, isTable := strings.CutPrefix(rest, "t_"); isTable {
		tid, err := strconv.ParseInt(rawTableID, 10, 64)
		if err != nil || tid <= 0 || GetTableAffinityGroupID(codec, tid) != groupID {
			return 0, 0, false, false
		}
		return tid, 0, false, true
	}

	if rawPart, isPart := strings.CutPrefix(rest, "pt_"); isPart {
		rawTableID, rawPartID, found := strings.Cut(rawPart, "_p")
		if !found {
			return 0, 0, false, false
		}
		tid, err1 := strconv.ParseInt(rawTableID, 10, 64)
		pid, err2 := strconv.ParseInt(rawPartID, 10, 64)
		if err1 != nil || err2 != nil || tid <= 0 || pid <= 0 || GetPartitionAffinityGroupID(codec, tid, pid) != groupID {
			return 0, 0, false, false
		}
		return tid, pid, true, true
	}

	return 0, 0, false, false
}

func buildAffinityGroupKeyRange(codec tikv.Codec, physicalID int64) pdhttp.AffinityGroupKeyRange {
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

// buildAffinityGroupDefinitions constructs affinity group definitions based on table's affinity configuration.
// It generates affinity group IDs in two different formats depending on the affinity level.
// In NextGen, the keyspace ID is included with an explicit marker to keep IDs
// unique when different keyspaces allocate the same table ID.
func buildAffinityGroupDefinitions(codec tikv.Codec, tblInfo *model.TableInfo, partitionDefs []model.PartitionDefinition) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	if tblInfo == nil || tblInfo.Affinity == nil {
		return nil, nil
	}

	switch tblInfo.Affinity.Level {
	case ast.TableAffinityLevelTable:
		groupID := GetTableAffinityGroupID(codec, tblInfo.ID)
		return map[string][]pdhttp.AffinityGroupKeyRange{
			groupID: {buildAffinityGroupKeyRange(codec, tblInfo.ID)},
		}, nil
	case ast.TableAffinityLevelPartition:
		definitions := partitionDefs
		if definitions == nil && tblInfo.GetPartitionInfo() != nil {
			definitions = tblInfo.GetPartitionInfo().Definitions
		}
		if len(definitions) == 0 {
			return nil, errors.Errorf("partition affinity requires partition definitions for table %s (ID: %d), table metadata may be corrupted", tblInfo.Name.O, tblInfo.ID)
		}

		groups := make(map[string][]pdhttp.AffinityGroupKeyRange, len(definitions))
		for _, def := range definitions {
			groupID := GetPartitionAffinityGroupID(codec, tblInfo.ID, def.ID)
			groups[groupID] = []pdhttp.AffinityGroupKeyRange{buildAffinityGroupKeyRange(codec, def.ID)}
		}
		return groups, nil
	default:
		return nil, errors.Errorf("invalid affinity level: %s for table %s (ID: %d)", tblInfo.Affinity.Level, tblInfo.Name.O, tblInfo.ID)
	}
}

func collectAffinityGroupIDs(groups map[string][]pdhttp.AffinityGroupKeyRange) []string {
	if len(groups) == 0 {
		return nil
	}
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	return ids
}

// createTableAffinityGroupsInPD creates affinity groups for a table in PD.
// With no partition definitions, it uses all partitions of the table.
// Callers that intend to create groups for only selected partitions must skip
// this call if their selection is empty. Callers must handle creation errors
// according to whether the DDL can still be rolled back.
// Used by: CREATE TABLE, ALTER TABLE AFFINITY = 'xxx'.
func createTableAffinityGroupsInPD(jobCtx *jobContext, tblInfo *model.TableInfo, partitionDefs ...model.PartitionDefinition) error {
	return createReplacementAffinityGroupsInPD(jobCtx, tblInfo, nil, partitionDefs...)
}

// createReplacementAffinityGroupsInPD creates the affinity groups of a table in
// PD as createTableAffinityGroupsInPD does. A new group takes the balance policy
// of the group that inheritPolicyFrom maps its ID to, so that the groups that
// TRUNCATE creates keep the policies of the groups they replace.
// Used by: TRUNCATE TABLE, TRUNCATE PARTITION.
func createReplacementAffinityGroupsInPD(jobCtx *jobContext, tblInfo *model.TableInfo, inheritPolicyFrom map[string]string, partitionDefs ...model.PartitionDefinition) error {
	if tblInfo == nil || tblInfo.Affinity == nil {
		return nil
	}

	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = jobCtx.ctx
	}
	codec := jobCtx.store.GetCodec()

	if len(partitionDefs) == 0 {
		partitionDefs = nil
	}
	groups, err := buildAffinityGroupDefinitions(codec, tblInfo, partitionDefs)
	if err != nil {
		return errors.Trace(err)
	}

	if len(groups) == 0 {
		return nil
	}

	logutil.DDLLogger().Info("creating affinity groups in PD",
		zap.Int64("tableID", tblInfo.ID),
		zap.Strings("groupIDs", collectAffinityGroupIDs(groups)),
		zap.Int("inheritPolicyCount", len(inheritPolicyFrom)))
	if err := affinity.CreateReplacementGroupsIfNotExists(ctx, groups, inheritPolicyFrom); err != nil {
		return errors.Trace(err)
	}

	return nil
}

// affinityPolicySourcesOfTruncateTable maps the affinity groups that TRUNCATE
// TABLE creates for newTblInfo to the groups of oldTblInfo they replace. The
// partitions keep their order and get new IDs.
func affinityPolicySourcesOfTruncateTable(codec tikv.Codec, oldTblInfo, newTblInfo *model.TableInfo) map[string]string {
	if oldTblInfo.Affinity == nil || newTblInfo.Affinity == nil || oldTblInfo.Affinity.Level != newTblInfo.Affinity.Level {
		return nil
	}
	switch newTblInfo.Affinity.Level {
	case ast.TableAffinityLevelTable:
		return map[string]string{
			GetTableAffinityGroupID(codec, newTblInfo.ID): GetTableAffinityGroupID(codec, oldTblInfo.ID),
		}
	case ast.TableAffinityLevelPartition:
		oldPi, newPi := oldTblInfo.GetPartitionInfo(), newTblInfo.GetPartitionInfo()
		if oldPi == nil || newPi == nil || len(oldPi.Definitions) != len(newPi.Definitions) {
			return nil
		}
		sources := make(map[string]string, len(newPi.Definitions))
		for i := range newPi.Definitions {
			newID := GetPartitionAffinityGroupID(codec, newTblInfo.ID, newPi.Definitions[i].ID)
			sources[newID] = GetPartitionAffinityGroupID(codec, oldTblInfo.ID, oldPi.Definitions[i].ID)
		}
		return sources
	default:
		return nil
	}
}

// affinityPolicySourcesOfTruncatePartition maps the affinity groups of the
// partitions that TRUNCATE PARTITION gives the IDs newIDs to the groups of the
// partitions with the IDs oldIDs.
func affinityPolicySourcesOfTruncatePartition(codec tikv.Codec, tblInfo *model.TableInfo, oldIDs, newIDs []int64) map[string]string {
	if tblInfo.Affinity == nil || tblInfo.Affinity.Level != ast.TableAffinityLevelPartition {
		return nil
	}
	sources := make(map[string]string, len(newIDs))
	for i := range newIDs {
		sources[GetPartitionAffinityGroupID(codec, tblInfo.ID, newIDs[i])] = GetPartitionAffinityGroupID(codec, tblInfo.ID, oldIDs[i])
	}
	return sources
}

// affinityPolicyGroupIDs returns the IDs of the affinity groups whose balance
// policy ALTER TABLE ... AFFINITY_POLICY sets: all the groups of the table, or
// the groups of the named partitions.
func affinityPolicyGroupIDs(codec tikv.Codec, tblInfo *model.TableInfo, partitionNames []ast.CIStr) ([]string, error) {
	if tblInfo.Affinity == nil {
		return nil, dbterror.ErrCannotSetAffinityOnTable.FastGenByArgs("AFFINITY_POLICY", "table without AFFINITY")
	}
	if len(partitionNames) == 0 {
		groups, err := buildAffinityGroupDefinitions(codec, tblInfo, nil)
		if err != nil {
			return nil, errors.Trace(err)
		}
		ids := collectAffinityGroupIDs(groups)
		slices.Sort(ids)
		return ids, nil
	}
	if tblInfo.Affinity.Level != ast.TableAffinityLevelPartition {
		return nil, dbterror.ErrCannotSetAffinityOnTable.FastGenByArgs(
			"AFFINITY_POLICY", fmt.Sprintf("partition of a table with AFFINITY='%s'", tblInfo.Affinity.Level))
	}
	ids := make([]string, 0, len(partitionNames))
	for _, name := range partitionNames {
		partitionID, err := tables.FindPartitionByName(tblInfo, name.L)
		if err != nil {
			return nil, errors.Trace(err)
		}
		ids = append(ids, GetPartitionAffinityGroupID(codec, tblInfo.ID, partitionID))
	}
	return ids, nil
}

// setAffinityPolicyInPD sets the balance policy of the affinity groups of a
// table in PD, which stores the policy only there.
func setAffinityPolicyInPD(jobCtx *jobContext, tblInfo *model.TableInfo, groupIDs []string, policy string) error {
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = jobCtx.ctx
	}
	logutil.DDLLogger().Info("setting the balance policy of affinity groups in PD",
		zap.Int64("tableID", tblInfo.ID),
		zap.String("policy", policy),
		zap.Int("groupCount", len(groupIDs)))
	err := affinity.UpdateGroupPoliciesWithRetry(ctx, groupIDs, policy)
	switch errors.Cause(err) {
	case nil:
		return nil
	case affinity.ErrGroupNotFound:
		return errors.Annotatef(err, "an affinity group of table %s does not exist in PD, and ALTER TABLE ... AFFINITY = '%s' creates the missing groups",
			tblInfo.Name.O, tblInfo.Affinity.Level)
	case affinity.ErrPolicyNotSupported:
		return errors.Trace(err)
	default:
		return errors.Annotate(err, "failed to set the balance policy of affinity groups in PD")
	}
}
func deleteTableAffinityGroupsWithTimeout(jobCtx *jobContext, tblInfo *model.TableInfo, partitionDefs []model.PartitionDefinition) error {
	// Rollback and post-commit cleanup can run after the step context is canceled.
	ctx, cancel := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	defer cancel()
	groups, err := buildAffinityGroupDefinitions(jobCtx.store.GetCodec(), tblInfo, partitionDefs)
	if err != nil {
		return errors.Trace(err)
	}
	return affinity.DeleteGroupsWithRetry(ctx, collectAffinityGroupIDs(groups))
}

// partitionDefinitionsFromIDs returns an explicit list even when ids is empty.
// A nil list would select all of a table's partitions for affinity operations.
func partitionDefinitionsFromIDs(ids []int64) []model.PartitionDefinition {
	definitions := make([]model.PartitionDefinition, 0, len(ids))
	for _, id := range ids {
		definitions = append(definitions, model.PartitionDefinition{ID: id})
	}
	return definitions
}

func buildRetiredTableAffinityGroupIDs(codec tikv.Codec, affinityInfo *model.TableAffinityInfo, tableID int64, partitionIDs []int64) []string {
	if affinityInfo == nil || tableID == 0 {
		return nil
	}
	switch affinityInfo.Level {
	case ast.TableAffinityLevelTable:
		return []string{GetTableAffinityGroupID(codec, tableID)}
	case ast.TableAffinityLevelPartition:
		if len(partitionIDs) == 0 {
			return nil
		}
		ids := make([]string, 0, len(partitionIDs))
		for _, pid := range partitionIDs {
			ids = append(ids, GetPartitionAffinityGroupID(codec, tableID, pid))
		}
		slices.Sort(ids)
		return ids
	default:
		return nil
	}
}

func jobHistoryTableAffinity(job *model.Job) *model.TableAffinityInfo {
	if job == nil || job.BinlogInfo == nil || job.BinlogInfo.TableInfo == nil {
		return nil
	}
	return job.BinlogInfo.TableInfo.Affinity
}

// inspectRetiredAffinityTargets inspects a finished job purely in memory without
// etcd or PD I/O. Single-table jobs return their retired group IDs directly;
// DROP DATABASE returns AllDroppedTableIDs when PD group listing is required.
func inspectRetiredAffinityTargets(codec tikv.Codec, job *model.Job) (groupIDs []string, droppedSchemaIDs []int64, err error) {
	if job == nil || (!job.IsDone() && !job.IsSynced()) {
		return nil, nil, nil
	}
	switch job.Type {
	case model.ActionDropTable, model.ActionDropMaterializedView,
		model.ActionDropMaterializedViewLog, model.ActionDropMaterializedViewShadow:
		aff := jobHistoryTableAffinity(job)
		if aff == nil {
			return nil, nil, nil
		}
		args, err := model.GetFinishedDropTableArgs(job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil, nil
	case model.ActionTruncateTable:
		aff := jobHistoryTableAffinity(job)
		if aff == nil {
			return nil, nil, nil
		}
		args, err := model.GetFinishedTruncateTableArgs(job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil, nil
	case model.ActionTruncateTablePartition:
		aff := jobHistoryTableAffinity(job)
		if aff == nil || aff.Level != ast.TableAffinityLevelPartition {
			return nil, nil, nil
		}
		args, err := model.GetFinishedTruncateTableArgs(job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		return buildRetiredTableAffinityGroupIDs(codec, aff, job.TableID, args.OldPartitionIDs), nil, nil
	case model.ActionMViewRefreshOutOfPlaceCutover:
		args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		if !args.OldMViewHasAffinity || args.OldMViewID == 0 {
			return nil, nil, nil
		}
		return []string{GetTableAffinityGroupID(codec, args.OldMViewID)}, nil, nil
	case model.ActionDropSchema:
		args, err := model.GetFinishedDropSchemaArgs(job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		if (args.HasAffinityTables != nil && !*args.HasAffinityTables) || len(args.AllDroppedTableIDs) == 0 {
			return nil, nil, nil
		}
		return nil, args.AllDroppedTableIDs, nil
	default:
		return nil, nil, nil
	}
}

// ResolveRetiredAffinityGroupIDs returns the PD affinity group IDs retired by a
// finished DDL job for delete-range GC after the safe point. Single-table DDLs
// reconstruct group IDs directly from the job's table and partition IDs;
// DROP DATABASE skips PD when HasAffinityTables is explicitly false and
// otherwise lists all PD affinity groups once and filters locally by the
// current keyspace and AllDroppedTableIDs.
func ResolveRetiredAffinityGroupIDs(ctx context.Context, codec tikv.Codec, job *model.Job) ([]string, error) {
	groupIDs, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
	if err != nil || len(droppedSchemaIDs) == 0 {
		return groupIDs, err
	}
	// After the GC safe point, any earlier truncated partition of a dropped table
	// has also passed the GC window and is safe to sweep by parent table ID.
	return resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, true, false)
}

func resolveDropSchemaAffinityGroupIDs(
	ctx context.Context,
	codec tikv.Codec,
	allDroppedTableIDs []int64,
	matchParentTable bool,
	strict bool,
) ([]string, error) {
	listGroups := affinity.GetGroupsByPrefix
	if strict {
		listGroups = affinity.GetExistingGroupsByPrefix
	}
	pdGroups, err := listGroups(ctx, affinityGroupIDPrefix(codec))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(pdGroups) == 0 {
		return nil, nil
	}
	droppedIDs := make(map[int64]struct{}, len(allDroppedTableIDs))
	for _, id := range allDroppedTableIDs {
		droppedIDs[id] = struct{}{}
	}
	var ids []string
	for groupID := range pdGroups {
		tblID, partID, isPart, ok := ParseAffinityGroupID(codec, groupID)
		if !ok {
			continue
		}
		var dropped bool
		if isPart {
			_, dropped = droppedIDs[partID]
			if !dropped && matchParentTable {
				_, dropped = droppedIDs[tblID]
			}
		} else {
			_, dropped = droppedIDs[tblID]
		}
		if dropped {
			ids = append(ids, groupID)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// gcAffinityTopology classifies what the TiDB server topology indicates about
// GC-based cleanup of retired affinity groups.
type gcAffinityTopology int

const (
	// gcAffinityTopologyUnknown means the server topology could not be read or
	// contains no complete set of eligible serving TiDB entries.
	gcAffinityTopologyUnknown gcAffinityTopology = iota
	// gcAffinityTopologyAllSupported means every eligible serving TiDB server
	// advertises gc_affinity_groups.
	gcAffinityTopologyAllSupported
	// gcAffinityTopologyHasIncompatible means at least one eligible serving TiDB
	// server does not advertise gc_affinity_groups and could hold GC leadership.
	gcAffinityTopologyHasIncompatible
)

func checkGCAffinityTopology(ctx context.Context) (gcAffinityTopology, error) {
	servers, err := infosync.GetAllServerInfo(ctx)
	if err != nil {
		return gcAffinityTopologyUnknown, err
	}
	hasEligibleServer := false
	hasNilServer := false
	for _, server := range servers {
		if server == nil {
			hasNilServer = true
			continue
		}
		if server.IsAssumed() || server.IsDisableRPC() {
			continue
		}
		hasEligibleServer = true
		if !server.GCAffinityGroups {
			return gcAffinityTopologyHasIncompatible, nil
		}
	}
	if hasNilServer || !hasEligibleServer {
		return gcAffinityTopologyUnknown, nil
	}
	return gcAffinityTopologyAllSupported, nil
}

// cleanupRetiredAffinityGroupsForMixedCluster deletes retired affinity groups
// post-commit when the topology confirms a serving TiDB server that has not yet
// upgraded to support GC-based affinity cleanup, preventing an older GC leader
// from completing delete-range rows without removing their PD affinity groups.
// An unknown topology keeps the groups for GC so RECOVER and FLASHBACK retain
// the groups and their PD balance policies within the GC window.
func cleanupRetiredAffinityGroupsForMixedCluster(jobCtx *jobContext, job *model.Job) {
	cleanupRetiredAffinityGroupsWithCheck(jobCtx, job, checkGCAffinityTopology)
}

func cleanupRetiredAffinityGroupsWithCheck(
	jobCtx *jobContext,
	job *model.Job,
	checkTopology func(context.Context) (gcAffinityTopology, error),
) {
	codec := jobCtx.store.GetCodec()
	groupIDs, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
	if err != nil {
		logutil.DDLLogger().Warn("failed to inspect job args for post-commit affinity cleanup",
			zap.Int64("jobID", job.ID), zap.Error(err))
		return
	}
	if len(groupIDs) == 0 && len(droppedSchemaIDs) == 0 {
		return
	}
	topoCtx, cancelTopo := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	topology, topoErr := checkTopology(topoCtx)
	cancelTopo()
	switch topology {
	case gcAffinityTopologyAllSupported:
		return
	case gcAffinityTopologyUnknown:
		logutil.DDLLogger().Warn("unknown TiDB topology, keep retired affinity groups for GC after the safe point",
			zap.Int64("jobID", job.ID), zap.Error(topoErr))
		return
	}
	ctx, cancel := context.WithTimeout(jobCtx.ctx, affinityCleanupTimeout)
	defer cancel()
	if len(droppedSchemaIDs) > 0 {
		// Scope post-commit DROP DATABASE cleanup strictly to physical IDs retired
		// by this drop so earlier truncated partitions still inside the GC window
		// retain their groups for FLASHBACK/RECOVER.
		groupIDs, err = resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, false, false)
		if err != nil {
			logutil.DDLLogger().Warn("failed to resolve retired affinity groups during rolling upgrade",
				zap.Int64("jobID", job.ID), zap.Error(err))
			return
		}
	}
	if err := affinity.DeleteGroupsWithRetry(ctx, groupIDs); err != nil {
		logutil.DDLLogger().Warn("failed to delete retired affinity groups during rolling upgrade",
			zap.Int64("jobID", job.ID), zap.Error(err))
	}
}

// BuildAffinityGroupDefinitionsForTest is exported for testing.
func BuildAffinityGroupDefinitionsForTest(
	codec tikv.Codec,
	tblInfo *model.TableInfo,
	partitionDefs []model.PartitionDefinition,
) (map[string][]pdhttp.AffinityGroupKeyRange, error) {
	return buildAffinityGroupDefinitions(codec, tblInfo, partitionDefs)
}

// expectedAffinityGroups returns the affinity group IDs that the table metadata
// in m expects, mapped to the name of the table that owns each group.
func expectedAffinityGroups(codec tikv.Codec, m meta.Reader) (map[string]string, error) {
	groups := make(map[string]string)
	err := m.IterDatabases(func(dbInfo *model.DBInfo) error {
		return m.IterTables(dbInfo.ID, func(tblInfo *model.TableInfo) error {
			if tblInfo.Affinity == nil {
				return nil
			}
			defs, err := buildAffinityGroupDefinitions(codec, tblInfo, nil)
			if err != nil {
				return err
			}
			for id := range defs {
				groups[id] = dbInfo.Name.O + "." + tblInfo.Name.O
			}
			return nil
		})
	})
	return groups, errors.Trace(err)
}

// gcDeleteRangeJobIDs returns the IDs of the DDL jobs that still have a cleanup
// entry in mysql.gc_delete_range at the snapshot of ts, or now if ts is 0.
func gcDeleteRangeJobIDs(ctx context.Context, se sessionctx.Context, ts uint64) (map[int64]struct{}, error) {
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	rows, _, err := se.GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx,
		[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionWithSnapshot(ts)},
		"select distinct job_id from mysql.gc_delete_range")
	if err != nil {
		return nil, errors.Trace(err)
	}
	ids := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		ids[row.GetInt64(0)] = struct{}{}
	}
	return ids, nil
}

// lostAffinityGroups returns the groups retired by the DDL jobs that have a
// cleanup entry in mysql.gc_delete_range now but not at flashbackTS. Flashback
// removes those entries. Jobs with an entry at both points keep it, so they
// need no PD request. It also returns the jobs that have an entry at flashbackTS.
func lostAffinityGroups(ctx context.Context, se sessionctx.Context, codec tikv.Codec, currentMeta meta.Reader, flashbackTS uint64) (groups []string, jobsBefore map[int64]struct{}, _ error) {
	jobsNow, err := gcDeleteRangeJobIDs(ctx, se, 0)
	if err != nil || len(jobsNow) == 0 {
		return nil, nil, err
	}
	jobsBefore, err = gcDeleteRangeJobIDs(ctx, se, flashbackTS)
	if err != nil {
		return nil, nil, err
	}
	for id := range jobsNow {
		if _, ok := jobsBefore[id]; ok {
			continue
		}
		job, err := currentMeta.GetHistoryDDLJob(id)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		// GC cannot clean up the groups of a job without history either.
		ids, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		groups = append(groups, ids...)
		if len(droppedSchemaIDs) > 0 {
			// Unlike GC, fail closed if PD cannot list its groups: DROP DATABASE
			// may have retired groups, as HasAffinityTables is not explicitly false.
			ids, err = resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, true, true)
			if err != nil {
				return nil, nil, errors.Annotate(err, "cannot verify affinity groups in PD")
			}
			groups = append(groups, ids...)
		}
	}
	return groups, jobsBefore, nil
}

// coveredAffinityGroups returns the groups whose cleanup entry in
// mysql.gc_delete_range at flashbackTS stays after the flashback. A job after
// flashbackTS may list a group again that an earlier job, such as TRUNCATE
// PARTITION, retired, e.g. DROP DATABASE resolves partitions by parent table.
// A job that cannot be resolved without PD, and fails, covers nothing.
func coveredAffinityGroups(ctx context.Context, codec tikv.Codec, flashbackMeta meta.Reader, jobsBefore map[int64]struct{}) map[string]struct{} {
	covered := make(map[string]struct{})
	for id := range jobsBefore {
		job, err := flashbackMeta.GetHistoryDDLJob(id)
		if err != nil {
			continue
		}
		ids, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
		if err != nil {
			continue
		}
		if len(droppedSchemaIDs) > 0 {
			if ids, err = resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, true, true); err != nil {
				continue
			}
		}
		for _, gid := range ids {
			covered[gid] = struct{}{}
		}
	}
	return covered
}

// checkFlashbackAffinityGroups rejects FLASHBACK CLUSTER when the affinity
// groups in PD would no longer match the table metadata restored by it.
// Flashback restores the metadata and mysql.gc_delete_range, which holds the
// delayed cleanup of the groups retired by DROP, but not PD. It rejects when:
//   - a table has a group now that it had not at flashbackTS: it was created
//     or replaced in between;
//   - a group expected at flashbackTS is no longer expected now and is
//     missing in PD, e.g. GC already deleted it or an older TiDB deleted it
//     right at DROP. Such a group that still exists is safe and does not
//     block. Flashback does not change whether a group expected at both
//     points exists in PD, so it is not checked;
//   - a group not expected at flashbackTS still exists in PD and its cleanup
//     entry in mysql.gc_delete_range would be removed: it was created after
//     flashbackTS and dropped again, unless a cleanup entry that stays
//     covers it too, such as that of an earlier TRUNCATE PARTITION.
//
// PD is asked only when the result depends on it: to resolve the groups of a
// DROP DATABASE job that would lose its cleanup entry, to resolve those of a
// DROP DATABASE job that keeps its entry when a group may lose its cleanup, and
// to check whether the groups found above still exist. If PD cannot tell,
// including a PD without the affinity API, the flashback is rejected, because a
// group that cannot be read must not count as absent.
// Changing only the balance policy of a group is not detected, as it is safe.
func checkFlashbackAffinityGroups(ctx context.Context, se sessionctx.Context, codec tikv.Codec, flashbackMeta, currentMeta meta.Reader, flashbackTS uint64, flashbackTSString string) error {
	before, err := expectedAffinityGroups(codec, flashbackMeta)
	if err != nil {
		return errors.Errorf("Get history affinity groups failed, can't do flashback: %v", err)
	}
	now, err := expectedAffinityGroups(codec, currentMeta)
	if err != nil {
		return errors.Trace(err)
	}
	changedErr := func(tbl string) error {
		return errors.Errorf("Detected affinity changes of table %s during [%s, now), can't do flashback", tbl, flashbackTSString)
	}
	for id, tbl := range now {
		if _, ok := before[id]; !ok {
			return changedErr(tbl)
		}
	}
	// The groups of tables at flashbackTS that were dropped since.
	var retired []string
	for id := range before {
		if _, ok := now[id]; !ok {
			retired = append(retired, id)
		}
	}
	slices.Sort(retired)
	lost, jobsBefore, err := lostAffinityGroups(ctx, se, codec, currentMeta, flashbackTS)
	if err != nil {
		return errors.Trace(err)
	}
	var orphaned []string
	for _, id := range lost {
		if _, ok := before[id]; !ok {
			orphaned = append(orphaned, id)
		}
	}
	slices.Sort(orphaned)
	orphaned = slices.Compact(orphaned)
	if len(orphaned) > 0 {
		covered := coveredAffinityGroups(ctx, codec, flashbackMeta, jobsBefore)
		orphaned = slices.DeleteFunc(orphaned, func(id string) bool { _, ok := covered[id]; return ok })
	}
	if len(retired) == 0 && len(orphaned) == 0 {
		return nil
	}
	existing, err := affinity.GetExistingGroups(ctx, slices.Concat(retired, orphaned))
	if err != nil {
		return errors.Annotate(err, "cannot verify affinity groups in PD, can't do flashback")
	}
	for _, id := range retired {
		if _, ok := existing[id]; !ok {
			return changedErr(before[id])
		}
	}
	for _, id := range orphaned {
		if _, ok := existing[id]; ok {
			return errors.Errorf("Detected affinity group %s dropped during [%s, now) and still waiting for cleanup, can't do flashback", id, flashbackTSString)
		}
	}
	return nil
}
