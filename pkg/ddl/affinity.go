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
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/gcutil"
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
	return resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, true)
}

func matchDropSchemaAffinityGroupID(codec tikv.Codec, groupID string, droppedIDs map[int64]struct{}, matchParentTable bool) bool {
	tblID, partID, isPart, ok := ParseAffinityGroupID(codec, groupID)
	if !ok {
		return false
	}
	if isPart {
		if _, dropped := droppedIDs[partID]; dropped {
			return true
		}
		if !matchParentTable {
			return false
		}
	}
	_, dropped := droppedIDs[tblID]
	return dropped
}

func resolveDropSchemaAffinityGroupIDs(
	ctx context.Context,
	codec tikv.Codec,
	allDroppedTableIDs []int64,
	matchParentTable bool,
) ([]string, error) {
	pdGroups, err := affinity.GetGroupsByPrefix(ctx, affinityGroupIDPrefix(codec))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(pdGroups) == 0 || len(allDroppedTableIDs) == 0 {
		return nil, nil
	}
	droppedIDs := make(map[int64]struct{}, len(allDroppedTableIDs))
	for _, id := range allDroppedTableIDs {
		droppedIDs[id] = struct{}{}
	}
	var ids []string
	for groupID := range pdGroups {
		if matchDropSchemaAffinityGroupID(codec, groupID, droppedIDs, matchParentTable) {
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
		groupIDs, err = resolveDropSchemaAffinityGroupIDs(ctx, codec, droppedSchemaIDs, false)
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

func collectDatabaseAffinityGroups(ctx context.Context, codec tikv.Codec, m meta.Reader, dbID int64, dbName string, groups map[string]string) error {
	return m.IterTables(dbID, func(tblInfo *model.TableInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if tblInfo.Affinity == nil {
			return nil
		}
		defs, err := buildAffinityGroupDefinitions(codec, tblInfo, nil)
		if err != nil {
			return err
		}
		owner := dbName + "." + tblInfo.Name.O
		for id := range defs {
			groups[id] = owner
		}
		return nil
	})
}

// expectedAffinityGroups returns the affinity group IDs that the table metadata
// in m expects, mapped to the name of the table that owns each group.
func expectedAffinityGroups(ctx context.Context, codec tikv.Codec, m meta.Reader) (map[string]string, error) {
	groups := make(map[string]string)
	err := m.IterDatabases(func(dbInfo *model.DBInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return collectDatabaseAffinityGroups(ctx, codec, m, dbInfo.ID, dbInfo.Name.O, groups)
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

func isRecoverableDDLJobType(tp model.ActionType) bool {
	return tp == model.ActionDropTable || tp == model.ActionTruncateTable || tp == model.ActionDropSchema
}

var errFoundAffinityTable = errors.New("found affinity table")

func droppedSchemaBeforeCommitMeta(
	store kv.Storage,
	currentMeta meta.Reader,
	job *model.Job,
) (meta.Reader, *model.DBInfo, error) {
	if job.BinlogInfo == nil || job.BinlogInfo.SchemaVersion <= 0 {
		return nil, nil, errors.Errorf("dropped database job %d has no final schema version", job.ID)
	}
	ver := job.BinlogInfo.SchemaVersion
	diff, err := currentMeta.GetSchemaDiff(ver)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if diff == nil || diff.Version != ver || diff.Type != model.ActionDropSchema || diff.SchemaID != job.SchemaID {
		return nil, nil, errors.Errorf("final schema diff for dropped database job %d (version %d) is missing or inconsistent", job.ID, ver)
	}
	var startTS uint64
	if mut, ok := currentMeta.(*meta.Mutator); ok {
		startTS = mut.StartTS
	}
	commitTS, err := meta.GetSchemaDiffCommitTS(currentMeta, store, ver, startTS)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if commitTS <= 1 || commitTS <= job.StartTS {
		return nil, nil, errors.Errorf("invalid commit timestamp %d for dropped database job %d", commitTS, job.ID)
	}
	snapMeta := meta.NewReader(store.GetSnapshot(kv.NewVersion(commitTS - 1)))
	dbInfo, err := snapMeta.GetDatabase(job.SchemaID)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	if dbInfo == nil {
		return nil, nil, errors.Errorf("schema metadata missing before drop database job %d commit", job.ID)
	}
	return snapMeta, dbInfo, nil
}

// droppedSchemaAffinityGroups resolves the affinity group IDs and owning table
// names that a finished DROP DATABASE job retired, by reading the metadata
// snapshot immediately before its final schema diff committed.
func droppedSchemaAffinityGroups(
	ctx context.Context,
	store kv.Storage,
	currentMeta meta.Reader,
	codec tikv.Codec,
	job *model.Job,
) (map[string]string, error) {
	snapMeta, dbInfo, err := droppedSchemaBeforeCommitMeta(store, currentMeta, job)
	if err != nil {
		return nil, err
	}
	groups := make(map[string]string)
	if err := collectDatabaseAffinityGroups(ctx, codec, snapMeta, job.SchemaID, dbInfo.Name.O, groups); err != nil {
		return nil, errors.Trace(err)
	}
	return groups, nil
}

// dropSchemaRequiresStrictPD reports whether PD's affinity endpoint must be
// supported when verifying a finished DROP DATABASE job. Jobs finalized before
// #73751 have no HasAffinityTables flag, so they always query PD by prefix to
// catch groups left behind when TiDB failed to delete the group after clearing
// affinity (even before flashbackTS). Resolving an absent flag from pre-drop
// metadata lets a genuinely plain legacy drop treat ErrAPINotSupported as empty
// on older PD versions while failing closed if pre-drop metadata had affinity
// tables or cannot be verified.
func dropSchemaRequiresStrictPD(
	ctx context.Context,
	store kv.Storage,
	currentMeta meta.Reader,
	job *model.Job,
) (bool, error) {
	args, err := model.GetFinishedDropSchemaArgs(job)
	if err != nil {
		return false, errors.Trace(err)
	}
	if len(args.AllDroppedTableIDs) == 0 {
		return false, nil
	}
	if args.HasAffinityTables != nil {
		return *args.HasAffinityTables, nil
	}
	snapMeta, _, err := droppedSchemaBeforeCommitMeta(store, currentMeta, job)
	if err != nil {
		return false, err
	}
	err = snapMeta.IterTables(job.SchemaID, func(tblInfo *model.TableInfo) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if tblInfo.Affinity != nil {
			return errFoundAffinityTable
		}
		return nil
	})
	if errors.Cause(err) == errFoundAffinityTable {
		return true, nil
	}
	if err != nil {
		return false, errors.Trace(err)
	}
	return false, nil
}

// expectedRecoveredRecycleBinGroups returns the exact affinity group IDs and
// owning table names that a recoverable job in mysql.gc_delete_range at
// flashbackTS held when it retired its objects.
func expectedRecoveredRecycleBinGroups(
	ctx context.Context,
	store kv.Storage,
	flashbackMeta, currentMeta meta.Reader,
	codec tikv.Codec,
	job *model.Job,
	singleTableGroupIDs []string,
) (map[string]string, error) {
	switch job.Type {
	case model.ActionDropTable, model.ActionTruncateTable:
		dbName := job.SchemaName
		if dbInfo, err := flashbackMeta.GetDatabase(job.SchemaID); err != nil {
			return nil, errors.Trace(err)
		} else if dbInfo != nil && dbInfo.Name.O != "" {
			dbName = dbInfo.Name.O
		}
		tblName := job.TableName
		if job.BinlogInfo != nil && job.BinlogInfo.TableInfo != nil && job.BinlogInfo.TableInfo.Name.O != "" {
			tblName = job.BinlogInfo.TableInfo.Name.O
		}
		owner := tblName
		if dbName != "" {
			owner = dbName + "." + tblName
		}
		groups := make(map[string]string, len(singleTableGroupIDs))
		for _, gid := range singleTableGroupIDs {
			groups[gid] = owner
		}
		return groups, nil
	case model.ActionDropSchema:
		return droppedSchemaAffinityGroups(ctx, store, currentMeta, codec, job)
	default:
		return nil, nil
	}
}

type flashbackAffinityDiffs struct {
	alterAffinityTableIDs     map[int64]struct{}
	truncatePartitionTableIDs map[int64]struct{}
}

func (d *flashbackAffinityDiffs) record(diff *model.SchemaDiff) {
	if diff == nil || diff.TableID <= 0 {
		return
	}
	switch diff.Type {
	case model.ActionAlterTableAffinity:
		if d.alterAffinityTableIDs == nil {
			d.alterAffinityTableIDs = make(map[int64]struct{})
		}
		d.alterAffinityTableIDs[diff.TableID] = struct{}{}
	case model.ActionTruncateTablePartition:
		if d.truncatePartitionTableIDs == nil {
			d.truncatePartitionTableIDs = make(map[int64]struct{})
		}
		d.truncatePartitionTableIDs[diff.TableID] = struct{}{}
	}
}

func (d flashbackAffinityDiffs) mayHaveCreatedGroup(tblID int64, hadPreDropAffinity bool) bool {
	if _, ok := d.alterAffinityTableIDs[tblID]; ok {
		return true
	}
	if !hadPreDropAffinity {
		return false
	}
	_, ok := d.truncatePartitionTableIDs[tblID]
	return ok
}

// reconcileFlashbackDeleteRangeAffinityGroups computes the affinity group
// consequences of rolling mysql.gc_delete_range back to flashbackTS:
//   - orphaned: groups that delete-range GC could clean up for jobs in
//     (jobsNow \ jobsBefore) which were not live at flashbackTS and are not
//     covered by any cleanup entry restored at flashbackTS;
//   - extraRetired: groups of recycle-bin jobs in (jobsBefore \ jobsNow) that
//     were recovered after flashbackTS and remain within the GC recovery window,
//     so post-flashback RECOVER/FLASHBACK expects their PD groups to still exist.
//
// Callers must have already verified now ⊆ before, so any group absent from
// before is also absent from now.
func reconcileFlashbackDeleteRangeAffinityGroups(
	ctx context.Context,
	se sessionctx.Context,
	store kv.Storage,
	flashbackMeta, currentMeta meta.Reader,
	flashbackTS uint64,
	before map[string]string,
	affinityDiffs flashbackAffinityDiffs,
) (
	extraRetired map[string]string,
	orphaned []string,
	pdPrefixGroups map[string]*pdhttp.AffinityGroupState,
	loadedPDPrefix bool,
	pdPrefixErr error,
	err error,
) {
	jobsNow, err := gcDeleteRangeJobIDs(ctx, se, 0)
	if err != nil {
		return nil, nil, nil, false, nil, err
	}
	jobsBefore, err := gcDeleteRangeJobIDs(ctx, se, flashbackTS)
	if err != nil {
		return nil, nil, nil, false, nil, err
	}
	if len(jobsNow) == 0 && len(jobsBefore) == 0 {
		return nil, nil, nil, false, nil, nil
	}

	codec := store.GetCodec()
	lost := make([]string, 0, len(jobsNow))
	var (
		lostDropSchemaIDs  map[int64]struct{}
		strictDropSchemaPD bool
	)
	for _, id := range slices.Sorted(maps.Keys(jobsNow)) {
		if _, ok := jobsBefore[id]; ok {
			continue
		}
		job, err := currentMeta.GetHistoryDDLJob(id)
		if err != nil {
			return nil, nil, nil, false, nil, errors.Trace(err)
		}
		// GC cannot clean up the groups of a job without history either.
		ids, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
		if err != nil {
			return nil, nil, nil, false, nil, errors.Trace(err)
		}
		lost = append(lost, ids...)
		if len(droppedSchemaIDs) > 0 {
			strictPD, err := dropSchemaRequiresStrictPD(ctx, store, currentMeta, job)
			if err != nil {
				return nil, nil, nil, false, nil, err
			}
			if strictPD {
				strictDropSchemaPD = true
			}
			if lostDropSchemaIDs == nil {
				lostDropSchemaIDs = make(map[int64]struct{}, len(droppedSchemaIDs))
			}
			for _, tid := range droppedSchemaIDs {
				lostDropSchemaIDs[tid] = struct{}{}
			}
		}
	}
	if len(lostDropSchemaIDs) > 0 {
		pdPrefixGroups, err = affinity.GetExistingGroupsByPrefix(ctx, affinityGroupIDPrefix(codec))
		if err != nil {
			if strictDropSchemaPD || errors.Cause(err) != affinity.ErrAPINotSupported {
				return nil, nil, nil, false, nil, errors.Annotate(err, "cannot verify affinity groups in PD, can't do flashback")
			}
			// Older PD without the affinity endpoint cannot hold leftover groups for
			// plain legacy DROP DATABASE jobs, but record the error so any remaining
			// retired or orphan check fails closed without a second PD request.
			pdPrefixErr = err
			loadedPDPrefix = true
		} else {
			loadedPDPrefix = true
			for groupID, state := range pdPrefixGroups {
				if state != nil && matchDropSchemaAffinityGroupID(codec, groupID, lostDropSchemaIDs, true) {
					lost = append(lost, groupID)
				}
			}
		}
	}

	for _, id := range lost {
		if _, ok := before[id]; !ok {
			orphaned = append(orphaned, id)
		}
	}
	slices.Sort(orphaned)
	orphaned = slices.Compact(orphaned)

	covered := make(map[string]struct{})
	var (
		gcSafePoint     uint64
		loadedSafePoint bool
	)
	for _, id := range slices.Sorted(maps.Keys(jobsBefore)) {
		_, stayed := jobsNow[id]
		if stayed && len(orphaned) == 0 {
			continue
		}
		job, err := currentMeta.GetHistoryDDLJob(id)
		if err != nil {
			return nil, nil, nil, false, nil, errors.Trace(err)
		}
		ids, droppedSchemaIDs, err := inspectRetiredAffinityTargets(codec, job)
		if err != nil {
			return nil, nil, nil, false, nil, errors.Trace(err)
		}
		if len(ids) == 0 && len(droppedSchemaIDs) == 0 {
			continue
		}
		recoveredInGCWindow := false
		var recAffinityTableIDs map[int64]struct{}
		if !stayed && job != nil && isRecoverableDDLJobType(job.Type) {
			if !loadedSafePoint {
				gcSafePoint, err = gcutil.GetGCSafePoint(se)
				if err != nil {
					return nil, nil, nil, false, nil, errors.Trace(err)
				}
				loadedSafePoint = true
			}
			if gcutil.ValidateSnapshotWithGCSafePoint(GetRecoverSnapshotTS(job), gcSafePoint) == nil {
				recoveredInGCWindow = true
				recGroups, err := expectedRecoveredRecycleBinGroups(ctx, store, flashbackMeta, currentMeta, codec, job, ids)
				if err != nil {
					return nil, nil, nil, false, nil, err
				}
				if len(recGroups) > 0 && len(droppedSchemaIDs) > 0 && len(orphaned) > 0 {
					recAffinityTableIDs = make(map[int64]struct{}, len(recGroups))
				}
				for gid, owner := range recGroups {
					covered[gid] = struct{}{}
					if recAffinityTableIDs != nil {
						if tblID, _, _, ok := ParseAffinityGroupID(codec, gid); ok {
							recAffinityTableIDs[tblID] = struct{}{}
						}
					}
					if _, inBefore := before[gid]; !inBefore {
						if extraRetired == nil {
							extraRetired = make(map[string]string, len(recGroups))
						}
						extraRetired[gid] = owner
					}
				}
			}
		}
		for _, gid := range ids {
			covered[gid] = struct{}{}
		}
		if len(droppedSchemaIDs) > 0 && len(orphaned) > 0 {
			droppedSet := make(map[int64]struct{}, len(droppedSchemaIDs))
			for _, tid := range droppedSchemaIDs {
				droppedSet[tid] = struct{}{}
			}
			for _, gid := range orphaned {
				if _, ok := covered[gid]; ok {
					continue
				}
				if !matchDropSchemaAffinityGroupID(codec, gid, droppedSet, true) {
					continue
				}
				// A recovered DROP DATABASE still covers pre-flashbackTS leftover
				// PD groups matched by its AllDroppedTableIDs, but must not cover
				// groups created after flashbackTS via affinity-mutating DDLs.
				// TRUNCATE PARTITION only creates PD groups when Affinity != nil,
				// so without ALTER TABLE ... AFFINITY a pre-drop plain table
				// cannot create a new group during truncate.
				if recoveredInGCWindow {
					tblID, _, _, ok := ParseAffinityGroupID(codec, gid)
					if !ok {
						continue
					}
					_, hadPreDropAffinity := recAffinityTableIDs[tblID]
					if affinityDiffs.mayHaveCreatedGroup(tblID, hadPreDropAffinity) {
						continue
					}
				}
				covered[gid] = struct{}{}
			}
		}
	}

	if len(covered) > 0 && len(orphaned) > 0 {
		orphaned = slices.DeleteFunc(orphaned, func(id string) bool { _, ok := covered[id]; return ok })
	}
	return extraRetired, orphaned, pdPrefixGroups, loadedPDPrefix, pdPrefixErr, nil
}

// checkFlashbackAffinityGroups rejects FLASHBACK CLUSTER when the affinity
// groups in PD would no longer match the table metadata or recycle-bin state
// restored by it. Flashback restores the metadata and mysql.gc_delete_range,
// which holds the delayed cleanup of the groups retired by DROP/TRUNCATE, but
// not PD.
//
// End-to-end decision matrix across [flashbackTS, now) (including the caller's
// flashbackSchemaVersion == nowSchemaVersion fast path):
//
//	Operations during [flashbackTS, now)                                   | Result  | PD I/O | Why
//	-----------------------------------------------------------------------+---------+--------+------------------------------------------------------------
//	DML only (no DDL; schema version unchanged)                            | Allow   | 0      | Fast path in checkAndSetFlashbackClusterInfo skips checks
//	Non-affinity DDL (incl. plain DROP DB), ADD COL/IDX, AFFINITY_POLICY   | Allow   | 0      | Expected group IDs unchanged; policy lives in PD
//	Legacy plain DROP DB (HasAffinityTables nil, no leftover group / 404)  | Allow   | 1      | Prefix read checks earlier failed-delete leftovers; 404 is empty
//	Pre-existing affinity table dropped, group still in PD                 | Allow   | 1      | Table restored and gc_delete_range entry rolled back
//	Pre-existing affinity table ALTER AFFINITY='', or dropped & GC'd in PD | Reject  | 1      | Group expected at flashbackTS is now missing in PD
//	CREATE/ALTER enabling affinity, TRUNCATE, or RECOVER/FLASHBACK live    | Reject  | 0      | Active group now did not exist at flashbackTS (now \ before)
//	Affinity table created after flashbackTS and dropped (group in PD)     | Reject  | 1      | Rollback of gc_delete_range would orphan the group in PD
//	Affinity table created, ALTER AFFINITY='' (deletes PD group), dropped  | Allow   | 1      | Group is already absent from PD; nothing left to orphan
//	Affinity cleared (failed PD delete before/after flashbackTS), DROP DB  | Reject  | 1      | DROP DB (flagged or legacy) would sweep leftover group
//	Pre-flashbackTS dropped object recovered and re-dropped (group in PD)  | Allow   | 1      | Pre-flashbackTS gc_delete_range entry is restored & covers it
//	Pre-flashbackTS dropped object recovered and its affinity mutated      | Reject  | 0..1   | Missing group for recycle bin, or new group not covered
//	PD returns transient 5xx / network blip vs 404/405/501 or timeout      | Retry / | 1..4   | Strict reads retry transient errors and fail closed otherwise
//	                                                                       | Reject  |        |
//
// PD is asked at most once (excluding transient retries): by prefix when a
// post-flashback DROP DATABASE that participates in GC affinity cleanup would
// lose its cleanup entry (reusing that snapshot for remaining checks), or by
// group IDs when retired or orphan candidate groups must be verified.
// Pre-existing divergence for groups expected at both endpoints is neither
// checked nor repaired here.
func checkFlashbackAffinityGroups(
	ctx context.Context,
	se sessionctx.Context,
	store kv.Storage,
	flashbackMeta, currentMeta meta.Reader,
	flashbackTS uint64,
	flashbackTSString string,
	affinityDiffs flashbackAffinityDiffs,
) error {
	codec := store.GetCodec()
	before, err := expectedAffinityGroups(ctx, codec, flashbackMeta)
	if err != nil {
		return errors.Annotate(err, "Get history affinity groups failed, can't do flashback")
	}
	now, err := expectedAffinityGroups(ctx, codec, currentMeta)
	if err != nil {
		return errors.Trace(err)
	}
	changedErr := func(tbl string) error {
		return errors.Errorf("Detected affinity changes of table %s during [%s, now), can't do flashback", tbl, flashbackTSString)
	}
	for _, id := range slices.Sorted(maps.Keys(now)) {
		if _, ok := before[id]; !ok {
			return changedErr(now[id])
		}
	}

	retiredOwners := make(map[string]string)
	for id, tbl := range before {
		if _, ok := now[id]; !ok {
			retiredOwners[id] = tbl
		}
	}
	extraRetired, orphaned, existing, loadedPDPrefix, pdPrefixErr, err := reconcileFlashbackDeleteRangeAffinityGroups(
		ctx, se, store, flashbackMeta, currentMeta, flashbackTS, before, affinityDiffs,
	)
	if err != nil {
		return errors.Trace(err)
	}
	maps.Copy(retiredOwners, extraRetired)
	retired := slices.Sorted(maps.Keys(retiredOwners))
	if len(retired) == 0 && len(orphaned) == 0 {
		return nil
	}
	if pdPrefixErr != nil {
		return errors.Annotate(pdPrefixErr, "cannot verify affinity groups in PD, can't do flashback")
	}

	if !loadedPDPrefix {
		existing, err = affinity.GetExistingGroups(ctx, slices.Concat(retired, orphaned))
		if err != nil {
			return errors.Annotate(err, "cannot verify affinity groups in PD, can't do flashback")
		}
	}
	for _, id := range retired {
		if existing[id] == nil {
			return changedErr(retiredOwners[id])
		}
	}
	for _, id := range orphaned {
		if existing[id] != nil {
			return errors.Errorf("Detected affinity group %s dropped during [%s, now) and still waiting for cleanup, can't do flashback", id, flashbackTSString)
		}
	}
	return nil
}

// createRecoveredTablesAffinityGroups ensures the affinity groups of the tables
// being recovered exist in PD, since dropped or truncated tables may lack their
// groups (for example after deletion on drop/truncate or PD-side group loss).
// Recovery rescues data that GC deletes soon, so a failure here does not cancel
// it. The tables are recovered without some of their groups, and the job returns
// a warning that names some of them, so the groups can be created again with
// ALTER TABLE ... AFFINITY. It runs after the checks that can cancel the recovery step, and
// creating groups is idempotent, so retrying the step is safe. If a retry is
// cancelled after an earlier attempt created groups, the groups are kept: the
// same table ID may be recovered by another job, whose groups they then are.
// A later recovery or ALTER TABLE ... AFFINITY of the table takes them over.
func createRecoveredTablesAffinityGroups(jobCtx *jobContext, job *model.Job, recoverInfos []*model.RecoverTableInfo) {
	// The warning is stored in the job, whose size is limited, so it only counts
	// the failed tables and names some of them. The log has all tables and errors.
	const maxTablesInWarning = 5
	var (
		failedCount int
		tableSample []string
	)
	for _, recoverInfo := range recoverInfos {
		if jobCtx.stepCtx != nil && jobCtx.stepCtx.Err() != nil {
			return
		}
		if recoverInfo.TableInfo.Affinity == nil {
			continue
		}
		var err error
		failpoint.InjectCall("beforeCreateRecoveredTableAffinityGroups", recoverInfo.TableInfo, &err)
		if err == nil {
			err = createTableAffinityGroupsInPD(jobCtx, recoverInfo.TableInfo)
		}
		if err == nil {
			// If the job is cancelled later, the groups are kept; the log tells
			// which job requested them.
			logutil.DDLLogger().Info("create affinity groups request of a recovered table succeeded",
				zap.Int64("jobID", job.ID), zap.Int64("tableID", recoverInfo.TableInfo.ID))
			continue
		}
		logutil.DDLLogger().Error("failed to create affinity groups of a recovered table",
			zap.Int64("jobID", job.ID), zap.Int64("tableID", recoverInfo.TableInfo.ID),
			zap.String("tableName", recoverInfo.TableInfo.Name.O), zap.Error(err))
		failedCount++
		if len(tableSample) < maxTablesInWarning {
			tableSample = append(tableSample, recoverInfo.TableInfo.Name.O)
		}
	}
	if failedCount == 0 {
		// Drop the warning of an earlier attempt of this step.
		id := dbterror.ClassDDL.Synthesize(terror.CodeUnknown, "").ID()
		job.Mu.Lock()
		if job.ReorgMeta != nil {
			delete(job.ReorgMeta.Warnings, id)
			delete(job.ReorgMeta.WarningsCount, id)
		}
		job.Mu.Unlock()
		return
	}
	warn := dbterror.ClassDDL.Synthesize(terror.CodeUnknown, fmt.Sprintf(
		"failed to create affinity groups for %d recovered table(s) in job %d, including %s; run ALTER TABLE ... AFFINITY to create them again, and see the TiDB log for all tables and errors",
		failedCount, job.ID, strings.Join(tableSample, ", ")))
	job.Mu.Lock()
	if job.ReorgMeta == nil {
		job.ReorgMeta = &model.DDLReorgMeta{}
	}
	job.ReorgMeta.Warnings = map[errors.ErrorID]*terror.Error{warn.ID(): warn}
	job.ReorgMeta.WarningsCount = map[errors.ErrorID]int64{warn.ID(): 1}
	job.Mu.Unlock()
}
