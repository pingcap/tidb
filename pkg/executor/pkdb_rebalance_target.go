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

package executor

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
)

type rebalanceTableName struct {
	schema pmodel.CIStr
	name   pmodel.CIStr
}

type rebalanceTargetRequest struct {
	database pmodel.CIStr
	tables   []rebalanceTableName
}

type rebalanceTarget struct {
	nonAffinityRanges []*pdhttp.KeyRange
	affinityGroupIDs  []string
	hash              string
}

type rebalanceUnit struct {
	physicalID int64
	groupID    string
	owner      string
}

type rebalanceTargetResolver struct {
	is           infoschema.InfoSchema
	codec        tikv.Codec
	currentDB    pmodel.CIStr
	units        []rebalanceUnit
	groupMembers map[string]map[int64]struct{}
}

func resolveRebalanceTarget(
	ctx context.Context,
	codec tikv.Codec,
	is infoschema.InfoSchema,
	currentDB pmodel.CIStr,
	request rebalanceTargetRequest,
) (*rebalanceTarget, error) {
	r := &rebalanceTargetResolver{
		is: is, codec: codec, currentDB: currentDB,
		groupMembers: make(map[string]map[int64]struct{}),
	}
	var err error
	if request.database.L != "" {
		err = r.resolveDatabase(ctx, request.database)
	} else {
		err = r.resolveTables(ctx, request.tables)
	}
	if err != nil {
		return nil, err
	}
	return r.buildTarget()
}

func (r *rebalanceTargetResolver) resolveDatabase(
	ctx context.Context, dbName pmodel.CIStr,
) error {
	if _, ok := r.is.SchemaByName(dbName); !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(dbName.O)
	}
	tables, err := r.is.SchemaTableInfos(ctx, dbName)
	if err != nil {
		return err
	}
	slices.SortFunc(tables, func(a, b *model.TableInfo) int {
		return strings.Compare(a.Name.L, b.Name.L)
	})
	for _, tbl := range tables {
		if tbl.State != model.StatePublic || !isPersistentBaseTable(tbl) {
			continue
		}
		if err := r.addTable(dbName, tbl); err != nil {
			return err
		}
	}
	return nil
}

func (r *rebalanceTargetResolver) resolveTables(
	ctx context.Context, names []rebalanceTableName,
) error {
	seen := make(map[int64]struct{}, len(names))
	for _, name := range names {
		dbName := name.schema
		if dbName.L == "" {
			dbName = r.currentDB
		}
		if dbName.L == "" {
			return errors.New("no database selected for unqualified table")
		}
		tbl, err := r.is.TableByName(ctx, dbName, name.name)
		if err != nil {
			return err
		}
		info := tbl.Meta()
		if _, ok := seen[info.ID]; ok {
			continue
		}
		seen[info.ID] = struct{}{}
		if info.State != model.StatePublic || !isPersistentBaseTable(info) {
			return errors.Errorf(
				"ADMIN REBALANCE TABLES does not support %s.%s",
				dbName.O, info.Name.O,
			)
		}
		if err := r.addTable(dbName, info); err != nil {
			return err
		}
	}
	return nil
}

func isPersistentBaseTable(tbl *model.TableInfo) bool {
	return tbl.IsBaseTable() && tbl.TempTableType == model.TempTableNone
}

func (r *rebalanceTargetResolver) addTable(
	dbName pmodel.CIStr, tbl *model.TableInfo,
) error {
	name := model.TableName{DB: dbName.L, Table: tbl.Name.L}
	tg, inTableGroup := r.is.TableGroupByTableName(name)
	physicalIDs := make([]int64, 0, 1)
	if pi := tbl.GetPartitionInfo(); pi != nil {
		for _, def := range pi.Definitions {
			physicalIDs = append(physicalIDs, def.ID)
		}
		if hasPublicGlobalIndex(tbl) {
			physicalIDs = append(physicalIDs, tbl.ID)
		}
	} else {
		physicalIDs = append(physicalIDs, tbl.ID)
	}
	owner := "table:" + strconv.FormatInt(tbl.ID, 10)
	for _, physicalID := range physicalIDs {
		groupID, err := r.expectedGroup(tbl, tg, inTableGroup, physicalID)
		if err != nil {
			return err
		}
		unitOwner := owner
		if groupID != "" {
			unitOwner = groupID
		}
		r.units = append(r.units, rebalanceUnit{
			physicalID: physicalID, groupID: groupID, owner: unitOwner,
		})
	}
	return nil
}

func hasPublicGlobalIndex(tbl *model.TableInfo) bool {
	for _, index := range tbl.Indices {
		if index.State == model.StatePublic && index.Global {
			return true
		}
	}
	return false
}

func (r *rebalanceTargetResolver) expectedGroup(
	tbl *model.TableInfo,
	tg *model.TableGroupInfo,
	inTableGroup bool,
	physicalID int64,
) (string, error) {
	if inTableGroup {
		for _, group := range tg.AffinityGroups {
			r.recordGroupMembers(group.Name, group.Tables)
			for _, member := range group.Tables {
				if member.PhysicalTableID == physicalID {
					return group.Name, nil
				}
			}
		}
		return "", nil
	}
	if tbl.Affinity == nil {
		return "", nil
	}
	var groupID string
	switch tbl.Affinity.Level {
	case ast.TableAffinityLevelTable:
		if physicalID == tbl.ID {
			groupID = ddl.GetTableAffinityGroupID(tbl.ID)
		}
	case ast.TableAffinityLevelPartition:
		if physicalID != tbl.ID {
			groupID = ddl.GetPartitionAffinityGroupID(tbl.ID, physicalID)
		}
	default:
		return "", errors.Errorf(
			"invalid affinity level %q for table %s", tbl.Affinity.Level, tbl.Name.O,
		)
	}
	if groupID != "" {
		r.groupMembers[groupID] = map[int64]struct{}{physicalID: {}}
	}
	return groupID, nil
}

func (r *rebalanceTargetResolver) recordGroupMembers(
	groupID string, members []model.PhysicalTableInfo,
) {
	ids, ok := r.groupMembers[groupID]
	if !ok {
		ids = make(map[int64]struct{}, len(members))
		r.groupMembers[groupID] = ids
	}
	for _, member := range members {
		ids[member.PhysicalTableID] = struct{}{}
	}
}

func (r *rebalanceTargetResolver) buildTarget() (*rebalanceTarget, error) {
	if len(r.units) == 0 {
		return nil, errors.New("ADMIN REBALANCE target is empty")
	}
	slices.SortFunc(r.units, func(a, b rebalanceUnit) int {
		if a.physicalID != b.physicalID {
			return cmp.Compare(a.physicalID, b.physicalID)
		}
		return strings.Compare(a.groupID, b.groupID)
	})
	selected := make(map[string]map[int64]struct{})
	nonAffinity := make([]rebalanceUnit, 0, len(r.units))
	for _, unit := range r.units {
		if unit.groupID == "" {
			nonAffinity = append(nonAffinity, unit)
			continue
		}
		ids, ok := selected[unit.groupID]
		if !ok {
			ids = make(map[int64]struct{})
			selected[unit.groupID] = ids
		}
		ids[unit.physicalID] = struct{}{}
	}
	groupIDs := make([]string, 0, len(selected))
	for groupID, actual := range selected {
		expected := r.groupMembers[groupID]
		if !samePhysicalIDs(actual, expected) {
			return nil, errors.Errorf(
				"target does not fully cover affinity group %s", groupID,
			)
		}
		groupIDs = append(groupIDs, groupID)
	}
	slices.Sort(groupIDs)
	ranges := mergeRebalanceUnits(r.codec, nonAffinity)
	return &rebalanceTarget{
		nonAffinityRanges: ranges,
		affinityGroupIDs:  groupIDs,
		hash:              rebalanceTargetHash(ranges),
	}, nil
}

func samePhysicalIDs(a, b map[int64]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for id := range a {
		if _, ok := b[id]; !ok {
			return false
		}
	}
	return true
}

func mergeRebalanceUnits(
	codec tikv.Codec, units []rebalanceUnit,
) []*pdhttp.KeyRange {
	ranges := make([]*pdhttp.KeyRange, 0, len(units))
	var previous rebalanceUnit
	for i, unit := range units {
		if i > 0 && unit.physicalID == previous.physicalID {
			continue
		}
		start, end := codec.EncodeRegionRange(
			tablecodec.EncodeTablePrefix(unit.physicalID),
			tablecodec.EncodeTablePrefix(unit.physicalID+1),
		)
		if i > 0 && unit.owner == previous.owner &&
			unit.physicalID == previous.physicalID+1 {
			ranges[len(ranges)-1].EndKey = end
		} else {
			ranges = append(ranges, pdhttp.NewKeyRange(start, end))
		}
		previous = unit
	}
	return ranges
}

func rebalanceTargetHash(ranges []*pdhttp.KeyRange) string {
	hash := sha256.New()
	for _, keyRange := range ranges {
		_, _ = hash.Write(keyRange.StartKey)
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write(keyRange.EndKey)
		_, _ = hash.Write([]byte{0xff})
	}
	return hex.EncodeToString(hash.Sum(nil))
}
