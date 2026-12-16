// Copyright 2024 PingCAP, Inc.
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

package snapclient_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/restore"
	snapclient "github.com/pingcap/tidb/br/pkg/restore/snap_client"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/pd/client/pkg/circuitbreaker"
)

func newPartitionID(ids []int64) *model.PartitionInfo {
	definitions := make([]model.PartitionDefinition, 0, len(ids))
	for i, id := range ids {
		definitions = append(definitions, model.PartitionDefinition{
			ID:   id,
			Name: pmodel.NewCIStr(fmt.Sprintf("%d", i)),
		})
	}
	return &model.PartitionInfo{Definitions: definitions}
}

func newCreatedTable(oldTableID, newTableID int64, oldPartitionIDs, newPartitionIDs []int64) *restoreutils.CreatedTable {
	return &restoreutils.CreatedTable{
		Table: &model.TableInfo{
			ID:        newTableID,
			Partition: newPartitionID(newPartitionIDs),
		},
		OldTable: &metautil.Table{
			Info: &model.TableInfo{
				ID:        oldTableID,
				Partition: newPartitionID(oldPartitionIDs),
			},
		},
	}
}

func physicalIDs(physicalTables []*snapclient.PhysicalTable) (oldIDs, newIDs []int64) {
	oldIDs = make([]int64, 0, len(physicalTables))
	newIDs = make([]int64, 0, len(physicalTables))
	for _, table := range physicalTables {
		oldIDs = append(oldIDs, table.OldPhysicalID)
		newIDs = append(newIDs, table.NewPhysicalID)
	}

	return oldIDs, newIDs
}

func TestGetSortedPhysicalTables(t *testing.T) {
	createdTables := []*restoreutils.CreatedTable{
		newCreatedTable(100, 200, []int64{32, 145, 324}, []int64{900, 23, 54}),
		newCreatedTable(300, 400, []int64{322, 11245, 343224}, []int64{9030, 22353, 5354}),
	}
	physicalTables := snapclient.GetSortedPhysicalTables(createdTables)
	oldIDs, newIDs := physicalIDs(physicalTables)
	require.Equal(t, []int64{145, 324, 100, 300, 32, 343224, 322, 11245}, oldIDs)
	require.Equal(t, []int64{23, 54, 200, 400, 900, 5354, 9030, 22353}, newIDs)
}

type MockUpdateCh struct {
	glue.Progress
}

func (m MockUpdateCh) IncBy(cnt int64) {}

func (m MockUpdateCh) Inc() {}

func (m MockUpdateCh) Close() {}

func generateCreatedTables(t *testing.T, upstreamTableIDs []int64, upstreamPartitionIDs map[int64][]int64,
	filesmap map[int64]map[int64][]*backuppb.File, downstreamID func(upstream int64) int64) []*restoreutils.CreatedTable {
	createdTables := make([]*restoreutils.CreatedTable, 0, len(upstreamTableIDs))
	triggerID := 0
	for _, upstreamTableID := range upstreamTableIDs {
		files := filesmap[upstreamTableID]
		downstreamTableID := downstreamID(upstreamTableID)
		createdTable := &restoreutils.CreatedTable{
			Table: &model.TableInfo{
				ID:   downstreamTableID,
				Name: pmodel.NewCIStr(fmt.Sprintf("tbl-%d", upstreamTableID)),
				Indices: []*model.IndexInfo{
					{Name: pmodel.NewCIStr("idx1"), ID: 1},
					{Name: pmodel.NewCIStr("idx2"), ID: 2},
					{Name: pmodel.NewCIStr("idx3"), ID: 3},
				},
			},
			OldTable: &metautil.Table{
				DB: &model.DBInfo{Name: pmodel.NewCIStr("test")},
				Info: &model.TableInfo{
					ID: upstreamTableID,
					Indices: []*model.IndexInfo{
						{Name: pmodel.NewCIStr("idx1"), ID: 1},
						{Name: pmodel.NewCIStr("idx2"), ID: 2},
						{Name: pmodel.NewCIStr("idx3"), ID: 3},
					},
				},
				FilesOfPhysicals: files,
			},
		}
		partitionIDs, exists := upstreamPartitionIDs[upstreamTableID]
		if exists {
			triggerID += 1
			downDefs := make([]model.PartitionDefinition, 0, len(partitionIDs))
			upDefs := make([]model.PartitionDefinition, 0, len(partitionIDs))
			for _, partitionID := range partitionIDs {
				downDefs = append(downDefs, model.PartitionDefinition{
					Name: pmodel.NewCIStr(fmt.Sprintf("p_%d", partitionID)),
					ID:   downstreamID(partitionID),
				})
				upDefs = append(upDefs, model.PartitionDefinition{
					Name: pmodel.NewCIStr(fmt.Sprintf("p_%d", partitionID)),
					ID:   partitionID,
				})
			}
			createdTable.OldTable.Info.Partition = &model.PartitionInfo{
				Definitions: upDefs,
			}
			createdTable.Table.Partition = &model.PartitionInfo{
				Definitions: downDefs,
			}
		}
		// generate rewrite rules
		createdTable.RewriteRule = restoreutils.GetRewriteRules(createdTable.Table, createdTable.OldTable.Info, 0, true)
		createdTables = append(createdTables, createdTable)
	}

	require.Equal(t, len(upstreamPartitionIDs), triggerID)
	disorderTables(createdTables)
	return createdTables
}

func disorderTables(createdTables []*restoreutils.CreatedTable) {
	// Each position will be replaced by a random table
	rand.Shuffle(len(createdTables), func(i, j int) {
		createdTables[i], createdTables[j] = createdTables[j], createdTables[i]
	})
}

func file(tableID int64, startRow, endRow int, totalKvs, totalBytes uint64, cf string) *backuppb.File {
	return &backuppb.File{
		Name:       fmt.Sprintf("file_%d_%d_%s.sst", tableID, startRow, cf),
		StartKey:   tablecodec.EncodeRowKeyWithHandle(tableID, kv.IntHandle(startRow)),
		EndKey:     tablecodec.EncodeRowKeyWithHandle(tableID, kv.IntHandle(endRow)),
		TotalKvs:   totalKvs,
		TotalBytes: totalBytes,
		Cf:         cf,
	}
}

func key(tableID int64, row int) []byte {
	return tablecodec.EncodeRowKeyWithHandle(downstreamID(tableID), kv.IntHandle(row))
}

func files(physicalTableID int64, startRows []int, cfs []string) restore.BackupFileSet {
	files := make([]*backuppb.File, 0, len(startRows))
	for i, startRow := range startRows {
		files = append(files, &backuppb.File{Name: fmt.Sprintf("file_%d_%d_%s.sst", physicalTableID, startRow, cfs[i])})
	}
	return restore.BackupFileSet{
		TableID:  downstreamID(physicalTableID),
		SSTFiles: files,
	}
}

func downstreamID(upstream int64) int64 { return upstream + ((999-upstream)%10+1)*1000 }

func cptKey(tableID int64, startRow int, cf string) string {
	return snapclient.GetFileRangeKey(fmt.Sprintf("file_%d_%d_%s.sst", tableID, startRow, cf))
}

func TestSortAndValidateFileRanges(t *testing.T) {
	d := restoreutils.DefaultCFName
	w := restoreutils.WriteCFName
	cases := []struct {
		// created tables
		upstreamTableIDs     []int64
		upstreamPartitionIDs map[int64][]int64

		// files
		files map[int64]map[int64][]*backuppb.File

		// checkpoint set
		checkpointSetWithTableID map[int64]map[string]struct{}

		// config
		splitSizeBytes uint64
		splitKeyCount  uint64
		splitOnTable   bool

		// expected result
		splitKeys              [][]byte
		tableIDWithFilesGroups [][]restore.BackupFileSet
	}{
		{ // large sst, split-on-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			// downstream id: [100:10100] [101:9101] [102:8102] [103:7103]
			// downstream id: [200:10200] [201:9201] [202:8202] [203:7203]
			// downstream id: [300:10300] [301:9301] [302:8302] [303:7303]
			// sorted physical: [103, 203, 303, (102), (202), (302), 101, 201, 301, (100), 200, 300]
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           80,
			splitKeyCount:            80,
			splitOnTable:             true,
			splitKeys: [][]byte{
				/*split table key*/ key(202, 2), /*split table key*/
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // large sst, split-on-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 80,
			splitKeyCount:  80,
			splitOnTable:   true,
			splitKeys: [][]byte{
				/*split table key*/ key(202, 2), /*split table key*/
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				//{files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				//{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // large sst, no split-on-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           80,
			splitKeyCount:            80,
			splitOnTable:             false,
			splitKeys: [][]byte{
				key(102, 2), key(202, 2), key(202, 3), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // large sst, no split-on-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 80,
			splitKeyCount:  80,
			splitOnTable:   false,
			splitKeys: [][]byte{
				key(102, 2), key(202, 2), key(202, 3), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				//{files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				//{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 1, split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           350,
			splitKeyCount:            350,
			splitOnTable:             true,
			splitKeys: [][]byte{
				key(202, 2), /*split table key*/
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 1, split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 350,
			splitKeyCount:  350,
			splitOnTable:   true,
			splitKeys: [][]byte{
				key(202, 2), /*split table key*/
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				// {files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
				// {files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 1, no split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           350,
			splitKeyCount:            350,
			splitOnTable:             false,
			splitKeys: [][]byte{
				key(202, 2), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w}), files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d}), files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 1, no split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 350,
			splitKeyCount:  350,
			splitOnTable:   false,
			splitKeys: [][]byte{
				key(202, 2), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{2, 2}, []string{w, d}), files(302, []int{1}, []string{w})},
			},
		},
		{ // small sst 2, split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           450,
			splitKeyCount:            450,
			splitOnTable:             true,
			splitKeys:                [][]byte{},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{1, 1, 2, 2}, []string{w, d, w, d})},
				{files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 2, split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 450,
			splitKeyCount:  450,
			splitOnTable:   true,
			splitKeys:      [][]byte{},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
			},
		},
		{ // small sst 2, no split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           450,
			splitKeyCount:            450,
			splitOnTable:             false,
			splitKeys: [][]byte{
				key(102, 2), key(202, 3), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{1, 1, 2, 2}, []string{w, d, w, d})},
				{files(302, []int{1}, []string{w}), files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 2, no split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 450,
			splitKeyCount:  450,
			splitOnTable:   false,
			splitKeys: [][]byte{
				key(102, 2), key(202, 3), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{2, 2}, []string{w, d})},
				{files(302, []int{1}, []string{w})},
			},
		},
		{ // small sst 3, no split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           501,
			splitKeyCount:            501,
			splitOnTable:             false,
			splitKeys: [][]byte{
				key(202, 3), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w}), files(202, []int{1, 1, 2, 2}, []string{w, d, w, d})},
				{files(302, []int{1}, []string{w}), files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 3, no split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 100, 100, w), file(202, 2, 3, 100, 100, d)}},
				300: {302: {file(302, 1, 2, 100, 100, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 501,
			splitKeyCount:  501,
			splitOnTable:   false,
			splitKeys: [][]byte{
				key(202, 3), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w}), files(202, []int{2, 2}, []string{w, d, w, d})},
				{files(302, []int{1}, []string{w})},
			},
		},
		{ // small sst 4, no split-table, no checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 400, 400, w), file(202, 2, 3, 80, 80, d)}},
				300: {302: {file(302, 1, 2, 10, 10, w)}},
			},
			checkpointSetWithTableID: nil,
			splitSizeBytes:           501,
			splitKeyCount:            501,
			splitOnTable:             false,
			splitKeys: [][]byte{
				key(202, 2), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w}), files(202, []int{1, 1}, []string{w, d})},
				{files(202, []int{2, 2}, []string{w, d}), files(302, []int{1}, []string{w})},
				{files(100, []int{1, 1}, []string{w, d})},
			},
		},
		{ // small sst 4, no split-table, checkpoint
			upstreamTableIDs:     []int64{100, 200, 300},
			upstreamPartitionIDs: map[int64][]int64{100: {101, 102, 103}, 200: {201, 202, 203}, 300: {301, 302, 303}},
			files: map[int64]map[int64][]*backuppb.File{
				100: {100: {file(100, 1, 2, 100, 100, w), file(100, 1, 2, 100, 100, d)},
					102: {file(102, 1, 2, 100, 100, w)}},
				200: {202: {file(202, 1, 2, 100, 100, w), file(202, 1, 2, 100, 100, d),
					file(202, 2, 3, 400, 400, w), file(202, 2, 3, 80, 80, d)}},
				300: {302: {file(302, 1, 2, 10, 10, w)}},
			},
			checkpointSetWithTableID: map[int64]map[string]struct{}{
				downstreamID(100): {cptKey(100, 1, w): struct{}{}},
				downstreamID(202): {cptKey(202, 1, w): struct{}{}},
			},
			splitSizeBytes: 501,
			splitKeyCount:  501,
			splitOnTable:   false,
			splitKeys: [][]byte{
				key(202, 2), key(302, 2), key(100, 2),
			},
			tableIDWithFilesGroups: [][]restore.BackupFileSet{
				{files(102, []int{1}, []string{w})},
				{files(202, []int{2, 2}, []string{w, d}), files(302, []int{1}, []string{w})},
			},
		},
	}

	for i, cs := range cases {
		t.Log(i)
		createdTables := generateCreatedTables(t, cs.upstreamTableIDs, cs.upstreamPartitionIDs, cs.files, downstreamID)
		splitKeys, tableIDWithFilesGroups, err := snapclient.SortAndValidateFileRanges(createdTables, cs.checkpointSetWithTableID, cs.splitSizeBytes, cs.splitKeyCount, cs.splitOnTable)
		require.NoError(t, err)
		require.Equal(t, cs.splitKeys, splitKeys)
		require.Equal(t, len(cs.tableIDWithFilesGroups), len(tableIDWithFilesGroups))
		for i, expectFilesGroup := range cs.tableIDWithFilesGroups {
			actualFilesGroup := tableIDWithFilesGroups[i]
			require.Equal(t, len(expectFilesGroup), len(actualFilesGroup))
			for j, expectFiles := range expectFilesGroup {
				actualFiles := actualFilesGroup[j]
				require.Equal(t, expectFiles.TableID, actualFiles.TableID)
				for k, expectFile := range expectFiles.SSTFiles {
					actualFile := actualFiles.SSTFiles[k]
					require.Equal(t, expectFile.Name, actualFile.Name)
				}
			}
		}
	}
}

type splitTestGlue struct{ glue.Glue }

func (splitTestGlue) StartProgress(context.Context, string, int64, bool) glue.Progress {
	return MockUpdateCh{}
}

type splitTestRestorer struct {
	restore.SstRestorer
	started bool
	files   []*backuppb.File
	err     error
}

func (r *splitTestRestorer) GoRestore(_ func(int64), batches ...restore.BatchBackupFileSet) error {
	r.started = true
	for _, batch := range batches {
		for _, set := range batch {
			r.files = append(r.files, set.SSTFiles...)
		}
	}
	return nil
}

func (r *splitTestRestorer) WaitUntilFinish() error { return r.err }

func TestRestoreTablesSplitRegionCallback(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer client.Close()
	defer pdClient.Close()

	const id = 100
	cf := restoreutils.WriteCFName
	ssts := []*backuppb.File{file(id, 1, 2, 1, 1, cf), file(id, 2, 3, 1, 1, cf)}
	tables := generateCreatedTables(t, []int64{id}, nil, map[int64]map[int64][]*backuppb.File{
		id: {id: ssts},
	}, downstreamID)
	// A previous attempt split both ranges but only ingested the first file.
	wantKeys := [][]byte{key(id, 2), key(id, 3)}
	testutils.BootstrapWithMultiRegions(cluster, wantKeys...)
	ctx := circuitbreaker.WithCircuitBreaker(context.Background(), circuitbreaker.NewCircuitBreaker("split", circuitbreaker.Settings{}))
	for _, tc := range []struct {
		name      string
		ingestErr error
	}{
		{"success", nil},
		{"ingest failure", errors.New("ingestion failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc := snapclient.NewRestoreClient(pdClient, nil, nil, split.DefaultTestKeepaliveCfg)
			restorer := &splitTestRestorer{err: tc.ingestErr}
			rc.SetRestorer(restorer)
			calls := 0
			err := rc.RestoreTables(ctx, snapclient.RestoreTablesContext{
				Glue:           splitTestGlue{},
				CreatedTables:  tables,
				SplitSizeBytes: 1,
				SplitKeyCount:  1,
				CheckpointSetWithTableID: map[int64]map[string]struct{}{
					downstreamID(id): {cptKey(id, 1, cf): {}},
				},
				InvalidateSplitRegions: func(_ context.Context, keys [][]byte) {
					require.False(t, restorer.started)
					require.Equal(t, wantKeys, keys)
					calls++
				},
			})
			require.ErrorIs(t, err, tc.ingestErr)
			require.Equal(t, ssts[1:], restorer.files)
			require.Equal(t, 1, calls)
		})
	}
}
