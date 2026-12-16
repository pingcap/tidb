// Copyright 2022 PingCAP, Inc.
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

package ingestctrl_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ingestor/ingestctrl"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	lkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestBuildDupTask(t *testing.T) {
	p := parser.New()
	node, _, err := p.ParseSQL("create table t (a int, b int, index idx(a), index idx(b));")
	require.NoError(t, err)
	info, err := ddl.MockTableInfo(mock.NewContext(), node[0].(*ast.CreateTableStmt), 1)
	require.NoError(t, err)
	info.State = model.StatePublic
	tbl, err := tables.TableFromMeta(lkv.NewPanickingAllocators(info.SepAutoInc()), info)
	require.NoError(t, err)

	// Test build duplicate detecting task.
	testCases := []struct {
		sessOpt          *encode.SessionOptions
		hasTableRange    bool
		expectedIndexIDs []int64
	}{
		{&encode.SessionOptions{}, true, nil},
		{&encode.SessionOptions{IndexID: info.Indices[0].ID}, false, []int64{info.Indices[0].ID}},
		{&encode.SessionOptions{IndexID: info.Indices[1].ID}, false, []int64{info.Indices[1].ID}},
		{&encode.SessionOptions{IndexID: -1}, false, nil},
	}
	for _, tc := range testCases {
		dupMgr, err := ingestctrl.NewDupeDetector(
			tbl,
			"t",
			nil,
			nil,
			keyspace.CodecV1,
			nil,
			tc.sessOpt,
			4,
			log.Wrap(logutil.Logger(context.Background())),
			"test",
			"lightning",
		)
		require.NoError(t, err)
		tasks, err := ingestctrl.BuildDuplicateTaskForTest(dupMgr)
		require.NoError(t, err)
		if tc.sessOpt.IndexID == -1 {
			require.Nil(t, tasks)
		}
		var hasRecordKey bool
		var gotIndexIDs []int64
		for _, task := range tasks {
			tableID, indexID, isRecordKey, err := tablecodec.DecodeKeyHead(task.StartKey)
			require.NoError(t, err)
			require.Equal(t, info.ID, tableID)
			if isRecordKey {
				hasRecordKey = true
			} else {
				gotIndexIDs = append(gotIndexIDs, indexID)
			}
		}
		require.Equal(t, tc.hasTableRange, hasRecordKey)
		require.Equal(t, tc.expectedIndexIDs, gotIndexIDs)
	}

	// Test non-unique and non-public indexes are skipped.
	node, _, err = p.ParseSQL(`CREATE TABLE t (
		a INT, b INT, c INT,
		PRIMARY KEY(a) NONCLUSTERED,
		INDEX idx1(b),
		UNIQUE INDEX idx2(c),
		UNIQUE INDEX idx3(a, b));`)
	require.NoError(t, err)
	info, err = ddl.MockTableInfo(mock.NewContext(), node[0].(*ast.CreateTableStmt), 1)
	require.NoError(t, err)
	info.State = model.StatePublic
	info.Indices[3].State = model.StateWriteOnly
	tbl, err = tables.TableFromMeta(lkv.NewPanickingAllocators(info.SepAutoInc()), info)
	require.NoError(t, err)
	require.Len(t, tbl.Meta().Indices, 4)
	require.Equal(t, "primary", tbl.Meta().Indices[0].Name.L)
	require.Equal(t, "idx2", tbl.Meta().Indices[2].Name.L)
	expectedIndexIDs := []int64{info.Indices[0].ID, info.Indices[2].ID}

	dupMgr, err := ingestctrl.NewDupeDetector(
		tbl,
		"t",
		nil,
		nil,
		keyspace.CodecV1,
		nil,
		&encode.SessionOptions{},
		4,
		log.Wrap(logutil.Logger(context.Background())),
		"test",
		"lightning",
	)
	require.NoError(t, err)
	tasks, err := ingestctrl.BuildDuplicateTaskForTest(dupMgr)
	require.NoError(t, err)

	var hasRecordKey bool
	var gotIndexIDs []int64
	for _, task := range tasks {
		tableID, indexID, isRecordKey, err := tablecodec.DecodeKeyHead(task.StartKey)
		require.NoError(t, err)
		require.Equal(t, info.ID, tableID)
		if isRecordKey {
			hasRecordKey = true
		} else {
			gotIndexIDs = append(gotIndexIDs, indexID)
		}
	}
	require.True(t, hasRecordKey)
	require.Equal(t, expectedIndexIDs, gotIndexIDs)
}

func TestBuildIndexDupTaskEncodesKeyspaceRange(t *testing.T) {
	p := parser.New()
	tikvCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
		Name:     "test_keyspace",
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		partition *model.PartitionInfo
	}{
		{name: "unpartitioned"},
		{
			name: "partitioned",
			partition: &model.PartitionInfo{
				Type: ast.PartitionTypeHash, Expr: "a", Num: 2, Enable: true,
				Definitions: []model.PartitionDefinition{
					{ID: 10, Name: ast.NewCIStr("p0")},
					{ID: 11, Name: ast.NewCIStr("p1")},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, _, err := p.ParseSQL("create table t (a int, b int, index idx(a))")
			require.NoError(t, err)
			info, err := ddl.MockTableInfo(mock.NewContext(), node[0].(*ast.CreateTableStmt), 1)
			require.NoError(t, err)
			info.State = model.StatePublic
			tbl, err := tables.TableFromMeta(lkv.NewPanickingAllocators(info.SepAutoInc()), info)
			require.NoError(t, err)
			// Task construction needs partition metadata, without partition expression evaluation.
			info.Partition = tc.partition
			expectedTableIDs := []int64{info.ID}
			if info.Partition != nil {
				for _, def := range info.Partition.Definitions {
					expectedTableIDs = append(expectedTableIDs, def.ID)
				}
			}
			indexInfo := info.Indices[0]
			sessOpt := &encode.SessionOptions{IndexID: indexInfo.ID}
			logger := log.Wrap(logutil.Logger(context.Background()))
			dupMgr, err := ingestctrl.NewDupeDetector(tbl, "t", nil, nil, tikvCodec, nil, sessOpt, 4, logger, "test", "lightning")
			require.NoError(t, err)
			tasks, err := ingestctrl.BuildDuplicateTaskForTest(dupMgr)
			require.NoError(t, err)
			require.Len(t, tasks, len(expectedTableIDs))

			v1DupMgr, err := ingestctrl.NewDupeDetector(tbl, "t", nil, nil, keyspace.CodecV1, nil, sessOpt, 4, logger, "test", "lightning")
			require.NoError(t, err)
			expectedTasks, err := ingestctrl.BuildDuplicateTaskForTest(v1DupMgr)
			require.NoError(t, err)
			for i := range tasks {
				expectedStartPrefix := tikvCodec.EncodeKey(tablecodec.EncodeTableIndexPrefix(expectedTableIDs[i], indexInfo.ID))
				require.True(t, bytes.HasPrefix(tasks[i].StartKey, expectedStartPrefix))

				startKey, endKey, err := tikvCodec.DecodeRange(tasks[i].StartKey, tasks[i].EndKey)
				require.NoError(t, err)
				tableID, indexID, isRecordKey, err := tablecodec.DecodeKeyHead(startKey)
				require.NoError(t, err)
				require.Equal(t, expectedTableIDs[i], tableID)
				require.Equal(t, indexInfo.ID, indexID)
				require.False(t, isRecordKey)
				tasks[i].StartKey, tasks[i].EndKey = startKey, endKey
			}
			// Decoding V2 ranges must leave the same tasks, including physical table IDs.
			require.Equal(t, expectedTasks, tasks)
		})
	}
}

func buildTableForTestConvertToErrFoundConflictRecords(t *testing.T, node []ast.StmtNode) (table.Table, *lkv.Pairs) {
	mockSctx := mock.NewContext()
	info, err := ddl.MockTableInfo(mockSctx, node[0].(*ast.CreateTableStmt), 108)
	require.NoError(t, err)
	info.State = model.StatePublic
	tbl, err := tables.TableFromMeta(lkv.NewPanickingAllocators(info.SepAutoInc()), info)
	require.NoError(t, err)

	sessionOpts := encode.SessionOptions{
		SQLMode:   mysql.ModeStrictAllTables,
		Timestamp: 1234567890,
	}

	encoder, err := lkv.NewBaseKVEncoder(&encode.EncodingConfig{
		Table:          tbl,
		SessionOptions: sessionOpts,
		Logger:         log.L(),
	})
	require.NoError(t, err)
	encoder.SessionCtx.GetTableCtx().GetRowEncodingConfig().RowEncoder.Enable = true

	data1 := []types.Datum{
		types.NewIntDatum(1),
		types.NewIntDatum(6),
		types.NewStringDatum("1.csv"),
		types.NewIntDatum(101),
	}
	data2 := []types.Datum{
		types.NewIntDatum(2),
		types.NewIntDatum(6),
		types.NewStringDatum("2.csv"),
		types.NewIntDatum(102),
	}
	data3 := []types.Datum{
		types.NewIntDatum(3),
		types.NewIntDatum(7),
		types.NewStringDatum("3.csv"),
		types.NewIntDatum(103),
	}
	_, err = encoder.AddRecord(data1)
	require.NoError(t, err)
	_, err = encoder.AddRecord(data2)
	require.NoError(t, err)
	_, err = encoder.AddRecord(data3)
	require.NoError(t, err)
	return tbl, encoder.SessionCtx.TakeKvPairs()
}

func TestRetrieveKeyAndValueFromErrFoundDuplicateKeys(t *testing.T) {
	p := parser.New()
	node, _, err := p.ParseSQL("create table a (a int primary key, b int not null, c text, d int, key key_b(b));")
	require.NoError(t, err)

	_, kvPairs := buildTableForTestConvertToErrFoundConflictRecords(t, node)

	data1RowKey := kvPairs.Pairs[0].Key
	data1RowValue := kvPairs.Pairs[0].Val

	originalErr := common.ErrFoundDuplicateKeys.FastGenByArgs(data1RowKey, data1RowValue)
	rawKey, rawValue, err := ingestctrl.RetrieveKeyAndValueFromErrFoundDuplicateKeys(originalErr)
	require.NoError(t, err)
	require.Equal(t, data1RowKey, rawKey)
	require.Equal(t, data1RowValue, rawValue)

	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })
	errors.RedactLogEnabled.Store(errors.RedactLogEnable)

	// ErrFoundDuplicateKeys carries raw KV bytes for downstream duplicate decoding.
	originalErr = common.ErrFoundDuplicateKeys.FastGenByArgs(data1RowKey, data1RowValue)
	rawKey, rawValue, err = ingestctrl.RetrieveKeyAndValueFromErrFoundDuplicateKeys(originalErr)
	require.NoError(t, err)
	require.Equal(t, data1RowKey, rawKey)
	require.Equal(t, data1RowValue, rawValue)
}

func TestConvertToErrFoundConflictRecordsSingleColumnsIndex(t *testing.T) {
	p := parser.New()
	node, _, err := p.ParseSQL("create table a (a int primary key, b int not null, c text, d int, unique key key_b(b));")
	require.NoError(t, err)

	tbl, kvPairs := buildTableForTestConvertToErrFoundConflictRecords(t, node)

	data2RowKey := kvPairs.Pairs[2].Key
	data2RowValue := kvPairs.Pairs[2].Val
	data3IndexKey := kvPairs.Pairs[5].Key
	data3IndexValue := kvPairs.Pairs[5].Val

	originalErr := common.ErrFoundDuplicateKeys.FastGenByArgs(data2RowKey, data2RowValue)

	newErr := ingestctrl.ConvertToErrFoundConflictRecords(originalErr, tbl)
	require.EqualError(t, newErr, "[Lightning:Restore:ErrFoundDataConflictRecords]found data conflict records in table a, primary key is '2', row data is '(2, 6, \"2.csv\", 102)'")

	originalErr = common.ErrFoundDuplicateKeys.FastGenByArgs(data3IndexKey, data3IndexValue)

	newErr = ingestctrl.ConvertToErrFoundConflictRecords(originalErr, tbl)
	require.EqualError(t, newErr, "[Lightning:Restore:ErrFoundIndexConflictRecords]found index conflict records in table a, index name is 'a.key_b', unique key is '[7]', primary key is '3'")
}

func TestConvertToErrFoundConflictRecordsMultipleColumnsIndex(t *testing.T) {
	p := parser.New()
	node, _, err := p.ParseSQL("create table a (a int primary key, b int not null, c text, d int, unique key key_bd(b,d));")
	require.NoError(t, err)

	tbl, kvPairs := buildTableForTestConvertToErrFoundConflictRecords(t, node)

	data2RowKey := kvPairs.Pairs[2].Key
	data2RowValue := kvPairs.Pairs[2].Val
	data3IndexKey := kvPairs.Pairs[5].Key
	data3IndexValue := kvPairs.Pairs[5].Val

	originalErr := common.ErrFoundDuplicateKeys.FastGenByArgs(data2RowKey, data2RowValue)

	newErr := ingestctrl.ConvertToErrFoundConflictRecords(originalErr, tbl)
	require.EqualError(t, newErr, "[Lightning:Restore:ErrFoundDataConflictRecords]found data conflict records in table a, primary key is '2', row data is '(2, 6, \"2.csv\", 102)'")

	originalErr = common.ErrFoundDuplicateKeys.FastGenByArgs(data3IndexKey, data3IndexValue)

	newErr = ingestctrl.ConvertToErrFoundConflictRecords(originalErr, tbl)
	require.EqualError(t, newErr, "[Lightning:Restore:ErrFoundIndexConflictRecords]found index conflict records in table a, index name is 'a.key_bd', unique key is '[7 103]', primary key is '3'")
}
