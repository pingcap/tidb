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

package logclient_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/br/pkg/checkpoint"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/gluetidb"
	"github.com/pingcap/tidb/br/pkg/mock"
	"github.com/pingcap/tidb/br/pkg/operation"
	"github.com/pingcap/tidb/br/pkg/restore"
	"github.com/pingcap/tidb/br/pkg/restore/ingestrec"
	rawclient "github.com/pingcap/tidb/br/pkg/restore/internal/rawkv"
	logclient "github.com/pingcap/tidb/br/pkg/restore/log_client"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/br/pkg/stream"
	"github.com/pingcap/tidb/br/pkg/utils/consts"
	"github.com/pingcap/tidb/br/pkg/utils/iter"
	"github.com/pingcap/tidb/br/pkg/utiltest"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/rawkv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/keepalive"
)

var mc *mock.Cluster

var deleteRangeQueryList = []*stream.PreDelRangeQuery{
	{
		Sql: "INSERT IGNORE INTO mysql.gc_delete_range VALUES (%?, %?, %?, %?, %?), (%?, %?, %?, %?, %?)",
		ParamsList: []stream.DelRangeParams{
			{
				JobID:    1,
				ElemID:   1,
				StartKey: hex.EncodeToString(tablecodec.EncodeTablePrefix(123456)),
				EndKey:   hex.EncodeToString(tablecodec.EncodeTablePrefix(123457)),
			},
			{
				JobID:    1,
				ElemID:   2,
				StartKey: hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(123456, 2)),
				EndKey:   hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(123456, 3)),
			},
		},
	},
	{
		// When the last table id has no rewrite rule
		Sql: "INSERT IGNORE INTO mysql.gc_delete_range VALUES (%?, %?, %?, %?, %?),",
		ParamsList: []stream.DelRangeParams{
			{
				JobID:    2,
				ElemID:   1,
				StartKey: hex.EncodeToString(tablecodec.EncodeTablePrefix(234567)),
				EndKey:   hex.EncodeToString(tablecodec.EncodeTablePrefix(234568)),
			},
		},
	},
	{
		// When all the tables have no rewrite rule
		Sql:        "INSERT IGNORE INTO mysql.gc_delete_range VALUES ",
		ParamsList: nil,
	},
}

func requireLockMetaInStorage(
	ctx context.Context,
	t *testing.T,
	stg storage.ExternalStorage,
	pathPrefix string,
	resource operation.LockResourceType,
) storage.LockMeta {
	t.Helper()

	var metas []storage.LockMeta
	err := stg.WalkDir(ctx, &storage.WalkOption{}, func(path string, size int64) error {
		if !strings.HasPrefix(path, pathPrefix) {
			return nil
		}
		content, err := stg.ReadFile(ctx, path)
		if err != nil {
			return err
		}
		var meta storage.LockMeta
		if err := json.Unmarshal(content, &meta); err != nil {
			if strings.Contains(path, ".INTENT.") {
				return nil
			}
			return errors.Annotatef(err, "failed to parse lock metadata from %s", path)
		}
		if meta.LockType == string(resource) {
			metas = append(metas, meta)
		}
		return nil
	})
	require.NoError(t, err)
	require.Len(t, metas, 1)
	return metas[0]
}

func TestGetLockedMigrationsWritesOperationMetadata(t *testing.T) {
	ctx := context.Background()
	path := filepath.ToSlash(t.TempDir())
	backend, err := storage.ParseBackend("local://"+path, nil)
	require.NoError(t, err)
	stg, err := storage.New(ctx, backend, nil)
	require.NoError(t, err)

	appendOpCtx, err := operation.NewContext("test append migration")
	require.NoError(t, err)
	appendOpCtx.SetHintField("restore_id", "123")
	_, err = stream.MigrationExtension(stg).WithOperationContext(appendOpCtx).AppendMigration(ctx, stream.NewMigration())
	require.NoError(t, err)

	opCtx, err := operation.NewContext("test log restore")
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, domain.NewMockDomain(), fakeSession{})
	require.NoError(t, client.SetStorage(ctx, backend, nil))
	client.SetRestoreID(456)
	client.SetOperationContext(opCtx)

	migs, err := client.GetLockedMigrations(ctx)
	require.NoError(t, err)
	defer migs.ReadLock.UnlockOnCleanUp(ctx)

	meta := requireLockMetaInStorage(ctx, t, stg, "v1/LOCK", operation.LockResourceMigrationRead)
	require.Equal(t, opCtx.OperationID, meta.OwnerID)
	require.Contains(t, meta.Hint, "operation_started_at="+opCtx.StartedAt.Format(time.RFC3339))
	require.Contains(t, meta.Hint, "restore_id=456")
}

func TestDeleteRangeQueryExec(t *testing.T) {
	ctx := context.Background()
	m := mc
	g := gluetidb.New()
	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })
	for _, mode := range []string{"OFF", "ON", "MARKER"} {
		t.Run(mode, func(t *testing.T) {
			errors.RedactLogEnabled.Store(mode)
			core, recorded := observer.New(zap.InfoLevel)
			restoreLogger := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{
				Core:  core,
				Level: zap.NewAtomicLevelAt(zap.InfoLevel),
			})
			t.Cleanup(restoreLogger)

			client := logclient.NewLogClient(
				split.NewFakePDClient(nil, false, nil), nil, nil, keepalive.ClientParameters{})
			require.NoError(t, client.Init(ctx, g, m.Storage))
			t.Cleanup(func() { client.Close(ctx) })
			client.RunGCRowsLoader(ctx)
			for _, query := range deleteRangeQueryList {
				client.RecordDeleteRange(query)
			}
			require.NoError(t, client.InsertGCRows(ctx))

			entries := recorded.FilterMessage("insert into the delete range").All()
			require.Len(t, entries, 3)
			entryIndex := 0
			for _, query := range deleteRangeQueryList {
				for _, params := range query.ParamsList {
					fields := entries[entryIndex].ContextMap()
					require.Equal(t, params.StartKey, fields["startKey"])
					require.Equal(t, params.EndKey, fields["endKey"])
					entryIndex++
				}
			}
		})
	}
}

func TestDeleteRangeQuery(t *testing.T) {
	ctx := context.Background()
	m := mc

	g := gluetidb.New()
	client := logclient.NewLogClient(
		split.NewFakePDClient(nil, false, nil), nil, nil, keepalive.ClientParameters{})
	err := client.Init(ctx, g, m.Storage)
	require.NoError(t, err)

	client.RunGCRowsLoader(ctx)

	for _, query := range deleteRangeQueryList {
		client.RecordDeleteRange(query)
	}
	querys := client.GetGCRows()
	require.Equal(t, len(querys), len(deleteRangeQueryList))
	for i, query := range querys {
		expected_query := deleteRangeQueryList[i]
		require.Equal(t, expected_query.Sql, query.Sql)
		require.Equal(t, len(expected_query.ParamsList), len(query.ParamsList))
		for j := range expected_query.ParamsList {
			require.Equal(t, expected_query.ParamsList[j], query.ParamsList[j])
		}
	}
}

func TestRestoreBatchMetaKVFiles(t *testing.T) {
	client := logclient.NewLogClient(nil, nil, nil, keepalive.ClientParameters{})
	files := []*backuppb.DataFileInfo{}
	// test empty files and entries
	next, err := client.RestoreBatchMetaKVFiles(context.Background(), files[0:], nil, make([]*logclient.KvEntryWithTS, 0), math.MaxUint64, nil, nil, "")
	require.NoError(t, err)
	require.Equal(t, 0, len(next))
}

// metaReplayRPC records the CF and physical keys after rawkv has applied its options.
type metaReplayRPC struct {
	tikv.Client
	mu      sync.Mutex
	batches []*kvrpcpb.RawBatchPutRequest
}

func (r *metaReplayRPC) SendRequest(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	if req.Type != tikvrpc.CmdRawBatchPut {
		return nil, errors.Errorf("unexpected meta replay request: %v", req.Type)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, req.RawBatchPut())
	return &tikvrpc.Response{Resp: &kvrpcpb.RawBatchPutResponse{}}, nil
}

func TestRestoreMetaKVDefaultVersions(t *testing.T) {
	const base uint64 = 400036290571534337 // realistic TSO for the write CF encoding
	const rewriteTS = base + 200
	key := func(db, table int64, ts uint64) kv.Key {
		return (&stream.RawMetaKey{Key: meta.DBkey(db), Field: meta.TableKey(table), Ts: ts}).EncodeMetaKey()
	}
	event := func(ts uint64, value []byte) []byte {
		return stream.EncodeKVEntry(key(1, 2, base+ts), value)
	}
	oldValue, err := json.Marshal(&model.TableInfo{ID: 2, State: model.StateWriteOnly})
	require.NoError(t, err)
	newValue, err := json.Marshal(&model.TableInfo{ID: 2, State: model.StatePublic})
	require.NoError(t, err)
	data, defaults := buildTestBuffer(consts.DefaultCF, event(100, oldValue), event(130, newValue))
	defaults.Type, defaults.MinTs, defaults.MaxTs = backuppb.FileType_Put, base+100, base+130
	buf, writes := buildTestBuffer(consts.WriteCF,
		event(120, codec.EncodeUvarint([]byte{stream.WriteTypePut}, base+100)),
		event(140, codec.EncodeUvarint([]byte{stream.WriteTypePut}, base+130)))
	writes.Type, writes.MinTs, writes.MaxTs = backuppb.FileType_Put, base+120, base+140
	writes.RangeOffset = uint64(len(data))
	data = append(data, buf...)

	for _, tc := range []struct {
		restoreTS    uint64
		wantStartTS  uint64
		wantDefaults []uint64
		wantState    model.SchemaState
	}{
		{125, 100, []uint64{100}, model.StateWriteOnly},
		{135, 100, []uint64{100, 130}, model.StateWriteOnly},
		{140, 130, []uint64{100, 130}, model.StatePublic},
	} {
		t.Run(fmt.Sprint(tc.restoreTS), func(t *testing.T) {
			client := &logclient.LogClient{LogFileManager: logclient.TEST_NewLogFileManager(base, base+tc.restoreTS, base, &logclient.FakeStreamMetadataHelper{Data: data})}
			db := stream.NewDBReplace("db", 11)
			db.TableMap[2] = stream.NewTableReplace("t", 22)
			sr := stream.NewSchemasReplace(map[int64]*stream.DBReplace{1: db}, false, nil, rewriteTS, nil, false)
			rp := logclient.NewRestoreMetaKVProcessor(client, sr, func(uint64, uint64) {}, func() {})
			ctx := context.Background()
			sink := &metaReplayRPC{}
			store := rawkv.ClientProbe{Client: &rawkv.Client{}}
			store.SetRegionCache(mc.Storage.(tikv.Storage).GetRegionCache())
			store.SetRPCClient(sink)
			client.TEST_SetRawKVBatchClient(rawclient.NewRawKVBatchClient(store.Client, 64))
			require.NoError(t, logclient.LoadAndProcessMetaKVFilesInBatch(ctx,
				[]*backuppb.DataFileInfo{defaults}, []*backuppb.DataFileInfo{writes}, rp))

			defaultsByKey := make(map[string][]byte)
			var write stream.RawWriteCFValue
			var visible []byte
			for _, batch := range sink.batches {
				switch batch.Cf {
				case consts.DefaultCF:
					for _, pair := range batch.Pairs {
						defaultsByKey[string(pair.Key)] = pair.Value
					}
				case consts.WriteCF:
					for _, pair := range batch.Pairs {
						require.Equal(t, []byte(key(11, 22, rewriteTS)), pair.Key, "unexpected physical key in write CF")
						require.NoError(t, write.ParseFrom(pair.Value))
						require.True(t, write.IsPut(), "expected a committed Put")
						require.False(t, write.HasShortValue(), "expected the value in default CF")
						visible = defaultsByKey[string(key(11, 22, write.GetStartTs()))]
						require.NotEmpty(t, visible, "write references a missing default CF version")
					}
				default:
					t.Fatalf("unexpected column family %q", batch.Cf)
				}
			}
			require.NotEmpty(t, visible, "missing restored write in write CF")
			require.Equal(t, base+tc.wantStartTS, write.GetStartTs())
			var table model.TableInfo
			require.NoError(t, json.Unmarshal(visible, &table))
			require.Equal(t, tc.wantState, table.State)
			require.Len(t, defaultsByKey, len(tc.wantDefaults))
			for _, ts := range tc.wantDefaults {
				require.Contains(t, defaultsByKey, string(key(11, 22, base+ts)))
			}
		})
	}
}

func TestRestoreMetaKVFilesWithBatchMethod1(t *testing.T) {
	var filesDefault []*backuppb.DataFileInfo
	var filesWrite []*backuppb.DataFileInfo
	batchCount := 0

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			require.Equal(t, 0, len(entries))
			require.Equal(t, 0, len(files))
			batchCount++
			return nil, nil
		},
	}
	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		filesDefault,
		filesWrite,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, batchCount, 2)
}

func TestRestoreMetaKVFilesWithBatchMethod2_default_empty(t *testing.T) {
	var filesDefault []*backuppb.DataFileInfo
	filesWrite := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 120,
		},
	}
	batchCount := 0

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			if len(entries) == 0 && len(files) == 0 {
				require.Equal(t, consts.DefaultCF, cf)
				batchCount++
			} else {
				require.Equal(t, 0, len(entries))
				require.Equal(t, 1, len(files))
				require.Equal(t, uint64(100), files[0].MinTs)
				require.Equal(t, consts.WriteCF, cf)
			}
			require.Equal(t, uint64(math.MaxUint64), filterTS)
			return nil, nil
		},
	}
	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		filesDefault,
		filesWrite,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, batchCount, 1)
}

func TestRestoreMetaKVFilesWithBatchMethod2_write_empty_1(t *testing.T) {
	filesDefault := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 120,
		},
	}
	var filesWrite []*backuppb.DataFileInfo
	batchCount := 0

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			if len(entries) == 0 && len(files) == 0 {
				require.Equal(t, consts.WriteCF, cf)
				batchCount++
			} else {
				require.Equal(t, 0, len(entries))
				require.Equal(t, 1, len(files))
				require.Equal(t, uint64(100), files[0].MinTs)
				require.Equal(t, consts.DefaultCF, cf)
			}
			require.Equal(t, uint64(math.MaxUint64), filterTS)
			return nil, nil
		},
	}

	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		filesDefault,
		filesWrite,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, batchCount, 1)
}

func TestRestoreMetaKVFilesWithBatchMethod2_write_empty_2(t *testing.T) {
	filesDefault := []*backuppb.DataFileInfo{
		{
			Path:   "f1",
			MinTs:  100,
			MaxTs:  120,
			Length: logclient.MetaKVBatchSize - 1000,
		},
		{
			Path:   "f2",
			MinTs:  110,
			MaxTs:  1100,
			Length: logclient.MetaKVBatchSize,
		},
	}
	var filesWrite []*backuppb.DataFileInfo
	emptyCount := 0
	batchCount := 0

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			if len(entries) == 0 && len(files) == 0 {
				// write - write
				require.Equal(t, consts.WriteCF, cf)
				emptyCount++
				if emptyCount == 1 {
					require.Equal(t, uint64(110), filterTS)
				} else {
					require.Equal(t, uint64(math.MaxUint64), filterTS)
				}
			} else {
				// default - default
				batchCount++
				require.Equal(t, 1, len(files))
				require.Equal(t, consts.DefaultCF, cf)
				if batchCount == 1 {
					require.Equal(t, uint64(100), files[0].MinTs)
					require.Equal(t, uint64(110), filterTS)
					return nil, nil
				}
				require.Equal(t, 0, len(entries))
			}
			return nil, nil
		},
	}

	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		filesDefault,
		filesWrite,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, batchCount, 2)
	require.Equal(t, emptyCount, 2)
}

func TestRestoreMetaKVFilesWithBatchMethod_with_entries(t *testing.T) {
	filesDefault := []*backuppb.DataFileInfo{
		{
			Path:   "f1",
			MinTs:  100,
			MaxTs:  120,
			Length: logclient.MetaKVBatchSize - 1000,
		},
		{
			Path:   "f2",
			MinTs:  110,
			MaxTs:  1100,
			Length: logclient.MetaKVBatchSize,
		},
	}
	var filesWrite []*backuppb.DataFileInfo
	emptyCount := 0
	batchCount := 0

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			if len(entries) == 0 && len(files) == 0 {
				// write - write
				require.Equal(t, consts.WriteCF, cf)
				emptyCount++
				if emptyCount == 1 {
					require.Equal(t, uint64(110), filterTS)
				} else {
					require.Equal(t, uint64(math.MaxUint64), filterTS)
				}
			} else {
				// default - default
				batchCount++
				require.Equal(t, 1, len(files))
				require.Equal(t, consts.DefaultCF, cf)
				if batchCount == 1 {
					require.Equal(t, uint64(100), files[0].MinTs)
					require.Equal(t, uint64(110), filterTS)
					return nil, nil
				}
				require.Equal(t, 0, len(entries))
			}
			return nil, nil
		},
	}

	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		filesDefault,
		filesWrite,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, batchCount, 2)
	require.Equal(t, emptyCount, 2)
}

func TestRestoreMetaKVFilesWithBatchMethod3(t *testing.T) {
	defaultFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 140,
			MaxTs: 150,
		},
		{
			Path:  "f5",
			MinTs: 150,
			MaxTs: 160,
		},
	}
	writeFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 135,
			MaxTs: 150,
		},
		{
			Path:  "f5",
			MinTs: 150,
			MaxTs: 160,
		},
	}

	batchCount := 0
	result := make(map[int][]*backuppb.DataFileInfo)
	resultKV := make(map[int]int)

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			result[batchCount] = files
			t.Log(filterTS)
			resultKV[batchCount] = len(entries)
			batchCount++
			return make([]*logclient.KvEntryWithTS, batchCount), nil
		},
	}

	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		defaultFiles,
		writeFiles,
		mockProcessor,
	)

	require.Nil(t, err)
	require.Equal(t, len(result), 4)
	require.Equal(t, result[0], defaultFiles[0:3])
	require.Equal(t, resultKV[0], 0)
	require.Equal(t, result[1], writeFiles[0:4])
	require.Equal(t, resultKV[1], 0)
	require.Equal(t, result[2], defaultFiles[3:])
	require.Equal(t, resultKV[2], 1)
	require.Equal(t, result[3], writeFiles[4:])
	require.Equal(t, resultKV[3], 2)
}

func TestRestoreMetaKVFilesWithBatchMethod4(t *testing.T) {
	defaultFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 110,
			MaxTs: 150,
		},
	}

	writeFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 110,
			MaxTs: 150,
		},
	}
	batchCount := 0
	result := make(map[int][]*backuppb.DataFileInfo)

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			result[batchCount] = files
			batchCount++
			return nil, nil
		},
	}

	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		defaultFiles,
		writeFiles,
		mockProcessor,
	)

	require.Nil(t, err)
	require.Equal(t, len(result), 4)
	require.Equal(t, result[0], defaultFiles[0:2])
	require.Equal(t, result[1], writeFiles[0:2])
	require.Equal(t, result[2], defaultFiles[2:])
	require.Equal(t, result[3], writeFiles[2:])
}

func TestRestoreMetaKVFilesWithBatchMethod5(t *testing.T) {
	defaultFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 110,
			MaxTs: 150,
		},
	}

	writeFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 100,
		},
		{
			Path:  "f3",
			MinTs: 100,
			MaxTs: 130,
		},
		{
			Path:  "f4",
			MinTs: 100,
			MaxTs: 150,
		},
	}
	batchCount := 0
	result := make(map[int][]*backuppb.DataFileInfo)

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			result[batchCount] = files
			batchCount++
			return nil, nil
		},
	}
	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		defaultFiles,
		writeFiles,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, len(result), 4)
	require.Equal(t, result[0], defaultFiles[0:2])
	require.Equal(t, result[1], writeFiles[0:])
	require.Equal(t, result[2], defaultFiles[2:])
	require.Equal(t, len(result[3]), 0)
}

func TestRestoreMetaKVFilesWithBatchMethod6(t *testing.T) {
	defaultFiles := []*backuppb.DataFileInfo{
		{
			Path:   "f1",
			MinTs:  100,
			MaxTs:  120,
			Length: 100,
		},
		{
			Path:   "f2",
			MinTs:  100,
			MaxTs:  120,
			Length: logclient.MetaKVBatchSize - 100,
		},
		{
			Path:   "f3",
			MinTs:  110,
			MaxTs:  130,
			Length: 1,
		},
		{
			Path:   "f4",
			MinTs:  140,
			MaxTs:  150,
			Length: 1,
		},
		{
			Path:   "f5",
			MinTs:  150,
			MaxTs:  160,
			Length: 1,
		},
	}

	writeFiles := []*backuppb.DataFileInfo{
		{
			Path:  "f1",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f2",
			MinTs: 100,
			MaxTs: 120,
		},
		{
			Path:  "f3",
			MinTs: 110,
			MaxTs: 140,
		},
		{
			Path:  "f4",
			MinTs: 120,
			MaxTs: 150,
		},
		{
			Path:  "f5",
			MinTs: 140,
			MaxTs: 160,
		},
	}

	batchCount := 0
	result := make(map[int][]*backuppb.DataFileInfo)
	resultKV := make(map[int]int)

	mockProcessor := &mockBatchProcessor{
		processFunc: func(ctx context.Context,
			files []*backuppb.DataFileInfo,
			entries []*logclient.KvEntryWithTS,
			filterTS uint64,
			cf string) ([]*logclient.KvEntryWithTS, error) {
			result[batchCount] = files
			t.Log(filterTS)
			resultKV[batchCount] = len(entries)
			batchCount++
			return make([]*logclient.KvEntryWithTS, batchCount), nil
		},
	}
	err := logclient.LoadAndProcessMetaKVFilesInBatch(
		context.Background(),
		defaultFiles,
		writeFiles,
		mockProcessor,
	)
	require.Nil(t, err)
	require.Equal(t, len(result), 6)
	require.Equal(t, result[0], defaultFiles[0:2])
	require.Equal(t, resultKV[0], 0)
	require.Equal(t, result[1], writeFiles[0:2])
	require.Equal(t, resultKV[1], 0)
	require.Equal(t, result[2], defaultFiles[2:3])
	require.Equal(t, resultKV[2], 1)
	require.Equal(t, result[3], writeFiles[2:4])
	require.Equal(t, resultKV[3], 2)
	require.Equal(t, result[4], defaultFiles[3:])
	require.Equal(t, resultKV[4], 3)
	require.Equal(t, result[5], writeFiles[4:])
	require.Equal(t, resultKV[5], 4)
}

func TestSortMetaKVFiles(t *testing.T) {
	files := []*backuppb.DataFileInfo{
		{
			Path:       "f5",
			MinTs:      110,
			MaxTs:      150,
			ResolvedTs: 120,
		},
		{
			Path:       "f1",
			MinTs:      100,
			MaxTs:      100,
			ResolvedTs: 80,
		},
		{
			Path:       "f2",
			MinTs:      100,
			MaxTs:      100,
			ResolvedTs: 90,
		},
		{
			Path:       "f4",
			MinTs:      110,
			MaxTs:      130,
			ResolvedTs: 120,
		},
		{
			Path:       "f3",
			MinTs:      105,
			MaxTs:      130,
			ResolvedTs: 100,
		},
	}

	files = logclient.SortMetaKVFiles(files)
	require.Equal(t, len(files), 5)
	require.Equal(t, files[0].Path, "f1")
	require.Equal(t, files[1].Path, "f2")
	require.Equal(t, files[2].Path, "f3")
	require.Equal(t, files[3].Path, "f4")
	require.Equal(t, files[4].Path, "f5")
}

func toLogDataFileInfoIter(logIter iter.TryNextor[*backuppb.DataFileInfo]) logclient.LogIter {
	return iter.Map(logIter, func(d *backuppb.DataFileInfo) *logclient.LogDataFileInfo {
		return &logclient.LogDataFileInfo{
			DataFileInfo: d,
		}
	})
}

func TestApplyKVFilesWithSingelMethod(t *testing.T) {
	var (
		totalKVCount int64  = 0
		totalSize    uint64 = 0
		logs                = make([]string, 0)
	)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
		},
		{
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
		}, {
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		totalKVCount += kvCount
		totalSize += size
		for _, f := range files {
			logs = append(logs, f.GetPath())
		}
	}

	logclient.ApplyKVFilesWithSingleMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		applyFunc,
		&applyWg,
	)

	require.Equal(t, totalKVCount, int64(15))
	require.Equal(t, totalSize, uint64(300))
	require.Equal(t, logs, []string{"log1", "log2", "log3"})
}

func TestApplyKVFilesWithBatchMethod1(t *testing.T) {
	var (
		runCount            = 0
		batchCount   int    = 3
		batchSize    uint64 = 1000
		totalKVCount int64  = 0
		logs                = make([][]string, 0)
	)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log5",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
			RegionId:        1,
		}, {
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log4",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          800,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		},
		{
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          200,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		runCount += 1
		totalKVCount += kvCount
		log := make([]string, 0, len(files))
		for _, f := range files {
			log = append(log, f.GetPath())
		}
		logs = append(logs, log)
	}

	logclient.ApplyKVFilesWithBatchMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		batchCount,
		batchSize,
		applyFunc,
		&applyWg,
	)

	require.Equal(t, runCount, 3)
	require.Equal(t, totalKVCount, int64(25))
	require.Equal(t,
		logs,
		[][]string{
			{"log1", "log2"},
			{"log3", "log4"},
			{"log5"},
		},
	)
}

func TestApplyKVFilesWithBatchMethod2(t *testing.T) {
	var (
		runCount            = 0
		batchCount   int    = 2
		batchSize    uint64 = 1500
		totalKVCount int64  = 0
		logs                = make([][]string, 0)
	)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
			RegionId:        1,
		}, {
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log4",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log5",
			NumberOfEntries: 5,
			Length:          800,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		},
		{
			Path:            "log6",
			NumberOfEntries: 5,
			Length:          200,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		runCount += 1
		totalKVCount += kvCount
		log := make([]string, 0, len(files))
		for _, f := range files {
			log = append(log, f.GetPath())
		}
		logs = append(logs, log)
	}

	logclient.ApplyKVFilesWithBatchMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		batchCount,
		batchSize,
		applyFunc,
		&applyWg,
	)

	require.Equal(t, runCount, 4)
	require.Equal(t, totalKVCount, int64(30))
	require.Equal(t,
		logs,
		[][]string{
			{"log2", "log3"},
			{"log5", "log6"},
			{"log4"},
			{"log1"},
		},
	)
}

func TestApplyKVFilesWithBatchMethod3(t *testing.T) {
	var (
		runCount            = 0
		batchCount   int    = 2
		batchSize    uint64 = 1500
		totalKVCount int64  = 0
		logs                = make([][]string, 0)
	)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          2000,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
			RegionId:        1,
		}, {
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          2000,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			RegionId:        1,
		}, {
			Path:            "log5",
			NumberOfEntries: 5,
			Length:          800,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        3,
		},
		{
			Path:            "log6",
			NumberOfEntries: 5,
			Length:          200,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			RegionId:        3,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		runCount += 1
		totalKVCount += kvCount
		log := make([]string, 0, len(files))
		for _, f := range files {
			log = append(log, f.GetPath())
		}
		logs = append(logs, log)
	}

	logclient.ApplyKVFilesWithBatchMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		batchCount,
		batchSize,
		applyFunc,
		&applyWg,
	)

	require.Equal(t, totalKVCount, int64(25))
	require.Equal(t,
		logs,
		[][]string{
			{"log2"},
			{"log5", "log6"},
			{"log3"},
			{"log1"},
		},
	)
}

func TestApplyKVFilesWithBatchMethod4(t *testing.T) {
	var (
		runCount            = 0
		batchCount   int    = 2
		batchSize    uint64 = 1500
		totalKVCount int64  = 0
		logs                = make([][]string, 0)
	)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          2000,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
			TableId:         1,
		}, {
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         1,
		}, {
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         2,
		}, {
			Path:            "log4",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         1,
		}, {
			Path:            "log5",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			TableId:         2,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		runCount += 1
		totalKVCount += kvCount
		log := make([]string, 0, len(files))
		for _, f := range files {
			log = append(log, f.GetPath())
		}
		logs = append(logs, log)
	}

	logclient.ApplyKVFilesWithBatchMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		batchCount,
		batchSize,
		applyFunc,
		&applyWg,
	)

	require.Equal(t, runCount, 4)
	require.Equal(t, totalKVCount, int64(25))
	require.Equal(t,
		logs,
		[][]string{
			{"log2", "log4"},
			{"log5"},
			{"log3"},
			{"log1"},
		},
	)
}

func TestApplyKVFilesWithBatchMethod5(t *testing.T) {
	var lock sync.Mutex
	types := make([]backuppb.FileType, 0)
	ds := []*backuppb.DataFileInfo{
		{
			Path:            "log1",
			NumberOfEntries: 5,
			Length:          2000,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Delete,
			TableId:         1,
		}, {
			Path:            "log2",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         1,
		}, {
			Path:            "log3",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         2,
		}, {
			Path:            "log4",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.WriteCF,
			Type:            backuppb.FileType_Put,
			TableId:         1,
		}, {
			Path:            "log5",
			NumberOfEntries: 5,
			Length:          100,
			Cf:              consts.DefaultCF,
			Type:            backuppb.FileType_Put,
			TableId:         2,
		},
	}
	var applyWg sync.WaitGroup
	applyFunc := func(
		files []*logclient.LogDataFileInfo,
		kvCount int64,
		size uint64,
	) {
		if len(files) == 0 {
			return
		}
		applyWg.Add(1)
		go func() {
			defer applyWg.Done()
			if files[0].Type == backuppb.FileType_Put {
				time.Sleep(time.Second)
			}
			lock.Lock()
			types = append(types, files[0].Type)
			lock.Unlock()
		}()
	}

	logclient.ApplyKVFilesWithBatchMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		2,
		1500,
		applyFunc,
		&applyWg,
	)

	applyWg.Wait()
	require.Equal(t, backuppb.FileType_Delete, types[len(types)-1])

	types = make([]backuppb.FileType, 0)
	logclient.ApplyKVFilesWithSingleMethod(
		context.TODO(),
		toLogDataFileInfoIter(iter.FromSlice(ds)),
		applyFunc,
		&applyWg,
	)

	applyWg.Wait()
	require.Equal(t, backuppb.FileType_Delete, types[len(types)-1])
}

type mockLogIter struct {
	next int
}

func (m *mockLogIter) TryNext(ctx context.Context) iter.IterResult[*logclient.LogDataFileInfo] {
	if m.next > 10000 {
		return iter.Done[*logclient.LogDataFileInfo]()
	}
	m.next += 1
	return iter.Emit(&logclient.LogDataFileInfo{
		DataFileInfo: &backuppb.DataFileInfo{
			StartKey: []byte(fmt.Sprintf("a%d", m.next)),
			EndKey:   []byte("b"),
			Length:   1024, // 1 KB
		},
	})
}

func TestLogFilesIterWithSplitHelper(t *testing.T) {
	var tableID int64 = 76
	var oldTableID int64 = 80
	rewriteRules := &utils.RewriteRules{
		Data: []*import_sstpb.RewriteRule{
			{
				OldKeyPrefix: tablecodec.EncodeTablePrefix(oldTableID),
				NewKeyPrefix: tablecodec.EncodeTablePrefix(tableID),
			},
		},
	}
	rewriteRulesMap := map[int64]*utils.RewriteRules{
		oldTableID: rewriteRules,
	}
	mockIter := &mockLogIter{}
	ctx := context.Background()
	w := restore.PipelineRestorerWrapper[*logclient.LogDataFileInfo]{
		PipelineRegionsSplitter: split.NewPipelineRegionsSplitter(split.NewFakeSplitClient(), 144*1024*1024, 1440000),
	}
	s, err := logclient.NewLogSplitStrategy(ctx, false, nil, rewriteRulesMap, func(uint64, uint64) {})
	require.NoError(t, err)
	logIter := w.WithSplit(context.Background(), mockIter, s)
	next := 0
	for r := logIter.TryNext(ctx); !r.Finished; r = logIter.TryNext(ctx) {
		require.NoError(t, r.Err)
		next += 1
		require.Equal(t, []byte(fmt.Sprintf("a%d", next)), r.Item.StartKey)
	}
}

type fakeSession struct {
	glue.Session
}

func (fs fakeSession) GetSessionCtx() sessionctx.Context {
	return fakeSessionContext{}
}

type fakeSessionContext struct {
	sessionctx.Context
}

func (fsc fakeSessionContext) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	return fakeSQLExecutor{}
}

type fakeSQLExecutor struct {
	sqlexec.RestrictedSQLExecutor
}

func (fse fakeSQLExecutor) ExecRestrictedSQL(_ context.Context, _ []sqlexec.OptionFuncAlias, query string, args ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	return nil, nil, errors.Errorf("name: %s, %v", query, args)
}

type recordingSession struct {
	glue.Session
	refreshArgs []*model.RefreshMetaArgs
}

func (s *recordingSession) RefreshMeta(_ context.Context, args *model.RefreshMetaArgs) error {
	cloned := *args
	s.refreshArgs = append(s.refreshArgs, &cloned)
	return nil
}

func TestInitSchemasReplaceForDDL(t *testing.T) {
	ctx := context.Background()
	path := filepath.ToSlash(t.TempDir())
	backend, err := storage.ParseBackend("local://"+path, nil)
	require.NoError(t, err)
	stg, err := storage.New(ctx, backend, nil)
	require.NoError(t, err)

	{
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, domain.NewMockDomain(), fakeSession{})
		client.SetStorage(ctx, backend, nil)
		err := stg.WriteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 1, 2, 0), []byte(""))
		require.NoError(t, err)
		err = stg.WriteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 1, 1, 0), []byte("123"))
		require.NoError(t, err)
		err = client.GetBaseIDMapAndMerge(ctx, false, false, nil, stream.NewTableMappingManager(), "")
		require.Error(t, err)
		require.Contains(t, err.Error(), "proto: wrong")
		err = stg.DeleteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 1, 1, 0))
		require.NoError(t, err)
	}

	{
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, domain.NewMockDomain(), fakeSession{})
		client.SetStorage(ctx, backend, nil)
		err := stg.WriteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 1, 2, 0), []byte("123"))
		require.NoError(t, err)
		err = client.GetBaseIDMapAndMerge(ctx, false, true, nil, stream.NewTableMappingManager(), "")
		require.Error(t, err)
		require.Contains(t, err.Error(), "proto: wrong")
		err = stg.DeleteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 1, 2, 0))
		require.NoError(t, err)
	}

	{
		s := utiltest.CreateRestoreSchemaSuite(t)
		tk := testkit.NewTestKit(t, s.Mock.Storage)
		tk.Exec(session.CreatePITRIDMap)
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)
		err = client.GetBaseIDMapAndMerge(ctx, false, true, nil, stream.NewTableMappingManager(), "")
		require.Error(t, err)
		require.Contains(t, err.Error(), "saved PiTR ID map is missing")

		ids, err := client.GenGlobalIDs(ctx, 1)
		require.NoError(t, err)
		manager := stream.NewTableMappingManager()
		manager.DBReplaceMap[10] = &stream.DBReplace{
			Name:         "source_db",
			DbID:         110,
			SourceDBInfo: &model.DBInfo{ID: 10, Name: pmodel.NewCIStr("source_db"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				20: {
					Name:         "log_created_table",
					TableID:      120,
					TargetDBName: "log_only_target",
					TargetDBID:   ids[0],
				},
			},
		}
		manager.DBReplaceMap[30] = &stream.DBReplace{
			Name:        "LOG_ONLY_TARGET",
			DbID:        ids[0],
			TableMap:    map[stream.UpstreamID]*stream.TableReplace{},
			FilteredOut: true,
		}
		require.NoError(t, client.TEST_saveIDMap(ctx, manager, nil))
		dbInfo, exists := s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("log_only_target"))
		require.True(t, exists)
		require.NotEqual(t, ids[0], dbInfo.ID)
		require.Equal(t, dbInfo.ID, manager.DBReplaceMap[10].TableMap[20].TargetDBID)
		require.Equal(t, dbInfo.ID, manager.DBReplaceMap[30].DbID)
		require.NoError(t, client.ValidateTableRouteTargetDatabases(ctx, manager))

		tk.MustExec("DROP DATABASE log_only_target")
		err = client.ValidateTableRouteTargetDatabases(ctx, manager)
		require.ErrorContains(t, err, "persisted table-route target database log_only_target is missing")
		_, exists = s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("log_only_target"))
		require.False(t, exists)
	}

	t.Run("refresh table metadata in its routed target database", func(t *testing.T) {
		session := &recordingSession{}
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, nil, session)
		schemasReplace := &stream.SchemasReplace{
			DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{
				10: {
					Name: "source_db",
					DbID: 110,
					TableMap: map[stream.UpstreamID]*stream.TableReplace{
						20: {
							Name:         "target_table",
							TableID:      120,
							TargetDBName: "target_db",
							TargetDBID:   210,
						},
					},
				},
			},
		}

		require.NoError(t, client.RefreshMetaForTables(ctx, schemasReplace))
		require.Len(t, session.refreshArgs, 1)
		require.Equal(t, int64(210), session.refreshArgs[0].SchemaID)
		require.Equal(t, int64(120), session.refreshArgs[0].TableID)
		require.Equal(t, "target_db", session.refreshArgs[0].InvolvedDB)
	})

	t.Run("skip database refresh when every table is routed to another schema", func(t *testing.T) {
		session := &recordingSession{}
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, nil, session)
		schemasReplace := stream.NewSchemasReplace(map[stream.UpstreamID]*stream.DBReplace{
			10: {
				Name: "source_db",
				DbID: 110,
				TableMap: map[stream.UpstreamID]*stream.TableReplace{
					20: {
						Name:         "target_table",
						TableID:      120,
						TargetDBName: "target_db",
						TargetDBID:   210,
					},
				},
			},
		}, false, nil, 0, nil, false)
		// A deleted table under a fully routed-out source schema is observed, but
		// that must not trigger a DB-level refresh of the source schema itself.
		schemasReplace.GetDeletedTables()[10] = map[stream.UpstreamID]struct{}{20: {}}

		require.NoError(t, client.RefreshMetaForTables(ctx, schemasReplace))
		require.Len(t, session.refreshArgs, 1)
		require.Equal(t, int64(120), session.refreshArgs[0].TableID)
		require.Equal(t, "target_db", session.refreshArgs[0].InvolvedDB)
	})

	t.Run("reject missing target database settings", func(t *testing.T) {
		s := utiltest.CreateRestoreSchemaSuite(t)
		tk := testkit.NewTestKit(t, s.Mock.Storage)
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)
		manager := stream.NewTableMappingManager()
		manager.DBReplaceMap[10] = &stream.DBReplace{
			Name: "source", SourceName: "source", DbID: 110,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				20: {Name: "copy", TableID: 120, TargetDBName: "missing_settings_target", TargetDBID: 900},
			},
		}
		manager.DBReplaceMap[30] = &stream.DBReplace{
			Name: "known", SourceName: "known", DbID: 130,
			SourceDBInfo: &model.DBInfo{ID: 30, Name: pmodel.NewCIStr("known"), Charset: "utf8mb4", Collate: "utf8mb4_bin"},
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				40: {Name: "copy", TableID: 140, TargetDBName: "aaa_known_settings_target", TargetDBID: 910},
			},
		}
		require.ErrorContains(t, client.EnsureTableRouteTargetDatabases(ctx, manager), "source database settings are unavailable")
		_, created := s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("aaa_known_settings_target"))
		require.False(t, created, "validate every target before creating the first schema")
		_, exists := s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("missing_settings_target"))
		require.False(t, exists)
		tk.MustExec("CREATE DATABASE missing_settings_target")
		info, _ := s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("missing_settings_target"))
		manager.DBReplaceMap[10].TableMap[20].TargetDBID = info.ID
		require.NoError(t, client.EnsureTableRouteTargetDatabases(ctx, manager))
	})

	t.Run("create table-route target database with source schema metadata", func(t *testing.T) {
		s := utiltest.CreateRestoreSchemaSuite(t)
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)

		manager := stream.NewTableMappingManager()
		manager.DBReplaceMap[10] = &stream.DBReplace{
			Name: "source_db",
			DbID: 110,
			SourceDBInfo: &model.DBInfo{
				ID:      10,
				Name:    pmodel.NewCIStr("source_db"),
				Charset: "latin1",
				Collate: "latin1_bin",
			},
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				20: {
					Name:         "t",
					TableID:      120,
					TargetDBName: "routed_target",
					TargetDBID:   900,
				},
			},
		}
		require.NoError(t, client.EnsureTableRouteTargetDatabases(ctx, manager))
		dbInfo, exists := s.Mock.Domain.InfoSchema().SchemaByName(pmodel.NewCIStr("routed_target"))
		require.True(t, exists)
		require.Equal(t, "latin1", dbInfo.Charset)
		require.Equal(t, "latin1_bin", dbInfo.Collate)
		require.Equal(t, dbInfo.ID, manager.DBReplaceMap[10].TableMap[20].TargetDBID)
	})

	t.Run("reject routed target table that already exists with a different id", func(t *testing.T) {
		s := utiltest.CreateRestoreSchemaSuite(t)
		tk := testkit.NewTestKit(t, s.Mock.Storage)
		tk.MustExec("create database existing_db")
		tk.MustExec("create table existing_db.t (id int)")
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)

		existing, err := s.Mock.Domain.InfoSchema().TableByName(ctx, pmodel.NewCIStr("existing_db"), pmodel.NewCIStr("t"))
		require.NoError(t, err)

		manager := stream.NewTableMappingManager()
		manager.DBReplaceMap[10] = &stream.DBReplace{
			Name: "source_db",
			DbID: 110,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				20: {
					Name:         "t",
					TableID:      existing.Meta().ID + 1,
					TargetDBName: "existing_db",
					TargetDBID:   existing.Meta().DBID,
				},
			},
		}
		err = client.ValidateTargetTableExistence(ctx, manager)
		require.ErrorContains(t, err, "already exists with table ID")

		// The same ID is a legitimate continuation of a previous PiTR run.
		manager.DBReplaceMap[10].TableMap[20].TableID = existing.Meta().ID
		require.NoError(t, client.ValidateTargetTableExistence(ctx, manager))

		// A target that does not exist yet is allowed.
		manager.DBReplaceMap[10].TableMap[20].Name = "not_created_yet"
		manager.DBReplaceMap[10].TableMap[20].TableID = 999
		require.NoError(t, client.ValidateTargetTableExistence(ctx, manager))
	})

	t.Run("allow a table owned by a previous run that this interval replaces", func(t *testing.T) {
		s := utiltest.CreateRestoreSchemaSuite(t)
		tk := testkit.NewTestKit(t, s.Mock.Storage)
		tk.MustExec("create database existing_db")
		tk.MustExec("create table existing_db.t (id int)")
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)

		existing, err := s.Mock.Domain.InfoSchema().TableByName(ctx, pmodel.NewCIStr("existing_db"), pmodel.NewCIStr("t"))
		require.NoError(t, err)

		// A previous run of this restore created existing_db.t. The current
		// interval truncates/recreates the source table, so the new upstream ID
		// still carries a temporary downstream ID. The existing table is owned by
		// this restore and is replaced by the log replay, so it is not a conflict.
		manager := stream.NewTableMappingManager()
		manager.DBReplaceMap[10] = &stream.DBReplace{
			Name: "existing_db",
			DbID: 110,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				20: {Name: "t", TableID: existing.Meta().ID, TargetDBName: "existing_db", TargetDBID: existing.Meta().DBID},
				21: {Name: "t", TableID: -13, TargetDBName: "existing_db", TargetDBID: existing.Meta().DBID},
			},
		}
		require.NoError(t, client.ValidateTargetTableExistence(ctx, manager))

		// The same temporary ID without an owning entry is still rejected.
		delete(manager.DBReplaceMap[10].TableMap, 20)
		require.ErrorContains(t, client.ValidateTargetTableExistence(ctx, manager), "already exists with table ID")
	})

	for _, tc := range []struct {
		name           string
		crossSchema    bool
		omitOldOwner   bool
		filterOwner    bool
		expectConflict bool
	}{
		{name: "allow owned snapshot tables before name reuse is replayed"},
		{name: "allow historical ownership before cross schema rename is replayed", crossSchema: true},
		{name: "reject ownership in another schema without a historical location", crossSchema: true, omitOldOwner: true, expectConflict: true},
		{name: "reject ownership from a filtered table", filterOwner: true, expectConflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := utiltest.CreateRestoreSchemaSuite(t)
			tk := testkit.NewTestKit(t, s.Mock.Storage)
			tk.MustExec("create database rename_src")
			tk.MustExec("create database rename_dst")
			tk.MustExec("create table rename_src.a (id int)")
			secondDB := "rename_src"
			if tc.crossSchema {
				secondDB = "rename_dst"
			}
			tk.MustExec("create table " + secondDB + ".b (id int)")
			g := gluetidb.New()
			se, err := g.CreateSession(s.Mock.Storage)
			require.NoError(t, err)
			client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)
			infoSchema := s.Mock.Domain.InfoSchema()
			first, err := infoSchema.TableByName(ctx, pmodel.NewCIStr("rename_src"), pmodel.NewCIStr("a"))
			require.NoError(t, err)
			second, err := infoSchema.TableByName(ctx, pmodel.NewCIStr(secondDB), pmodel.NewCIStr("b"))
			require.NoError(t, err)

			// Snapshot ownership uses the original locations. The scan already
			// carries the final names for a -> c, b -> a, before replay starts.
			base := map[stream.UpstreamID]*stream.DBReplace{
				10: {Name: "rename_src", DbID: first.Meta().DBID, TableMap: map[stream.UpstreamID]*stream.TableReplace{
					20: {Name: "a", TableID: first.Meta().ID},
				}},
			}
			manager := stream.NewTableMappingManager()
			manager.DBReplaceMap[10] = &stream.DBReplace{
				Name: "rename_src", DbID: -10,
				TableMap: map[stream.UpstreamID]*stream.TableReplace{
					20: {Name: "c", TableID: -20},
					21: {Name: "a", TableID: -21},
				},
			}
			if tc.crossSchema {
				base[11] = &stream.DBReplace{
					Name: "rename_dst", DbID: second.Meta().DBID,
					TableMap: map[stream.UpstreamID]*stream.TableReplace{
						21: {Name: "b", TableID: second.Meta().ID},
					},
				}
				// Cross-schema RENAME leaves historical locations in both buckets.
				manager.DBReplaceMap[11] = &stream.DBReplace{
					Name: "rename_dst", DbID: -11,
					TableMap: map[stream.UpstreamID]*stream.TableReplace{
						20: {Name: "c", TableID: -20},
						21: {Name: "a", TableID: -21},
					},
				}
			} else {
				base[10].TableMap[21] = &stream.TableReplace{Name: "b", TableID: second.Meta().ID}
			}
			manager.MergeBaseDBReplace(base)
			if tc.omitOldOwner {
				delete(manager.DBReplaceMap[10].TableMap, 20)
			}
			if tc.filterOwner {
				manager.DBReplaceMap[10].TableMap[20].FilteredOut = true
			}
			err = client.ValidateTargetTableExistence(ctx, manager)
			if tc.expectConflict {
				require.ErrorContains(t, err, "already exists with table ID")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func downstreamID(upstreamID int64) int64 {
	return upstreamID + 10000000
}

func emptyDB(startupID, endupID int64, replaces map[int64]*stream.DBReplace) {
	for id := startupID; id < endupID; id += 1 {
		replaces[id] = &stream.DBReplace{
			Name: fmt.Sprintf("db_%d", id),
			DbID: downstreamID(id),
		}
	}
}

func emptyTables(dbupID, startupID, endupID int64, replaces map[int64]*stream.DBReplace) {
	tableMap := make(map[int64]*stream.TableReplace)
	for id := startupID; id < endupID; id += 1 {
		tableMap[id] = &stream.TableReplace{
			Name:    fmt.Sprintf("table_%d", id),
			TableID: downstreamID(id),
		}
	}
	replaces[dbupID] = &stream.DBReplace{
		Name:     fmt.Sprintf("db_%d", dbupID),
		DbID:     downstreamID(dbupID),
		TableMap: tableMap,
	}
}

func partitions(dbupID, tableupID, startupID, endupID int64, replaces map[int64]*stream.DBReplace) {
	partitionMap := make(map[int64]int64)
	for id := startupID; id < endupID; id += 1 {
		partitionMap[id] = downstreamID(id)
	}
	replaces[dbupID] = &stream.DBReplace{
		Name: fmt.Sprintf("db_%d", dbupID),
		DbID: downstreamID(dbupID),
		TableMap: map[int64]*stream.TableReplace{
			tableupID: {
				Name:         fmt.Sprintf("table_%d", tableupID),
				TableID:      downstreamID(tableupID),
				PartitionMap: partitionMap,
			},
		},
	}
}

func getDBMap() map[int64]*stream.DBReplace {
	replaces := make(map[int64]*stream.DBReplace)
	emptyDB(1, 3000, replaces)
	emptyTables(3000, 3001, 8000, replaces)
	partitions(8000, 8001, 8002, 12000, replaces)
	emptyTables(12000, 12001, 30000, replaces)
	return replaces
}

func mustMarshalPITRIDMapBackupMeta(t *testing.T, schemaVersion uint32) []byte {
	t.Helper()

	backupMeta := &backuppb.BackupMeta{
		BackupSchemaVersion: schemaVersion,
		ClusterVersion:      "8.5.6",
		BrVersion:           "v8.5.6",
		DbMaps: (&stream.TableMappingManager{
			DBReplaceMap: getDBMap(),
		}).ToProto(),
	}
	data, err := proto.Marshal(backupMeta)
	require.NoError(t, err)
	return data
}

func TestPITRIDMap(t *testing.T) {
	ctx := context.Background()
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec(session.CreatePITRIDMap)
	g := gluetidb.New()
	se, err := g.CreateSession(s.Mock.Storage)
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 3, s.Mock.Domain, se)
	baseTableMappingManager := &stream.TableMappingManager{
		DBReplaceMap: getDBMap(),
	}
	err = client.TEST_saveIDMap(ctx, baseTableMappingManager, nil)
	require.NoError(t, err)
	newSchemaReplaces, err := client.TEST_initSchemasMap(ctx, 1, nil)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	client2 := logclient.TEST_NewLogClient(123, 1, 2, 4, s.Mock.Domain, se)
	newSchemaReplaces, err = client2.TEST_initSchemasMap(ctx, 2, nil)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	newSchemaReplaces, err = client.TEST_initSchemasMap(ctx, 2, nil)
	require.NoError(t, err)

	require.Equal(t, len(baseTableMappingManager.DBReplaceMap), len(newSchemaReplaces))
	for _, dbMap := range newSchemaReplaces {
		baseDbMap := baseTableMappingManager.DBReplaceMap[dbMap.IdMap.UpstreamId]
		require.NotNil(t, baseDbMap)
		require.Equal(t, baseDbMap.DbID, dbMap.IdMap.DownstreamId)
		require.Equal(t, baseDbMap.Name, dbMap.Name)
		require.Equal(t, len(baseDbMap.TableMap), len(dbMap.Tables))
		for _, tableMap := range dbMap.Tables {
			baseTableMap := baseDbMap.TableMap[tableMap.IdMap.UpstreamId]
			require.NotNil(t, baseTableMap)
			require.Equal(t, baseTableMap.TableID, tableMap.IdMap.DownstreamId)
			require.Equal(t, baseTableMap.Name, tableMap.Name)
			require.Equal(t, len(baseTableMap.PartitionMap), len(tableMap.Partitions))
			for _, partitionMap := range tableMap.Partitions {
				basePartitionMap, exist := baseTableMap.PartitionMap[partitionMap.UpstreamId]
				require.True(t, exist)
				require.Equal(t, basePartitionMap, partitionMap.DownstreamId)
			}
		}
	}

	t.Run("independent task loads the predecessor map", func(t *testing.T) {
		previous := logclient.TEST_NewLogClient(123, 1, 10, 3, s.Mock.Domain, se)
		previous.SetRestoreID(101)
		require.NoError(t, previous.TEST_saveIDMap(ctx, baseTableMappingManager, nil))
		next := logclient.TEST_NewLogClient(123, 10, 20, 3, s.Mock.Domain, se)
		next.SetRestoreID(102)
		mapping := stream.NewTableMappingManager()
		require.NoError(t, next.GetBaseIDMapAndMerge(ctx, false, false, nil, mapping, ""))
		require.Equal(t, baseTableMappingManager.DBReplaceMap[1].DbID, mapping.DBReplaceMap[1].DbID)
	})

	t.Run("missing checkpoint map cannot use the predecessor", func(t *testing.T) {
		previous := logclient.TEST_NewLogClient(123, 1, 30, 3, s.Mock.Domain, se)
		previous.SetRestoreID(103)
		require.NoError(t, previous.TEST_saveIDMap(ctx, baseTableMappingManager, nil))
		next := logclient.TEST_NewLogClient(123, 30, 40, 3, s.Mock.Domain, se)
		next.SetRestoreID(103)
		err := next.GetBaseIDMapAndMerge(ctx, false, true, nil, stream.NewTableMappingManager(), "")
		require.ErrorContains(t, err, "saved PiTR ID map is missing")
	})

	t.Run("an existing empty checkpoint map is valid", func(t *testing.T) {
		client := logclient.TEST_NewLogClient(123, 1, 70, 3, s.Mock.Domain, se)
		client.SetRestoreID(107)
		require.NoError(t, client.TEST_saveIDMap(ctx, stream.NewTableMappingManager(), nil))
		require.NoError(t, client.GetBaseIDMapAndMerge(ctx, false, true, nil, stream.NewTableMappingManager(), ""))
	})

	t.Run("ambiguous predecessor tasks are rejected", func(t *testing.T) {
		for _, restoreID := range []uint64{104, 105} {
			previous := logclient.TEST_NewLogClient(123, 1, 50, 3, s.Mock.Domain, se)
			previous.SetRestoreID(restoreID)
			require.NoError(t, previous.TEST_saveIDMap(ctx, baseTableMappingManager, nil))
		}
		next := logclient.TEST_NewLogClient(123, 50, 60, 3, s.Mock.Domain, se)
		next.SetRestoreID(106)
		err := next.GetBaseIDMapAndMerge(ctx, false, false, nil, stream.NewTableMappingManager(), "")
		require.ErrorContains(t, err, "multiple PiTR ID maps")
		// Current-task loading must retain restore_id isolation even at an
		// endpoint for which several independent maps exist.
		owner := logclient.TEST_NewLogClient(123, 1, 50, 3, s.Mock.Domain, se)
		owner.SetRestoreID(104)
		require.NoError(t, owner.GetBaseIDMapAndMerge(ctx, false, true, nil, stream.NewTableMappingManager(), ""))
	})

	t.Run("reject newer backup schema version", func(t *testing.T) {
		data := mustMarshalPITRIDMapBackupMeta(t, backuppb.BackupSchemaVersion+1)
		err = se.ExecuteInternal(ctx, "DELETE FROM mysql.tidb_pitr_id_map WHERE restore_id = %? and restored_ts = %? and upstream_cluster_id = %?;",
			uint64(0), uint64(2), uint64(3))
		require.NoError(t, err)
		for startIdx, segmentID := 0, 0; startIdx < len(data); segmentID += 1 {
			endIdx := min(startIdx+logclient.PITRIdMapBlockSize, len(data))
			err = se.ExecuteInternal(ctx,
				"REPLACE INTO mysql.tidb_pitr_id_map (restore_id, restored_ts, upstream_cluster_id, segment_id, id_map) VALUES (%?, %?, %?, %?, %?);",
				uint64(0), uint64(2), uint64(3), segmentID, data[startIdx:endIdx],
			)
			require.NoError(t, err)
			startIdx = endIdx
		}

		_, err = client.TEST_initSchemasMap(ctx, 2, nil)
		require.ErrorContains(t, err, "requires schema version")
	})
}

func TestPITRIDMapOnStorage(t *testing.T) {
	ctx := context.Background()
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec("DROP TABLE IF EXISTS mysql.tidb_pitr_id_map")
	g := gluetidb.New()
	se, err := g.CreateSession(s.Mock.Storage)
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 3, s.Mock.Domain, se)
	backend, err := storage.ParseBackend("local://"+filepath.ToSlash(t.TempDir()), nil)
	require.NoError(t, err)
	err = client.SetStorage(ctx, backend, nil)
	require.NoError(t, err)
	baseTableMappingManager := &stream.TableMappingManager{
		DBReplaceMap: getDBMap(),
	}
	err = client.TEST_saveIDMap(ctx, baseTableMappingManager, nil)
	require.NoError(t, err)
	newSchemaReplaces, err := client.TEST_initSchemasMap(ctx, 1, nil)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	client2 := logclient.TEST_NewLogClient(123, 1, 2, 4, s.Mock.Domain, se)
	backend2, err := storage.ParseBackend("local://"+filepath.ToSlash(t.TempDir()+"/temp_another"), nil)
	require.NoError(t, err)
	err = client2.SetStorage(ctx, backend2, nil)
	require.NoError(t, err)
	newSchemaReplaces, err = client2.TEST_initSchemasMap(ctx, 2, nil)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	newSchemaReplaces, err = client.TEST_initSchemasMap(ctx, 2, nil)
	require.NoError(t, err)

	require.Equal(t, len(baseTableMappingManager.DBReplaceMap), len(newSchemaReplaces))
	for _, dbMap := range newSchemaReplaces {
		baseDbMap := baseTableMappingManager.DBReplaceMap[dbMap.IdMap.UpstreamId]
		require.NotNil(t, baseDbMap)
		require.Equal(t, baseDbMap.DbID, dbMap.IdMap.DownstreamId)
		require.Equal(t, baseDbMap.Name, dbMap.Name)
		require.Equal(t, len(baseDbMap.TableMap), len(dbMap.Tables))
		for _, tableMap := range dbMap.Tables {
			baseTableMap := baseDbMap.TableMap[tableMap.IdMap.UpstreamId]
			require.NotNil(t, baseTableMap)
			require.Equal(t, baseTableMap.TableID, tableMap.IdMap.DownstreamId)
			require.Equal(t, baseTableMap.Name, tableMap.Name)
			require.Equal(t, len(baseTableMap.PartitionMap), len(tableMap.Partitions))
			for _, partitionMap := range tableMap.Partitions {
				basePartitionMap, exist := baseTableMap.PartitionMap[partitionMap.UpstreamId]
				require.True(t, exist)
				require.Equal(t, basePartitionMap, partitionMap.DownstreamId)
			}
		}
	}

	t.Run("reject newer backup schema version", func(t *testing.T) {
		client := logclient.TEST_NewLogClient(123, 1, 2, 3, s.Mock.Domain, se)
		backend, err := storage.ParseBackend("local://"+filepath.ToSlash(t.TempDir()), nil)
		require.NoError(t, err)
		stg, err := storage.New(ctx, backend, nil)
		require.NoError(t, err)
		err = client.SetStorage(ctx, backend, nil)
		require.NoError(t, err)
		data := mustMarshalPITRIDMapBackupMeta(t, backuppb.BackupSchemaVersion+1)
		require.NoError(t, stg.WriteFile(ctx, logclient.PitrIDMapsFilenameForTask(123, 3, 2, 0), data))

		_, err = client.TEST_initSchemasMap(ctx, 2, nil)
		require.ErrorContains(t, err, "requires schema version")
	})
}

func TestPITRIDMapRouteFingerprintContinuity(t *testing.T) {
	ctx := context.Background()
	t.Run("routed resume keeps saved filters and allocated identities", func(t *testing.T) {
		dom := domain.NewMockDomain()
		backend, err := storage.ParseBackend("local://"+filepath.ToSlash(t.TempDir()), nil)
		require.NoError(t, err)
		client := logclient.TEST_NewLogClient(123, 1, 2, 3, dom, fakeSession{})
		require.NoError(t, client.SetStorage(ctx, backend, nil))
		saved := stream.NewTableMappingManager()
		saved.DBReplaceMap[1] = &stream.DBReplace{
			Name: "x", SourceName: "s", DbID: 800, FilteredOut: true, SchemaRouted: true,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{
				11: {Name: "copy", TableID: 901, TargetDBName: "y", TargetDBID: 900, FilteredOut: true},
			},
		}
		require.NoError(t, client.TEST_saveIDMap(ctx, saved, nil, "route"))
		scan := stream.NewTableMappingManager()
		scan.DBReplaceMap[1] = &stream.DBReplace{
			Name: "s", SourceName: "s", DbID: -1,
			TableMap: map[stream.UpstreamID]*stream.TableReplace{11: {Name: "t", TableID: -2}},
		}
		require.NoError(t, client.GetBaseIDMapAndMerge(ctx, false, true, nil, scan, "route"))
		require.Equal(t, "x", scan.DBReplaceMap[1].Name)
		require.Equal(t, "s", scan.DBReplaceMap[1].SourceName)
		require.Equal(t, int64(800), scan.DBReplaceMap[1].DbID)
		require.True(t, scan.DBReplaceMap[1].FilteredOut)
		require.True(t, scan.DBReplaceMap[1].TableMap[11].FilteredOut)
		require.Equal(t, "copy", scan.DBReplaceMap[1].TableMap[11].Name)
		require.Equal(t, int64(901), scan.DBReplaceMap[1].TableMap[11].TableID)
		require.Equal(t, int64(900), scan.DBReplaceMap[1].TableMap[11].TargetDBID)
	})

	testCases := []struct {
		name                 string
		persistedFingerprint string
		currentFingerprint   string
		wantErr              bool
	}{
		{
			name:                 "same rules",
			persistedFingerprint: "route-target-a",
			currentFingerprint:   "route-target-a",
		},
		{
			name:                 "legacy no rename",
			persistedFingerprint: "",
			currentFingerprint:   "",
		},
		{
			name:                 "rename to none",
			persistedFingerprint: "route-target-a",
			currentFingerprint:   "",
			wantErr:              true,
		},
		{
			name:                 "none to rename",
			persistedFingerprint: "",
			currentFingerprint:   "route-target-a",
			wantErr:              true,
		},
		{
			name:                 "target A to target B",
			persistedFingerprint: "route-target-a",
			currentFingerprint:   "route-target-b",
			wantErr:              true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			dom := domain.NewMockDomain()
			backend, err := storage.ParseBackend("local://"+filepath.ToSlash(t.TempDir()), nil)
			require.NoError(t, err)

			previousTaskClient := logclient.TEST_NewLogClient(123, 0, 1, 3, dom, fakeSession{})
			require.NoError(t, previousTaskClient.SetStorage(ctx, backend, nil))
			baseManager := &stream.TableMappingManager{DBReplaceMap: getDBMap()}
			require.NoError(t, previousTaskClient.TEST_saveIDMap(
				ctx, baseManager, nil, testCase.persistedFingerprint,
			))

			currentTaskClient := logclient.TEST_NewLogClient(123, 1, 2, 3, dom, fakeSession{})
			require.NoError(t, currentTaskClient.SetStorage(ctx, backend, nil))
			mergedManager := stream.NewTableMappingManager()
			err = currentTaskClient.GetBaseIDMapAndMerge(
				ctx, false, false, nil, mergedManager, testCase.currentFingerprint,
			)
			if testCase.wantErr {
				require.ErrorContains(t, err, "restore rename rules do not match the previous PiTR ID map")
				require.Empty(t, mergedManager.DBReplaceMap)
				return
			}

			require.NoError(t, err)
			require.Len(t, mergedManager.DBReplaceMap, len(baseManager.DBReplaceMap))
		})
	}
}

func TestPITRIDMapOnCheckpointStorage(t *testing.T) {
	t.Run("storage maps retain task ownership at a shared boundary", func(t *testing.T) {
		ctx := context.Background()
		s := utiltest.CreateRestoreSchemaSuite(t)
		g := gluetidb.New()
		se, err := g.CreateSession(s.Mock.Storage)
		require.NoError(t, err)
		storage, err := storage.NewLocalStorage(t.TempDir())
		require.NoError(t, err)
		manager := checkpoint.NewLogStorageMetaManager(storage, nil, 123, "test", 101)
		first := logclient.TEST_NewLogClient(123, 1, 50, 3, s.Mock.Domain, se)
		first.SetRestoreID(101)
		first.SetUseCheckpoint()
		firstMap := stream.NewTableMappingManager()
		firstMap.DBReplaceMap[1] = &stream.DBReplace{Name: "first", SourceName: "first", DbID: 800, TableMap: map[stream.UpstreamID]*stream.TableReplace{}}
		require.NoError(t, first.TEST_saveIDMap(ctx, firstMap, manager, "same-routes"))
		next := logclient.TEST_NewLogClient(123, 50, 60, 3, s.Mock.Domain, se)
		next.SetRestoreID(103)
		next.SetUseCheckpoint()
		merged := stream.NewTableMappingManager()
		require.NoError(t, next.GetBaseIDMapAndMerge(ctx, false, false, manager, merged, "same-routes"))
		require.Equal(t, "first", merged.DBReplaceMap[1].Name)
		second := logclient.TEST_NewLogClient(123, 1, 50, 3, s.Mock.Domain, se)
		second.SetRestoreID(102)
		second.SetUseCheckpoint()
		secondMap := stream.NewTableMappingManager()
		secondMap.DBReplaceMap[1] = &stream.DBReplace{Name: "second", SourceName: "second", DbID: 900, TableMap: map[stream.UpstreamID]*stream.TableReplace{}}
		require.NoError(t, second.TEST_saveIDMap(ctx, secondMap, manager, "same-routes"))
		loaded, err := first.TEST_initSchemasMap(ctx, 50, manager)
		require.NoError(t, err)
		require.Equal(t, "first", loaded[0].Name)
		require.ErrorContains(t, next.GetBaseIDMapAndMerge(ctx, false, false, manager, stream.NewTableMappingManager(), "same-routes"), "multiple PiTR ID maps")
		missing := logclient.TEST_NewLogClient(123, 1, 50, 3, s.Mock.Domain, se)
		missing.SetRestoreID(103)
		missing.SetUseCheckpoint()
		require.ErrorContains(t, missing.GetBaseIDMapAndMerge(ctx, false, true, manager, stream.NewTableMappingManager(), "same-routes"), "saved PiTR ID map is missing")
		upstream := logclient.TEST_NewLogClient(123, 1, 50, 4, s.Mock.Domain, se)
		upstream.SetRestoreID(101)
		upstream.SetUseCheckpoint()
		require.NoError(t, upstream.TEST_saveIDMap(ctx, secondMap, manager, "same-routes"))
		loaded, err = first.TEST_initSchemasMap(ctx, 50, manager)
		require.NoError(t, err)
		require.Equal(t, "first", loaded[0].Name)
		otherNext := logclient.TEST_NewLogClient(123, 50, 60, 4, s.Mock.Domain, se)
		otherNext.SetRestoreID(103)
		otherNext.SetUseCheckpoint()
		require.NoError(t, otherNext.GetBaseIDMapAndMerge(ctx, false, false, manager, stream.NewTableMappingManager(), "same-routes"))
		legacy, err := proto.Marshal(&backuppb.BackupMeta{DbMaps: firstMap.ToProto(), BackupSchemaVersion: backuppb.BackupSchemaVersion})
		require.NoError(t, err)
		require.NoError(t, storage.WriteFile(ctx, logclient.PitrIDMapsFilename(123, 80), legacy))
		legacyNext := logclient.TEST_NewLogClient(123, 80, 90, 3, s.Mock.Domain, se)
		legacyNext.SetRestoreID(105)
		legacyNext.SetUseCheckpoint()
		require.ErrorContains(t, legacyNext.GetBaseIDMapAndMerge(ctx, false, false, manager, stream.NewTableMappingManager(), "same-routes"), "has no task owner")
	})

	ctx := context.Background()
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec(session.CreatePITRIDMap)
	g := gluetidb.New()
	se, err := g.CreateSession(s.Mock.Storage)
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 3, s.Mock.Domain, se)
	client.SetUseCheckpoint()
	stg, err := storage.NewLocalStorage("local://" + filepath.ToSlash(t.TempDir()))
	require.NoError(t, err)
	logCheckpointMetaManager := checkpoint.NewLogStorageMetaManager(
		stg, nil, 123, "test", 1)
	defer logCheckpointMetaManager.Close()
	baseTableMappingManager := &stream.TableMappingManager{
		DBReplaceMap: getDBMap(),
	}
	err = client.TEST_saveIDMap(ctx, baseTableMappingManager, logCheckpointMetaManager)
	require.NoError(t, err)
	newSchemaReplaces, err := client.TEST_initSchemasMap(ctx, 1, logCheckpointMetaManager)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	client2 := logclient.TEST_NewLogClient(123, 1, 2, 4, s.Mock.Domain, se)
	stg, err = storage.NewLocalStorage("local://" + filepath.ToSlash(t.TempDir()) + "/temp_another")
	require.NoError(t, err)
	logCheckpointMetaManager2 := checkpoint.NewLogStorageMetaManager(
		stg, nil, 123, "test", 1)
	defer logCheckpointMetaManager.Close()
	newSchemaReplaces, err = client2.TEST_initSchemasMap(ctx, 2, logCheckpointMetaManager2)
	require.NoError(t, err)
	require.Nil(t, newSchemaReplaces)
	newSchemaReplaces, err = client.TEST_initSchemasMap(ctx, 2, logCheckpointMetaManager)
	require.NoError(t, err)

	require.Equal(t, len(baseTableMappingManager.DBReplaceMap), len(newSchemaReplaces))
	for _, dbMap := range newSchemaReplaces {
		baseDbMap := baseTableMappingManager.DBReplaceMap[dbMap.IdMap.UpstreamId]
		require.NotNil(t, baseDbMap)
		require.Equal(t, baseDbMap.DbID, dbMap.IdMap.DownstreamId)
		require.Equal(t, baseDbMap.Name, dbMap.Name)
		require.Equal(t, len(baseDbMap.TableMap), len(dbMap.Tables))
		for _, tableMap := range dbMap.Tables {
			baseTableMap := baseDbMap.TableMap[tableMap.IdMap.UpstreamId]
			require.NotNil(t, baseTableMap)
			require.Equal(t, baseTableMap.TableID, tableMap.IdMap.DownstreamId)
			require.Equal(t, baseTableMap.Name, tableMap.Name)
			require.Equal(t, len(baseTableMap.PartitionMap), len(tableMap.Partitions))
			for _, partitionMap := range tableMap.Partitions {
				basePartitionMap, exist := baseTableMap.PartitionMap[partitionMap.UpstreamId]
				require.True(t, exist)
				require.Equal(t, basePartitionMap, partitionMap.DownstreamId)
			}
		}
	}
}

func TestLogRestoreCheckpointRouteFingerprint(t *testing.T) {
	ctx := context.Background()
	newManager := func(t *testing.T) checkpoint.LogMetaManagerT {
		storage, err := storage.NewLocalStorage(t.TempDir())
		require.NoError(t, err)
		manager := checkpoint.NewLogStorageMetaManager(storage, nil, 123, "test", 1)
		t.Cleanup(manager.Close)
		return manager
	}
	newClient := func(t *testing.T) *logclient.LogClient {
		client := logclient.TEST_NewLogClient(123, 1, 2, 3, nil, nil)
		require.NoError(t, client.SetCurrentTS(4))
		return client
	}
	loadOrCreate := func(t *testing.T, client *logclient.LogClient, manager checkpoint.LogMetaManagerT, fingerprint string) error {
		_, err := client.LoadOrCreateCheckpointMetadataForLogRestore(
			ctx, 5, 1, 2, "1.1", nil, manager, fingerprint)
		return err
	}

	t.Run("same fingerprint resumes and changed fingerprint is rejected", func(t *testing.T) {
		manager := newManager(t)
		client := newClient(t)
		require.NoError(t, loadOrCreate(t, client, manager, "route-a"))
		require.NoError(t, loadOrCreate(t, client, manager, "route-a"))
		require.ErrorContains(t, loadOrCreate(t, client, manager, "route-b"),
			"restore rename rules do not match the log restore checkpoint")
	})

	t.Run("legacy empty fingerprint accepts only no rename", func(t *testing.T) {
		manager := newManager(t)
		client := newClient(t)
		require.NoError(t, loadOrCreate(t, client, manager, ""))
		require.NoError(t, loadOrCreate(t, client, manager, ""))
		require.ErrorContains(t, loadOrCreate(t, client, manager, "route-a"),
			"restore rename rules do not match the log restore checkpoint")
	})
}

func TestRepairIngestIndexFromCheckpoint(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.Exec("CREATE TABLE test.repair_index_t1(id int, a int, b int, key i1(id), key i2(a));")
	g := gluetidb.New()
	ctx := context.Background()
	se, err := g.CreateSession(s.Mock.Storage)
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)
	client.SetUseCheckpoint()

	infoschema := s.Mock.InfoSchema()
	table, err := infoschema.TableByName(ctx, pmodel.NewCIStr("test"), pmodel.NewCIStr("repair_index_t1"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	indexIDi1 := int64(0)
	indexIDi2 := int64(0)
	for _, indexInfo := range tableInfo.Indices {
		switch indexInfo.Name.L {
		case "i1":
			indexIDi1 = indexInfo.ID
		case "i2":
			indexIDi2 = indexInfo.ID
		}
	}
	require.NotEqual(t, int64(0), indexIDi1)
	require.NotEqual(t, int64(0), indexIDi2)

	// add checkpoint
	_, err = tk.Exec("CREATE DATABASE __TiDB_BR_Temporary_Log_Restore_Checkpoint_1")
	require.NoError(t, err)
	defer func() {
		_, err = tk.Exec("DROP DATABASE __TiDB_BR_Temporary_Log_Restore_Checkpoint_1")
		require.NoError(t, err)
	}()
	logCheckpointMetaManager, err := checkpoint.NewLogTableMetaManager(g, s.Mock.Domain, checkpoint.LogRestoreCheckpointDatabaseName, 1)
	require.NoError(t, err)
	defer logCheckpointMetaManager.Close()
	require.NoError(t, logCheckpointMetaManager.SaveCheckpointIngestIndexRepairSQLs(ctx, &checkpoint.CheckpointIngestIndexRepairSQLs{
		SQLs: []checkpoint.CheckpointIngestIndexRepairSQL{
			{
				// from checkpoint and old index (i1) id is found
				IndexID:    indexIDi1,
				SchemaName: pmodel.NewCIStr("test"),
				TableName:  pmodel.NewCIStr("repair_index_t1"),
				IndexName:  "i1",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i1", "id"},
			},
			{
				// from checkpoint and the index (i2) is repaired
				IndexID:    indexIDi2 + 99,
				SchemaName: pmodel.NewCIStr("test"),
				TableName:  pmodel.NewCIStr("repair_index_t1"),
				IndexName:  "i2",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i2", "a"},
			},
			{
				// from checkpoint and old index (i3) id is not found
				IndexID:    indexIDi2 + 100,
				SchemaName: pmodel.NewCIStr("test"),
				TableName:  pmodel.NewCIStr("repair_index_t1"),
				IndexName:  "i3",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i3", "b"},
			},
		},
	}))
	ingestRecorder := ingestrec.New()
	require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logCheckpointMetaManager, g))
	infoschema = s.Mock.InfoSchema()
	table2, err := infoschema.TableByName(ctx, pmodel.NewCIStr("test"), pmodel.NewCIStr("repair_index_t1"))
	require.NoError(t, err)
	tableInfo2 := table2.Meta()
	existsCount := 0
	for _, indexInfo2 := range tableInfo2.Indices {
		switch indexInfo2.Name.L {
		case "i1":
			require.Less(t, indexIDi2, indexInfo2.ID)
			existsCount++
		case "i2":
			require.Equal(t, indexIDi2, indexInfo2.ID)
			existsCount++
		case "i3":
			require.Less(t, indexIDi2, indexInfo2.ID)
			existsCount++
		}
	}
	require.Equal(t, 3, existsCount)
}

func TestRepairIngestIndexWithForeignKey(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec("create table test.parent (id int, index i2(id))")
	tk.MustExec("create table test.child (id int, pid int, index i1(pid), foreign key (pid) references test.parent (id) on delete cascade)")
	g := gluetidb.New()
	ctx := context.Background()
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, fakeSession{})
	client.SetUseCheckpoint()

	fakeJob := func(
		schemaName string,
		tableName string,
		tableID int64,
		indexID int64,
		indexName string,
		columnName string,
		args json.RawMessage,
	) *model.Job {
		return &model.Job{
			Version:    model.JobVersion1,
			SchemaName: schemaName,
			TableName:  tableName,
			TableID:    tableID,
			Type:       model.ActionAddIndex,
			State:      model.JobStateSynced,
			RowCount:   100,
			RawArgs:    args,
			ReorgMeta: &model.DDLReorgMeta{
				ReorgTp: model.ReorgTypeIngest,
			},
			BinlogInfo: &model.HistoryInfo{
				TableInfo: &model.TableInfo{
					Indices: []*model.IndexInfo{
						{
							ID:   indexID,
							Name: pmodel.NewCIStr(indexName),
							Columns: []*model.IndexColumn{{
								Name: pmodel.NewCIStr(columnName),
							}},
						},
					},
				},
			},
		}
	}
	stg, err := storage.NewLocalStorage(t.TempDir())
	require.NoError(t, err)
	logStorageMetaManager := checkpoint.NewLogStorageMetaManager(stg, nil, 123, "test", 1)

	{
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		ingestRecorder := ingestrec.New()
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "child", childTableInfo.ID, childTableIndexI1.ID, "i1", "pid",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", childTableIndexI1.ID)),
		), false))
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "parent", parentTableInfo.ID, parentTableIndexI2.ID, "i2", "id",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", parentTableIndexI2.ID)),
		), false))
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))
		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)

		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
		sqls, err := logStorageMetaManager.LoadCheckpointIngestIndexRepairSQLs(ctx)
		require.NoError(t, err)
		require.Len(t, sqls.FKSQLs, 1)
		sqls.FKSQLs[0].FKID = newChildTableInfo.ForeignKeys[0].ID
		if sqls.SQLs[0].TableName == childTableInfo.Name {
			sqls.SQLs[0].IndexID = newChildTableInfo.Indices[0].ID
			sqls.SQLs[1].IndexID = newParentTableInfo.Indices[0].ID
		} else {
			sqls.SQLs[0].IndexID = newParentTableInfo.Indices[0].ID
			sqls.SQLs[1].IndexID = newChildTableInfo.Indices[0].ID
		}
		err = logStorageMetaManager.SaveCheckpointIngestIndexRepairSQLs(ctx, sqls)
		require.NoError(t, err)
	}
	{
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		ingestRecorder := ingestrec.New()
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))
		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)
		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
	}
	{
		require.NoError(t, logStorageMetaManager.RemoveCheckpointData(ctx))
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-repair-ingest-index", `return(true)`))
		defer func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-repair-ingest-index"))
		}()
		ingestRecorder := ingestrec.New()
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "child", childTableInfo.ID, childTableIndexI1.ID, "i1", "pid",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", childTableIndexI1.ID)),
		), false))
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "parent", parentTableInfo.ID, parentTableIndexI2.ID, "i2", "id",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", parentTableIndexI2.ID)),
		), false))
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-repair-ingest-index"))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-create-ingest-index", `return(true)`))
		defer func() {
			failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-create-ingest-index")
		}()
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-before-create-ingest-index"))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-after-repair-ingest-index", `return(true)`))
		defer func() {
			failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-after-repair-ingest-index")
		}()
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/log_client/failed-after-repair-ingest-index"))
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g))

		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(pmodel.NewCIStr("test"), pmodel.NewCIStr("parent"))
		require.NoError(t, err)
		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
	}
}

type mockRawKVClient struct {
	rawkv.Client
	putCount     int
	errThreshold int
}

func (m *mockRawKVClient) BatchPut(ctx context.Context, keys, values [][]byte, options ...rawkv.RawOption) error {
	m.putCount += 1
	if m.errThreshold >= m.putCount {
		return errors.New("rpcClient is idle")
	}
	return nil
}

func TestPutRawKvWithRetry(t *testing.T) {
	tests := []struct {
		name         string
		errThreshold int
		cancelAfter  time.Duration
		wantErr      string
		wantPuts     int
	}{
		{
			name:         "success on first try",
			errThreshold: 0,
			wantPuts:     1,
		},
		{
			name:         "success on after failure",
			errThreshold: 2,
			wantPuts:     3,
		},
		{
			name:         "fails all retries",
			errThreshold: 5,
			wantErr:      "failed to put raw kv after retry",
			wantPuts:     5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockRawClient := &mockRawKVClient{
				errThreshold: tt.errThreshold,
			}
			client := rawclient.NewRawKVBatchClient(mockRawClient, 1)

			ctx := context.Background()
			if tt.cancelAfter > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.cancelAfter)
				defer cancel()
			}

			err := logclient.PutRawKvWithRetry(ctx, client, []byte("key"), []byte("value"), 1)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantPuts, mockRawClient.putCount)
		})
	}
}

// TestRebaseAutoIncrementIDForSepAutoIncTables is a regression test for
// https://github.com/pingcap/tidb/issues/69485: after PiTR log replay bumps the
// persisted auto-increment counter of an AUTO_ID_CACHE=1 table directly in TiKV,
// the autoid service's in-memory cache is stale and would hand out already-used
// IDs. RebaseAutoIncrementIDForSepAutoIncTables must sync the service back to the
// persisted value so the next allocation is persistedBase+1.
func TestRebaseAutoIncrementIDForSepAutoIncTables(t *testing.T) {
	ctx := context.Background()
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec("use test")
	tk.MustExec("create table t (id bigint primary key auto_increment, data bigint) auto_id_cache=1")
	// The first insert primes the autoid service's in-memory cache (a non-zero
	// base with a reserved range) exactly like a snapshot restore would.
	tk.MustExec("insert into t (data) values (0)")

	tbl, err := s.Mock.Domain.InfoSchema().TableByName(ctx, pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.True(t, tbl.Meta().SepAutoInc())
	dbID := tbl.Meta().DBID
	tableID := tbl.Meta().ID

	alloc := tbl.Allocators(nil).Get(autoid.AutoIncrementType)
	require.NotNil(t, alloc)

	// Simulate PiTR log replay writing a higher auto-increment counter straight
	// to TiKV, bypassing the autoid service. Choose a target well above the
	// service's reserved range so the in-memory cache is guaranteed to be stale.
	var target int64
	require.NoError(t, kv.RunInNewTxn(ctx, s.Mock.Storage, false, func(_ context.Context, txn kv.Transaction) error {
		acc := meta.NewMutator(txn).GetAutoIDAccessors(dbID, tableID).IncrementID(model.TableInfoVersion5)
		cur, err1 := acc.Get()
		if err1 != nil {
			return err1
		}
		target = cur + 1000000
		_, err1 = acc.Inc(target - cur)
		return err1
	}))

	// Before the fix: the service still allocates from its stale cache, not from
	// the persisted value, which is the bug that causes duplicate-key errors.
	staleNext, err := alloc.NextGlobalAutoID()
	require.NoError(t, err)
	require.Less(t, staleNext, target, "expected stale in-memory allocation before rebase")

	client := logclient.TEST_NewLogClient(123, 1, 2, 3, s.Mock.Domain, nil)
	// Routed restores write the counter under the table-level target schema ID
	// while the parent DBReplace only carries the source schema ID. The rebase
	// must read the counter from the same place, otherwise it silently skips and
	// the service keeps handing out already-restored IDs.
	schemasReplace := &stream.SchemasReplace{
		DbReplaceMap: map[stream.UpstreamID]*stream.DBReplace{
			dbID + 1000: {
				Name: "source_db",
				DbID: dbID + 1000,
				TableMap: map[stream.UpstreamID]*stream.TableReplace{
					tableID: {
						Name:         "t",
						TableID:      tableID,
						TargetDBName: "test",
						TargetDBID:   dbID,
					},
				},
			},
		},
	}
	// A failed repair must prevent PiTR from reporting success with the stale
	// allocator. Once the transient failure is gone, retrying can repair it.
	err = func() error {
		const fp = "github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn"
		require.NoError(t, failpoint.Enable(fp, `return("no_retry")`))
		defer func() { require.NoError(t, failpoint.Disable(fp)) }()
		return client.RebaseAutoIncrementIDForSepAutoIncTables(ctx, schemasReplace)
	}()
	require.ErrorContains(t, err, "mock commit error")
	require.NoError(t, client.RebaseAutoIncrementIDForSepAutoIncTables(ctx, schemasReplace))

	// After the fix: the service is synced to the persisted value, so the next
	// allocation is target+1 and no longer collides with restored rows.
	fixedNext, err := alloc.NextGlobalAutoID()
	require.NoError(t, err)
	require.Equal(t, target+1, fixedNext)
}

type mockLogStrategy struct {
	*logclient.LogSplitStrategy
	expectSplitCount int
}

func (m *mockLogStrategy) ShouldSplit() bool {
	return m.AccumulateCount == m.expectSplitCount
}

func TestLogSplitStrategy(t *testing.T) {
	ctx := context.Background()

	// Define rewrite rules for table ID transformations.
	rules := map[int64]*utils.RewriteRules{
		1: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(1),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(100),
				},
			},
		},
		2: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(2),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(200),
				},
			},
		},
	}

	// Define initial regions for the mock PD client.
	oriRegions := [][]byte{
		{},
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
	}

	// Set up a mock PD client with predefined regions.
	storesMap := make(map[uint64]*metapb.Store)
	storesMap[1] = &metapb.Store{Id: 1}
	mockPDCli := split.NewMockPDClientForSplit()
	mockPDCli.SetStores(storesMap)
	mockPDCli.SetRegions(oriRegions)

	// Create a split client with the mock PD client.
	client := split.NewClient(mockPDCli, nil, nil, 100, 4)

	// these files should skip accumulation
	smallFiles := make([]*backuppb.DataFileInfo, 0, 10)
	for j := 0; j < 20; j++ {
		smallFiles = append(smallFiles, fakeFile(1, 100, 1024*1024, 100))
	}

	// Define a mock iterator with sample data files.
	mockIter := iter.FromSlice(append(smallFiles, []*backuppb.DataFileInfo{
		fakeFile(1, 200, 2*units.MiB, 200),
		fakeFile(2, 100, 3*units.MiB, 300),
		fakeFile(3, 100, 10*units.MiB, 100000),
		fakeFile(1, 300, 3*units.MiB, 10),
		fakeFile(1, 400, 4*units.MiB, 10),
	}...))
	logIter := toLogDataFileInfoIter(mockIter)

	// Initialize a wrapper for the file restorer with a region splitter.
	wrapper := restore.PipelineRestorerWrapper[*logclient.LogDataFileInfo]{
		PipelineRegionsSplitter: split.NewPipelineRegionsSplitter(client, 4*units.MB, 400),
	}

	// Create a log split strategy with the given rewrite rules.
	strategy, err := logclient.NewLogSplitStrategy(ctx, false, nil, rules, func(u1, u2 uint64) {})
	require.NoError(t, err)

	// Set up a mock strategy to control split behavior.
	expectSplitCount := 2
	mockStrategy := &mockLogStrategy{
		LogSplitStrategy: strategy,
		// fakeFile(3, 100, 10*units.MiB, 100000) will skipped due to no rewrite rule found.
		expectSplitCount: expectSplitCount,
	}

	// Use the wrapper to apply the split strategy to the log iterator.
	helper := wrapper.WithSplit(ctx, logIter, mockStrategy)

	// Iterate over the log items and verify the split behavior.
	count := 0
	for i := helper.TryNext(ctx); !i.Finished; i = helper.TryNext(ctx) {
		require.NoError(t, i.Err)
		if count == len(smallFiles)+expectSplitCount {
			// Verify that no split occurs initially due to insufficient data.
			regions, err := mockPDCli.ScanRegions(ctx, []byte{}, []byte{}, 0)
			require.NoError(t, err)
			require.Len(t, regions, 3)
			require.Equal(t, []byte{}, regions[0].Meta.StartKey)
			require.Equal(t, codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)), regions[1].Meta.StartKey)
			require.Equal(t, codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)), regions[2].Meta.StartKey)
			require.Equal(t, codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)), regions[2].Meta.EndKey)
		}
		// iter.Filterout execute first
		count += 1
	}

	// iterate 20 small files + 4 valid files
	require.Equal(t, len(smallFiles)+4, count)

	// Verify that a split occurs on the second region due to excess data.
	regions, err := mockPDCli.ScanRegions(ctx, []byte{}, []byte{}, 0)
	require.NoError(t, err)
	require.Len(t, regions, 4)
	require.Equal(t, fakeRowKey(100, 400), kv.Key(regions[1].Meta.EndKey))
}

type mockCompactedStrategy struct {
	*logclient.CompactedFileSplitStrategy
	expectSplitCount int
}

func (m *mockCompactedStrategy) ShouldSplit() bool {
	return m.AccumulateCount%m.expectSplitCount == 0
}

func TestCompactedSplitStrategy(t *testing.T) {
	ctx := context.Background()

	rules := map[int64]*utils.RewriteRules{
		1: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(1),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(100),
				},
			},
		},
		2: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(2),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(200),
				},
			},
		},
	}

	oriRegions := [][]byte{
		{},
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
	}

	cases := []struct {
		MockSubcompationIter iter.TryNextor[logclient.SSTs]
		ExpectRegionEndKeys  [][]byte
	}{
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 48*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 100*units.MiB, 100000),
			}),
			// no split
			// table 1 has not accumlate enough 400 keys or 4MB
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(1, 100, 32*units.MiB, 10),
				fakeSubCompactionWithOneSst(2, 100, 48*units.MiB, 300),
			}),
			// split on table 1
			// table 1 has accumlate enough keys
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				[]byte(fakeRowKey(100, 200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 32*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 10*units.MiB, 100000),
				fakeSubCompactionWithOneSst(1, 300, 48*units.MiB, 13),
				fakeSubCompactionWithOneSst(1, 400, 64*units.MiB, 14),
				fakeSubCompactionWithOneSst(1, 100, 1*units.MiB, 15),
			}),
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				[]byte(fakeRowKey(100, 400)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
	}
	for _, ca := range cases {
		storesMap := make(map[uint64]*metapb.Store)
		storesMap[1] = &metapb.Store{Id: 1}
		mockPDCli := split.NewMockPDClientForSplit()
		mockPDCli.SetStores(storesMap)
		mockPDCli.SetRegions(oriRegions)

		client := split.NewClient(mockPDCli, nil, nil, 100, 4)
		wrapper := restore.PipelineRestorerWrapper[logclient.SSTs]{
			PipelineRegionsSplitter: split.NewPipelineRegionsSplitter(client, 4*units.MB, 400),
		}

		strategy := logclient.NewCompactedFileSplitStrategy(rules, nil, nil)
		mockStrategy := &mockCompactedStrategy{
			CompactedFileSplitStrategy: strategy,
			expectSplitCount:           3,
		}

		helper := wrapper.WithSplit(ctx, ca.MockSubcompationIter, mockStrategy)

		for i := helper.TryNext(ctx); !i.Finished; i = helper.TryNext(ctx) {
			require.NoError(t, i.Err)
		}

		regions, err := mockPDCli.ScanRegions(ctx, []byte{}, []byte{}, 0)
		require.NoError(t, err)
		require.Len(t, regions, len(ca.ExpectRegionEndKeys))
		for i, endKey := range ca.ExpectRegionEndKeys {
			require.Equal(t, endKey, regions[i].Meta.EndKey)
		}
	}
}

func TestCompactedSplitStrategyWithCheckpoint(t *testing.T) {
	ctx := context.Background()

	rules := map[int64]*utils.RewriteRules{
		1: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(1),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(100),
				},
			},
		},
		2: {
			Data: []*import_sstpb.RewriteRule{
				{
					OldKeyPrefix: tablecodec.GenTableRecordPrefix(2),
					NewKeyPrefix: tablecodec.GenTableRecordPrefix(200),
				},
			},
		},
	}

	oriRegions := [][]byte{
		{},
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
		codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
	}

	cases := []struct {
		MockSubcompationIter iter.TryNextor[logclient.SSTs]
		CheckpointSet        map[string]struct{}
		ProcessedKVCount     int
		ProcessedSize        int
		ExpectRegionEndKeys  [][]byte
	}{
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 48*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 100*units.MiB, 100000),
			}),
			map[string]struct{}{
				"1:100": {},
				"1:200": {},
			},
			300,
			48 * units.MiB,
			// no split, checkpoint files came in order
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(1, 100, 32*units.MiB, 10),
				fakeSubCompactionWithOneSst(2, 100, 48*units.MiB, 300),
			}),
			map[string]struct{}{
				"1:100": {},
			},
			110,
			48 * units.MiB,
			// no split, checkpoint files came in different order
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 32*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 10*units.MiB, 100000),
				fakeSubCompactionWithOneSst(1, 300, 48*units.MiB, 13),
				fakeSubCompactionWithOneSst(1, 400, 64*units.MiB, 14),
				fakeSubCompactionWithOneSst(1, 100, 1*units.MiB, 15),
			}),
			map[string]struct{}{
				"1:300": {},
				"1:400": {},
			},
			27,
			112 * units.MiB,
			// no split, the main file has skipped due to checkpoint.
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithOneSst(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 32*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 10*units.MiB, 100000),
				fakeSubCompactionWithOneSst(1, 300, 48*units.MiB, 13),
				fakeSubCompactionWithOneSst(1, 400, 64*units.MiB, 14),
				fakeSubCompactionWithOneSst(1, 100, 1*units.MiB, 15),
			}),
			map[string]struct{}{
				"1:100": {},
				"1:200": {},
			},
			315,
			49 * units.MiB,
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				[]byte(fakeRowKey(100, 400)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
		{
			iter.FromSlice([]logclient.SSTs{
				fakeSubCompactionWithOneSst(1, 100, 16*units.MiB, 100),
				fakeSubCompactionWithMultiSsts(1, 200, 32*units.MiB, 200),
				fakeSubCompactionWithOneSst(2, 100, 32*units.MiB, 300),
				fakeSubCompactionWithOneSst(3, 100, 10*units.MiB, 100000),
				fakeSubCompactionWithOneSst(1, 300, 48*units.MiB, 13),
				fakeSubCompactionWithOneSst(1, 400, 64*units.MiB, 14),
				fakeSubCompactionWithOneSst(1, 100, 1*units.MiB, 15),
			}),
			map[string]struct{}{
				"1:100": {},
				"1:200": {},
			},
			315,
			49 * units.MiB,
			[][]byte{
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(100)),
				[]byte(fakeRowKey(100, 300)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(200)),
				codec.EncodeBytes(nil, tablecodec.EncodeTablePrefix(402)),
			},
		},
	}
	for _, ca := range cases {
		storesMap := make(map[uint64]*metapb.Store)
		storesMap[1] = &metapb.Store{Id: 1}
		mockPDCli := split.NewMockPDClientForSplit()
		mockPDCli.SetStores(storesMap)
		mockPDCli.SetRegions(oriRegions)

		client := split.NewClient(mockPDCli, nil, nil, 100, 4)
		wrapper := restore.PipelineRestorerWrapper[logclient.SSTs]{
			PipelineRegionsSplitter: split.NewPipelineRegionsSplitter(client, 4*units.MB, 400),
		}
		totalSize := 0
		totalKvCount := 0

		strategy := logclient.NewCompactedFileSplitStrategy(rules, ca.CheckpointSet, func(u1, u2 uint64) {
			totalKvCount += int(u1)
			totalSize += int(u2)
		})
		mockStrategy := &mockCompactedStrategy{
			CompactedFileSplitStrategy: strategy,
			expectSplitCount:           3,
		}

		helper := wrapper.WithSplit(ctx, ca.MockSubcompationIter, mockStrategy)

		for i := helper.TryNext(ctx); !i.Finished; i = helper.TryNext(ctx) {
			require.NoError(t, i.Err)
		}

		regions, err := mockPDCli.ScanRegions(ctx, []byte{}, []byte{}, 0)
		require.NoError(t, err)
		require.Len(t, regions, len(ca.ExpectRegionEndKeys))
		for i, endKey := range ca.ExpectRegionEndKeys {
			require.Equal(t, endKey, regions[i].Meta.EndKey)
		}
		require.Equal(t, totalKvCount, ca.ProcessedKVCount)
		require.Equal(t, totalSize, ca.ProcessedSize)
	}
}

func fakeSubCompactionWithMultiSsts(tableID, rowID int64, length uint64, num uint64) logclient.SSTs {
	return &logclient.CompactedSSTs{&backuppb.LogFileSubcompaction{
		Meta: &backuppb.LogFileSubcompactionMeta{
			TableId: tableID,
		},
		SstOutputs: []*backuppb.File{
			{
				Name:     fmt.Sprintf("%d:%d", tableID, rowID),
				StartKey: fakeRowRawKey(tableID, rowID),
				EndKey:   fakeRowRawKey(tableID, rowID+1),
				Size_:    length,
				TotalKvs: num,
			},
			{
				Name:     fmt.Sprintf("%d:%d", tableID, rowID+1),
				StartKey: fakeRowRawKey(tableID, rowID+1),
				EndKey:   fakeRowRawKey(tableID, rowID+2),
				Size_:    length,
				TotalKvs: num,
			},
		},
	}}
}
func fakeSubCompactionWithOneSst(tableID, rowID int64, length uint64, num uint64) logclient.SSTs {
	return &logclient.CompactedSSTs{&backuppb.LogFileSubcompaction{
		Meta: &backuppb.LogFileSubcompactionMeta{
			TableId: tableID,
		},
		SstOutputs: []*backuppb.File{
			{
				Name:     fmt.Sprintf("%d:%d", tableID, rowID),
				StartKey: fakeRowRawKey(tableID, rowID),
				EndKey:   fakeRowRawKey(tableID, rowID+1),
				Size_:    length,
				TotalKvs: num,
			},
		},
	}}
}

func fakeFile(tableID, rowID int64, length uint64, num int64) *backuppb.DataFileInfo {
	return &backuppb.DataFileInfo{
		StartKey:        fakeRowKey(tableID, rowID),
		EndKey:          fakeRowKey(tableID, rowID+1),
		TableId:         tableID,
		Length:          length,
		NumberOfEntries: num,
	}
}

func fakeRowKey(tableID, rowID int64) kv.Key {
	return codec.EncodeBytes(nil, fakeRowRawKey(tableID, rowID))
}

func fakeRowRawKey(tableID, rowID int64) kv.Key {
	return tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(tableID), kv.IntHandle(rowID))
}

<<<<<<< HEAD
=======
type mockRawKVClient struct {
	rawkv.Client
	putCount     int
	errThreshold int
}

func (m *mockRawKVClient) BatchPut(ctx context.Context, keys, values [][]byte, options ...rawkv.RawOption) error {
	m.putCount += 1
	if m.errThreshold >= m.putCount {
		return errors.New("rpcClient is idle")
	}
	return nil
}

func TestPutRawKvWithRetry(t *testing.T) {
	tests := []struct {
		name         string
		errThreshold int
		cancelAfter  time.Duration
		wantErr      string
		wantPuts     int
	}{
		{
			name:         "success on first try",
			errThreshold: 0,
			wantPuts:     1,
		},
		{
			name:         "success on after failure",
			errThreshold: 2,
			wantPuts:     3,
		},
		{
			name:         "fails all retries",
			errThreshold: 5,
			wantErr:      "failed to put raw kv after retry",
			wantPuts:     5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockRawClient := &mockRawKVClient{
				errThreshold: tt.errThreshold,
			}
			client := rawclient.NewRawKVBatchClient(mockRawClient, 1)

			ctx := context.Background()
			if tt.cancelAfter > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.cancelAfter)
				defer cancel()
			}

			err := logclient.PutRawKvWithRetry(ctx, client, []byte("key"), []byte("value"), 1)

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantPuts, mockRawClient.putCount)
		})
	}
}

func TestRepairIngestIndex(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.Exec("CREATE TABLE test.repair_index_t1(id int, a int, b int, key i1(id), key i2(a));")
	g := gluetidb.New()
	ctx := context.Background()
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, fakeSession{})

	fakeJob := func(
		schemaName string,
		tableName string,
		tableID int64,
		indexID int64,
		indexName string,
		columnName string,
		args json.RawMessage,
	) *model.Job {
		return &model.Job{
			Version:    model.JobVersion1,
			SchemaName: schemaName,
			TableName:  tableName,
			TableID:    tableID,
			Type:       model.ActionAddIndex,
			State:      model.JobStateSynced,
			RowCount:   100,
			RawArgs:    args,
			ReorgMeta: &model.DDLReorgMeta{
				ReorgTp: model.ReorgTypeIngest,
			},
			BinlogInfo: &model.HistoryInfo{
				TableInfo: &model.TableInfo{
					Indices: []*model.IndexInfo{
						{
							ID:   indexID,
							Name: ast.NewCIStr(indexName),
							Columns: []*model.IndexColumn{{
								Name: ast.NewCIStr(columnName),
							}},
						},
					},
				},
			},
		}
	}

	{
		infoschema := s.Mock.InfoSchema()
		table, err := infoschema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_t1"))
		require.NoError(t, err)
		tableInfo := table.Meta()
		indexIDi1 := int64(0)
		indexIDi2 := int64(0)
		for _, indexInfo := range tableInfo.Indices {
			switch indexInfo.Name.L {
			case "i1":
				indexIDi1 = indexInfo.ID
			case "i2":
				indexIDi2 = indexInfo.ID
			}
		}
		require.NotEqual(t, int64(0), indexIDi1)
		require.NotEqual(t, int64(0), indexIDi2)
		ingestRecorder := ingestrec.New()
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "repair_index_t1", tableInfo.ID, indexIDi1, "i1", "id",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", indexIDi1)),
		), false))
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "repair_index_t1", tableInfo.ID, indexIDi2, "i2", "a",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", indexIDi2)),
		), false))
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, nil, g, nil))
		infoschema = s.Mock.InfoSchema()
		table2, err := infoschema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_t1"))
		require.NoError(t, err)
		tableInfo2 := table2.Meta()
		existsCount := 0
		for _, indexInfo2 := range tableInfo2.Indices {
			switch indexInfo2.Name.L {
			case "i1":
				require.Less(t, indexIDi1, indexInfo2.ID)
				existsCount++
			case "i2":
				require.Less(t, indexIDi2, indexInfo2.ID)
				existsCount++
			}
		}
		require.Equal(t, 2, existsCount)
	}
}

func TestRepairIngestIndexOutputAddIndexSQL(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec("CREATE TABLE test.repair_index_export_t(id int, a int, b int, key i1(id), unique key i2(a));")
	g := gluetidb.New()
	ctx := context.Background()
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, fakeSession{})
	client.SetUseCheckpoint()

	fakeJob := func(
		schemaName string,
		tableName string,
		tableID int64,
		indexID int64,
		indexName string,
		columnName string,
		args json.RawMessage,
	) *model.Job {
		return &model.Job{
			Version:    model.JobVersion1,
			SchemaName: schemaName,
			TableName:  tableName,
			TableID:    tableID,
			Type:       model.ActionAddIndex,
			State:      model.JobStateSynced,
			RowCount:   100,
			RawArgs:    args,
			ReorgMeta: &model.DDLReorgMeta{
				ReorgTp: model.ReorgTypeIngest,
			},
			BinlogInfo: &model.HistoryInfo{
				TableInfo: &model.TableInfo{
					Indices: []*model.IndexInfo{
						{
							ID:   indexID,
							Name: ast.NewCIStr(indexName),
							Columns: []*model.IndexColumn{{
								Name: ast.NewCIStr(columnName),
							}},
						},
					},
				},
			},
		}
	}

	infoSchema := s.Mock.InfoSchema()
	table, err := infoSchema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_export_t"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	var indexIDi1, indexIDi2 int64
	for _, indexInfo := range tableInfo.Indices {
		switch indexInfo.Name.L {
		case "i1":
			indexIDi1 = indexInfo.ID
		case "i2":
			indexIDi2 = indexInfo.ID
		}
	}
	require.NotZero(t, indexIDi1)
	require.NotZero(t, indexIDi2)

	ingestRecorder := ingestrec.New()
	require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
		"test", "repair_index_export_t", tableInfo.ID, indexIDi1, "i1", "id",
		json.RawMessage(fmt.Sprintf("[%d, false, [], false]", indexIDi1)),
	), false))
	require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
		"test", "repair_index_export_t", tableInfo.ID, indexIDi2, "i2", "a",
		json.RawMessage(fmt.Sprintf("[%d, false, [], false]", indexIDi2)),
	), false))

	checkpointStorage, err := objstore.NewLocalStorage(t.TempDir())
	require.NoError(t, err)
	logStorageMetaManager := checkpoint.NewLogStorageMetaManager(checkpointStorage, nil, 123, "test", 1)
	defer logStorageMetaManager.Close()
	sqlStorage, err := objstore.NewLocalStorage(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, sqlStorage))

	repairSQLs, err := logStorageMetaManager.LoadCheckpointIngestIndexRepairSQLs(ctx)
	require.NoError(t, err)
	require.Len(t, repairSQLs.SQLs, 2)

	infoSchema = s.Mock.InfoSchema()
	table, err = infoSchema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_export_t"))
	require.NoError(t, err)
	indexNames := make(map[string]struct{})
	for _, indexInfo := range table.Meta().Indices {
		indexNames[indexInfo.Name.L] = struct{}{}
	}
	require.NotContains(t, indexNames, "i1")
	require.NotContains(t, indexNames, "i2")

	data, err := sqlStorage.ReadFile(ctx, "add-index.sql")
	require.NoError(t, err)
	sqlText := string(data)
	require.NotContains(t, sqlText, "/*br:repair-index*/")
	drops := 0
	for _, row := range tk.MustQuery("SELECT job_meta FROM mysql.tidb_ddl_history").Rows() {
		var job model.Job
		require.NoError(t, job.Decode([]byte(row[0].(string))))
		if job.TableName == "repair_index_export_t" && job.Type == model.ActionDropIndex {
			require.NotContains(t, job.Query, "/*br:repair-index*/")
			drops++
		}
	}
	require.Equal(t, 2, drops)
	require.Contains(t, sqlText, "ALTER TABLE `test`.`repair_index_export_t` ADD INDEX `i1`(`id`) USING BTREE VISIBLE LOCAL;")
	require.Contains(t, sqlText, "ALTER TABLE `test`.`repair_index_export_t` ADD UNIQUE KEY `i2`(`a`) USING BTREE VISIBLE LOCAL;")
}

func TestRepairIngestIndexFromCheckpoint(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.Exec("CREATE TABLE test.repair_index_t1(id int, a int, b int, key i1(id), key i2(a));")
	g := gluetidb.New()
	ctx := context.Background()
	se, err := g.CreateSession(s.Mock.Storage)
	require.NoError(t, err)
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, se)
	client.SetUseCheckpoint()

	infoschema := s.Mock.InfoSchema()
	table, err := infoschema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_t1"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	indexIDi1 := int64(0)
	indexIDi2 := int64(0)
	for _, indexInfo := range tableInfo.Indices {
		switch indexInfo.Name.L {
		case "i1":
			indexIDi1 = indexInfo.ID
		case "i2":
			indexIDi2 = indexInfo.ID
		}
	}
	require.NotEqual(t, int64(0), indexIDi1)
	require.NotEqual(t, int64(0), indexIDi2)

	// add checkpoint
	_, err = tk.Exec("CREATE DATABASE __TiDB_BR_Temporary_Log_Restore_Checkpoint_1")
	require.NoError(t, err)
	defer func() {
		_, err = tk.Exec("DROP DATABASE __TiDB_BR_Temporary_Log_Restore_Checkpoint_1")
		require.NoError(t, err)
	}()
	logCheckpointMetaManager, err := checkpoint.NewLogTableMetaManager(g, s.Mock.Domain, checkpoint.LogRestoreCheckpointDatabaseName, 1)
	require.NoError(t, err)
	defer logCheckpointMetaManager.Close()
	require.NoError(t, logCheckpointMetaManager.SaveCheckpointIngestIndexRepairSQLs(ctx, &checkpoint.CheckpointIngestIndexRepairSQLs{
		SQLs: []checkpoint.CheckpointIngestIndexRepairSQL{
			{
				// from checkpoint and old index (i1) id is found
				IndexID:    indexIDi1,
				SchemaName: ast.NewCIStr("test"),
				TableName:  ast.NewCIStr("repair_index_t1"),
				IndexName:  "i1",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i1", "id"},
			},
			{
				// from checkpoint and the index (i2) is repaired
				IndexID:    indexIDi2 + 99,
				SchemaName: ast.NewCIStr("test"),
				TableName:  ast.NewCIStr("repair_index_t1"),
				IndexName:  "i2",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i2", "a"},
			},
			{
				// from checkpoint and old index (i3) id is not found
				IndexID:    indexIDi2 + 100,
				SchemaName: ast.NewCIStr("test"),
				TableName:  ast.NewCIStr("repair_index_t1"),
				IndexName:  "i3",
				AddSQL:     "ALTER TABLE %n.%n ADD INDEX %n(%n) USING BTREE VISIBLE",
				AddArgs:    []any{"test", "repair_index_t1", "i3", "b"},
			},
		},
	}))
	ingestRecorder := ingestrec.New()
	require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logCheckpointMetaManager, g, nil))
	infoschema = s.Mock.InfoSchema()
	table2, err := infoschema.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("repair_index_t1"))
	require.NoError(t, err)
	tableInfo2 := table2.Meta()
	existsCount := 0
	for _, indexInfo2 := range tableInfo2.Indices {
		switch indexInfo2.Name.L {
		case "i1":
			require.Less(t, indexIDi2, indexInfo2.ID)
			existsCount++
		case "i2":
			require.Equal(t, indexIDi2, indexInfo2.ID)
			existsCount++
		case "i3":
			require.Less(t, indexIDi2, indexInfo2.ID)
			existsCount++
		}
	}
	require.Equal(t, 3, existsCount)
}

func TestRepairIngestIndexWithForeignKey(t *testing.T) {
	s := utiltest.CreateRestoreSchemaSuite(t)
	tk := testkit.NewTestKit(t, s.Mock.Storage)
	tk.MustExec("create table test.parent (id int, index i2(id))")
	tk.MustExec("create table test.child (id int, pid int, index i1(pid), foreign key (pid) references test.parent (id) on delete cascade)")
	g := gluetidb.New()
	ctx := context.Background()
	client := logclient.TEST_NewLogClient(123, 1, 2, 1, s.Mock.Domain, fakeSession{})
	client.SetUseCheckpoint()

	fakeJob := func(
		schemaName string,
		tableName string,
		tableID int64,
		indexID int64,
		indexName string,
		columnName string,
		args json.RawMessage,
	) *model.Job {
		return &model.Job{
			Version:    model.JobVersion1,
			SchemaName: schemaName,
			TableName:  tableName,
			TableID:    tableID,
			Type:       model.ActionAddIndex,
			State:      model.JobStateSynced,
			RowCount:   100,
			RawArgs:    args,
			ReorgMeta: &model.DDLReorgMeta{
				ReorgTp: model.ReorgTypeIngest,
			},
			BinlogInfo: &model.HistoryInfo{
				TableInfo: &model.TableInfo{
					Indices: []*model.IndexInfo{
						{
							ID:   indexID,
							Name: ast.NewCIStr(indexName),
							Columns: []*model.IndexColumn{{
								Name: ast.NewCIStr(columnName),
							}},
						},
					},
				},
			},
		}
	}
	stg, err := objstore.NewLocalStorage(t.TempDir())
	require.NoError(t, err)
	logStorageMetaManager := checkpoint.NewLogStorageMetaManager(stg, nil, 123, "test", 1)

	{
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		ingestRecorder := ingestrec.New()
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "child", childTableInfo.ID, childTableIndexI1.ID, "i1", "pid",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", childTableIndexI1.ID)),
		), false))
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "parent", parentTableInfo.ID, parentTableIndexI2.ID, "i2", "id",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", parentTableIndexI2.ID)),
		), false))
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))
		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)

		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
		sqls, err := logStorageMetaManager.LoadCheckpointIngestIndexRepairSQLs(ctx)
		require.NoError(t, err)
		require.Len(t, sqls.FKSQLs, 1)
		sqls.FKSQLs[0].FKID = newChildTableInfo.ForeignKeys[0].ID
		if sqls.SQLs[0].TableName == childTableInfo.Name {
			sqls.SQLs[0].IndexID = newChildTableInfo.Indices[0].ID
			sqls.SQLs[1].IndexID = newParentTableInfo.Indices[0].ID
		} else {
			sqls.SQLs[0].IndexID = newParentTableInfo.Indices[0].ID
			sqls.SQLs[1].IndexID = newChildTableInfo.Indices[0].ID
		}
		err = logStorageMetaManager.SaveCheckpointIngestIndexRepairSQLs(ctx, sqls)
		require.NoError(t, err)
	}
	{
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		ingestRecorder := ingestrec.New()
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))
		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)
		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
	}
	{
		require.NoError(t, logStorageMetaManager.RemoveCheckpointData(ctx))
		infoSchema := s.Mock.InfoSchema()
		childTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		parentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)
		childTableIndexI1 := childTableInfo.Indices[0]
		parentTableIndexI2 := parentTableInfo.Indices[0]

		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-repair-ingest-index", `return(true)`))
		defer func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-repair-ingest-index"))
		}()
		ingestRecorder := ingestrec.New()
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "child", childTableInfo.ID, childTableIndexI1.ID, "i1", "pid",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", childTableIndexI1.ID)),
		), false))
		require.NoError(t, ingestRecorder.TryAddJob(fakeJob(
			"test", "parent", parentTableInfo.ID, parentTableIndexI2.ID, "i2", "id",
			json.RawMessage(fmt.Sprintf("[%d, false, [], false]", parentTableIndexI2.ID)),
		), false))
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-repair-ingest-index"))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-create-ingest-index", `return(true)`))
		defer func() {
			failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-create-ingest-index")
		}()
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-create-ingest-index"))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-after-repair-ingest-index", `return(true)`))
		defer func() {
			failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-after-repair-ingest-index")
		}()
		require.Error(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-after-repair-ingest-index"))
		require.NoError(t, client.RepairIngestIndex(ctx, ingestRecorder, logStorageMetaManager, g, nil))

		infoSchema = s.Mock.InfoSchema()
		newChildTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("child"))
		require.NoError(t, err)
		newParentTableInfo, err := infoSchema.TableInfoByName(ast.NewCIStr("test"), ast.NewCIStr("parent"))
		require.NoError(t, err)
		require.Equal(t, parentTableIndexI2.Name, newParentTableInfo.Indices[0].Name)
		require.NotEqual(t, parentTableIndexI2.ID, newParentTableInfo.Indices[0].ID)
		require.Equal(t, childTableIndexI1.Name, newChildTableInfo.Indices[0].Name)
		require.NotEqual(t, childTableIndexI1.ID, newChildTableInfo.Indices[0].ID)
		require.Equal(t, childTableInfo.ForeignKeys[0].Name, newChildTableInfo.ForeignKeys[0].Name)
		require.NotEqual(t, childTableInfo.ForeignKeys[0].ID, newChildTableInfo.ForeignKeys[0].ID)
	}

	// TiCDC reads the original query from the finished job, including after
	// a checkpoint retry. Check the marker at that boundary.
	seen := make(map[model.ActionType]bool)
	for _, row := range tk.MustQuery("SELECT job_meta FROM mysql.tidb_ddl_history").Rows() {
		var job model.Job
		require.NoError(t, job.Decode([]byte(row[0].(string))))
		if job.SchemaName != "test" || (job.TableName != "child" && job.TableName != "parent") {
			continue
		}
		switch job.Type {
		case model.ActionDropIndex, model.ActionAddIndex, model.ActionDropForeignKey, model.ActionAddForeignKey:
			require.True(t, strings.HasPrefix(job.Query, "/*br:repair-index*/ ALTER TABLE "), job.Query)
			seen[job.Type] = true
		}
	}
	require.Len(t, seen, 4)
}

>>>>>>> 9fcb9b887d2 (br: mark automatic index and foreign key repair DDL for TiCDC (#74941))
type mockBatchProcessor struct {
	processFunc func(
		ctx context.Context,
		files []*backuppb.DataFileInfo,
		entries []*logclient.KvEntryWithTS,
		filterTS uint64,
		cf string,
	) ([]*logclient.KvEntryWithTS, error)
}

func (m *mockBatchProcessor) ProcessBatch(
	ctx context.Context,
	files []*backuppb.DataFileInfo,
	entries []*logclient.KvEntryWithTS,
	filterTS uint64,
	cf string,
) ([]*logclient.KvEntryWithTS, error) {
	return m.processFunc(ctx, files, entries, filterTS, cf)
}

func TestGetLockedMigrationsReleasesReadLockOnLoadError(t *testing.T) {
	ctx := context.Background()
	stg, err := storage.NewLocalStorage(t.TempDir())
	require.NoError(t, err)

	// Inject a malformed migration file so ext.Load()'s migIdOf parser fails.
	// migIdOf takes the first 8 chars of the filename as an integer; "badfile."
	// is not parseable, so Load() returns an error and exercises the error path
	// in GetLockedMigrations.
	require.NoError(t, stg.WriteFile(ctx, "v1/migrations/badfile.mgrt", []byte("garbage")))

	client := logclient.TEST_NewLogClientWithStorage(stg)
	_, err = client.GetLockedMigrations(ctx)
	require.Error(t, err, "expected Load() to fail on malformed migration file")

	var lingering []string
	require.NoError(t, stg.WalkDir(ctx, &storage.WalkOption{
		SubDir:    "v1",
		ObjPrefix: "LOCK",
	}, func(p string, _ int64) error {
		lingering = append(lingering, p)
		return nil
	}))
	require.Emptyf(t, lingering, "readLock was not released after Load error; lingering files: %v", lingering)
}
