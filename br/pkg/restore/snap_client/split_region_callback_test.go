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

package snapclient

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/br/pkg/checkpoint"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/br/pkg/glue"
	"github.com/pingcap/tidb/br/pkg/metautil"
	"github.com/pingcap/tidb/br/pkg/restore"
	restoreutils "github.com/pingcap/tidb/br/pkg/restore/utils"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/pd/client/pkg/circuitbreaker"
)

type splitCallbackTestGlue struct{ glue.Glue }

func (splitCallbackTestGlue) StartProgress(context.Context, string, int64, bool) glue.Progress {
	return splitCallbackTestProgress{}
}

type splitCallbackTestProgress struct{ glue.Progress }

func (splitCallbackTestProgress) Close() {}
func (splitCallbackTestProgress) Inc()   {}

type splitCallbackTestRestorer struct {
	restore.SstRestorer
	started bool
	err     error
	files   []*backuppb.File
}

func (r *splitCallbackTestRestorer) GoRestore(_ func(int64), batches ...restore.BatchBackupFileSet) error {
	r.started = true
	for _, batch := range batches {
		for _, files := range batch {
			r.files = append(r.files, files.SSTFiles...)
		}
	}
	return nil
}

func (r *splitCallbackTestRestorer) WaitUntilFinish() error {
	return r.err
}

func TestRestoreTablesSplitRegionCallback(t *testing.T) {
	client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer client.Close()
	defer pdClient.Close()

	oldTable, newTable := &model.TableInfo{ID: 100}, &model.TableInfo{ID: 200}
	row := func(tableID int64, handle kv.IntHandle) []byte {
		return tablecodec.EncodeRowKeyWithHandle(tableID, handle)
	}
	checkpointFile := &backuppb.File{
		Name: "1_1_1_100_1_write.sst", Cf: "write", TotalKvs: 1, TotalBytes: 1,
		StartKey: row(oldTable.ID, 1), EndKey: row(oldTable.ID, 2),
	}
	remainingFile := &backuppb.File{
		Name: "1_2_1_100_1_write.sst", Cf: "write", TotalKvs: 1, TotalBytes: 1,
		StartKey: row(oldTable.ID, 2), EndKey: row(oldTable.ID, 3),
	}
	rules := restoreutils.GetRewriteRules(newTable, oldTable, 0, true)
	// The task prepends the target keyspace to each downstream rewrite rule.
	rules.NewKeyspace = []byte{'x', 0, 0, 27}
	for _, rule := range rules.Data {
		rule.NewKeyPrefix = append(bytes.Clone(rules.NewKeyspace), rule.NewKeyPrefix...)
	}
	wantKeys := [][]byte{
		append(bytes.Clone(rules.NewKeyspace), row(newTable.ID, 2)...),
		append(bytes.Clone(rules.NewKeyspace), row(newTable.ID, 3)...),
	}
	// The earlier attempt already split at these keys. Avoid a TiKV split RPC.
	testutils.BootstrapWithMultiRegions(cluster, wantKeys...)

	ctx := circuitbreaker.WithCircuitBreaker(context.Background(), circuitbreaker.NewCircuitBreaker("split-callback-test", circuitbreaker.Settings{}))
	for _, test := range []struct {
		name          string
		completed     map[string]struct{}
		wantFiles     []*backuppb.File
		wantIngestErr error
	}{
		{
			name:      "partial-checkpoint",
			completed: map[string]struct{}{"1_1_1_100_1": {}},
			wantFiles: []*backuppb.File{remainingFile},
		},
		{
			name:      "complete-checkpoint",
			completed: map[string]struct{}{"1_1_1_100_1": {}, "1_2_1_100_1": {}},
		},
		{
			name:          "ingest-error",
			completed:     map[string]struct{}{"1_1_1_100_1": {}},
			wantFiles:     []*backuppb.File{remainingFile},
			wantIngestErr: errors.New("ingestion failed"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			restorer := &splitCallbackTestRestorer{err: test.wantIngestErr}
			rc := &SnapClient{pdClient: pdClient, restorer: restorer}
			calls := 0
			err := rc.RestoreTables(ctx, RestoreTablesContext{
				Glue:           splitCallbackTestGlue{},
				SplitSizeBytes: 1,
				SplitKeyCount:  1,
				CreatedTables: []*restoreutils.CreatedTable{{
					Table:       newTable,
					RewriteRule: rules,
					OldTable: &metautil.Table{
						Info:             oldTable,
						FilesOfPhysicals: map[int64][]*backuppb.File{oldTable.ID: {checkpointFile, remainingFile}},
					},
				}},
				CheckpointSetWithTableID: map[int64]map[string]struct{}{newTable.ID: test.completed},
				InvalidateSplitRegions: func(_ context.Context, keys [][]byte) {
					require.False(t, restorer.started, "invalidate before starting ingestion")
					require.Equal(t, wantKeys, keys)
					calls++
				},
			})
			require.Equal(t, test.wantFiles, restorer.files)
			require.Equal(t, 1, calls)
			if test.wantIngestErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, test.wantIngestErr)
			}
		})
	}
}

type checkpointChecksumTestClient struct {
	kv.Client
	mu       sync.Mutex
	requests []*kv.Request
	payload  []byte
}

func (c *checkpointChecksumTestClient) Send(_ context.Context, req *kv.Request, _ any, _ *kv.ClientSendOption) kv.Response {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, req)
	return &checkpointChecksumTestResponse{payload: c.payload}
}

type checkpointChecksumTestResponse struct {
	payload []byte
}

func (r *checkpointChecksumTestResponse) Next(context.Context) (kv.ResultSubset, error) {
	if r.payload == nil {
		return nil, nil
	}
	result := checkpointChecksumTestSubset{data: r.payload}
	r.payload = nil
	return result, nil
}

func (*checkpointChecksumTestResponse) Close() error { return nil }

type checkpointChecksumTestSubset struct {
	kv.ResultSubset
	data []byte
}

func (r checkpointChecksumTestSubset) GetData() []byte { return r.data }

func TestRestorePipelineCheckpointChecksum(t *testing.T) {
	client, _, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer client.Close()
	defer pdClient.Close()

	createTable := func(name string, id int64, crc uint64) *restoreutils.CreatedTable {
		oldTable := &model.TableInfo{ID: id - 100, Name: ast.NewCIStr(name)}
		newTable := &model.TableInfo{ID: id, Name: oldTable.Name}
		return &restoreutils.CreatedTable{
			Table:       newTable,
			RewriteRule: restoreutils.GetRewriteRules(newTable, oldTable, 0, true),
			OldTable: &metautil.Table{
				DB:   &model.DBInfo{Name: ast.NewCIStr("test")},
				Info: oldTable,
				FilesOfPhysicals: map[int64][]*backuppb.File{
					oldTable.ID: {{Crc64Xor: crc, TotalKvs: 2, TotalBytes: 80}},
				},
			},
		}
	}
	completed := createTable("completed", 200, 7)
	pending := createTable("pending", 201, 11)
	response := &tipb.ChecksumResponse{Checksum: 11, TotalKvs: 2, TotalBytes: 80}
	payload, err := response.Marshal()
	require.NoError(t, err)

	item := &checkpoint.ChecksumItem{TableID: completed.Table.ID, Crc64xor: 7, TotalKvs: 2, TotalBytes: 80}
	rc := &SnapClient{
		pdClient:           pdClient,
		checkpointChecksum: map[int64]*checkpoint.ChecksumItem{completed.Table.ID: item},
	}
	kvClient := &checkpointChecksumTestClient{payload: payload}
	pipeline := PipelineContext{Checksum: true, ChecksumConcurrency: 1, KvClient: kvClient, Glue: splitCallbackTestGlue{}}

	ctx := context.Background()
	require.NoError(t, rc.RestorePipeline(ctx, pipeline, []*restoreutils.CreatedTable{completed, pending}))
	require.Len(t, kvClient.requests, 1, "only the table without a checkpoint checksum should scan")
	request := kvClient.requests[0]
	require.EqualValues(t, kv.ReqTypeChecksum, request.Tp)
	ranges := request.KeyRanges.FirstPartitionRange()
	require.NotEmpty(t, ranges)
	require.Equal(t, pending.Table.ID, tablecodec.DecodeTableID(ranges[0].StartKey))

	t.Run("checksum-mismatch", func(t *testing.T) {
		item.Crc64xor++
		err := rc.RestorePipeline(ctx, pipeline, []*restoreutils.CreatedTable{completed})
		require.True(t, berrors.ErrRestoreChecksumMismatch.Equal(err), "expected checksum mismatch, got %v", err)
		require.Len(t, kvClient.requests, 1, "an invalid checkpoint checksum should fail without rescanning")
	})
}
