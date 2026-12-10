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

package ingestctrl

import (
	"context"

	"github.com/pingcap/errors"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
)

// objStoreBackend writes and ingests region jobs into object storage.
type objStoreBackend struct {
	ingestCli      ingestcli.Client
	writeBatchSize int64
	bufPool        *membuf.Pool
	collector      execute.Collector
}

var _ regionJobBackend = (*objStoreBackend)(nil)

func (*objStoreBackend) preRunJob(_ context.Context, _ *regionJob) error {
	// cloud engine use cloud storage, such as S3, to hold data, it's assumed to
	// have unlimited available space, so no need to check disk fullness.
	return nil
}

// we don't need to limit write speed as we write to tikv-worker.
func (w *objStoreBackend) write(ctx context.Context, job *regionJob) (*tikvWriteResult, error) {
	firstKey, _, err := job.ingestData.GetFirstAndLastKey(job.keyRange.Start, job.keyRange.End)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if firstKey == nil {
		return &tikvWriteResult{emptyJob: true}, nil
	}

	writeCli, err := w.ingestCli.WriteClient(ctx, job.ingestData.GetTS())
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer writeCli.Close()
	dataCommitTS := job.ingestData.GetTS()
	if err := validateIngestCommitTS(dataCommitTS); err != nil {
		return nil, err
	}

	pairs := make([]*sst.Pair, 0, defaultKVBatchCount)
	size := int64(0)
	totalCount := int64(0)
	totalSize := int64(0)

	iter := job.ingestData.NewIter(ctx, job.keyRange.Start, job.keyRange.End, w.bufPool)
	//nolint: errcheck
	defer iter.Close()

	flushKVs := func() error {
		in := &ingestcli.WriteRequest{
			Pairs: pairs,
		}
		if err := writeCli.Write(in); err != nil {
			return errors.Trace(err)
		}

		if w.collector != nil {
			w.collector.Processed(size, int64(len(pairs)))
		}

		totalCount += int64(len(pairs))
		totalSize += size
		size = 0
		pairs = pairs[:0]
		iter.ReleaseBuf()
		return nil
	}

	for iter.First(); iter.Valid(); iter.Next() {
		k, v := iter.Key(), iter.Value()
		pairs = append(pairs, &sst.Pair{
			Key:   k,
			Value: v,
		})
		size += int64(len(k) + len(v))

		if size >= w.writeBatchSize {
			if err := flushKVs(); err != nil {
				return nil, errors.Trace(err)
			}
		}
	}

	if iter.Error() != nil {
		return nil, errors.Trace(iter.Error())
	}

	if len(pairs) > 0 {
		if err := flushKVs(); err != nil {
			return nil, errors.Trace(err)
		}
	}

	resp, err := writeCli.Recv()
	if err != nil {
		return nil, errors.Trace(err)
	}

	return &tikvWriteResult{
		count:            totalCount,
		totalBytes:       totalSize,
		nextGenWriteResp: resp,
	}, nil
}

func (w *objStoreBackend) ingest(ctx context.Context, job *regionJob) error {
	in := &ingestcli.IngestRequest{
		Region:    job.region,
		WriteResp: job.writeResult.nextGenWriteResp,
	}
	err := w.ingestCli.Ingest(ctx, in)
	if err != nil {
		return err
	}
	return nil
}
