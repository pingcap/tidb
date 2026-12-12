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
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestGenerateAndSendJobReleasesDataOnScanError(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")
	scanErr := errors.New("scan regions failed")
	oldJobs := fakeRegionJobs
	t.Cleanup(func() { fakeRegionJobs = oldJobs })
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "z"}: {err: scanErr},
	}
	data := &refCountIngestData{}
	engine := &mockEngineWithData{
		data:   data,
		ranges: []engineapi.Range{{Start: []byte("a"), End: []byte("z")}},
	}
	producer := regionJobProducer{concurrency: 1}
	out := make(chan *regionJob, 1)
	var jobWg sync.WaitGroup

	err := producer.generateAndSend(context.Background(), engine, 1, 1, out, &jobWg)

	require.ErrorIs(t, err, scanErr)
	require.Empty(t, out)
	require.Zero(t, data.GetRefCount())
	require.True(t, data.IsCleaned(), "the producer must release a batch even when scanning creates no jobs")
	jobWg.Wait()
}

func TestRegionJobProducerReleasesEmptyBatchBeforeLoaderReturns(t *testing.T) {
	data := &releaseSignalIngestData{
		refCountIngestData: &refCountIngestData{},
		released:           make(chan struct{}),
	}
	engine := &waitForBatchReleaseEngine{
		mockEngineWithData: &mockEngineWithData{
			data:   data,
			ranges: []engineapi.Range{{Start: []byte("a"), End: []byte("z")}},
		},
		released: data.released,
	}
	producer := regionJobProducer{concurrency: 1}
	out := make(chan *regionJob, 1)
	var jobWg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := producer.generateAndSend(ctx, engine, 1, 1, out, &jobWg)

	require.NoError(t, err)
	require.Empty(t, out)
	require.Zero(t, data.GetRefCount())
	require.True(t, data.IsCleaned())
	jobWg.Wait()
}

func TestRegionJobProducerReleasesDataOnScanPanic(t *testing.T) {
	data := &panicScanIngestData{refCountIngestData: &refCountIngestData{}}
	engine := &mockEngineWithData{
		data:   data,
		ranges: []engineapi.Range{{Start: []byte("a"), End: []byte("z")}},
	}
	producer := regionJobProducer{concurrency: 1}
	out := make(chan *regionJob, 1)
	var jobWg sync.WaitGroup

	err := producer.generateAndSend(context.Background(), engine, 1, 1, out, &jobWg)

	require.ErrorContains(t, err, "scan panic")
	require.Empty(t, out)
	require.Zero(t, data.GetRefCount())
	require.True(t, data.IsCleaned())
	jobWg.Wait()
}

type releaseSignalIngestData struct {
	*refCountIngestData
	released chan struct{}
}

func (d *releaseSignalIngestData) DecRef() {
	d.refCountIngestData.DecRef()
	if d.IsCleaned() {
		close(d.released)
	}
}

type waitForBatchReleaseEngine struct {
	*mockEngineWithData
	released <-chan struct{}
}

func (e *waitForBatchReleaseEngine) LoadIngestData(ctx context.Context, out chan<- engineapi.DataAndRanges) error {
	if err := e.mockEngineWithData.LoadIngestData(ctx, out); err != nil {
		return err
	}
	// Global-sort loaders may need a completed batch's memory before continuing.
	select {
	case <-e.released:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type panicScanIngestData struct {
	*refCountIngestData
}

func (*panicScanIngestData) GetFirstAndLastKey(_, _ []byte) ([]byte, []byte, error) {
	panic("scan panic")
}
