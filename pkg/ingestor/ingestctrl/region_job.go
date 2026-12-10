// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ingestctrl

import (
	"bytes"
	goerrors "errors"
	"sync"
	"time"

	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/intest"
	"go.uber.org/zap"
)

type jobStageTp string

/*
	          +
	          v
	   +------+------+
	+->+regionScanned+<------+
	|  +------+------+       |
	|         |              |
	|         |              |
	|         v              |
	|      +--+--+     +-----+----+
	|      |wrote+---->+needRescan|
	|      +--+--+     +-----+----+
	|         |              ^
	|         |              |
	|         v              |
	|     +---+----+         |
	+-----+ingested+---------+
	      +---+----+
	          |
	          v

above diagram shows the state transition of a region job, here are some special
cases:
  - regionScanned can directly jump to ingested if the keyRange has no data
  - regionScanned goes to needRescan if the region has no leader or a retryable
    write error requires refreshing the region; RequestTooNew retries from regionScanned
  - if a job only partially writes the data, after it becomes ingested, it will
    update its keyRange and transits to regionScanned to continue the remaining
    data
  - needRescan may output multiple regionScanned jobs when the old region is split
*/
const (
	regionScanned jobStageTp = "regionScanned"
	wrote         jobStageTp = "wrote"
	ingested      jobStageTp = "ingested"
	needRescan    jobStageTp = "needRescan"
)

func (j jobStageTp) String() string {
	return string(j)
}

// regionJob is dedicated to import the data in [keyRange.start, keyRange.end)
// to a region. The keyRange may be changed when processing because of writing
// partial data to TiKV or region split.
type regionJob struct {
	keyRange engineapi.Range
	// TODO: check the keyRange so that it's always included in region
	region *split.RegionInfo
	// stage is advanced by the transition methods below.
	stage jobStageTp
	// writeResult survives ingest retries and rescans, and is cleared before rewriting.
	writeResult *tikvWriteResult

	ingestData      engineapi.IngestData
	regionSplitSize int64
	regionSplitKeys int64
	metrics         *metric.Common

	retryCount       int
	waitUntil        time.Time
	lastRetryableErr error

	// injected is used in test to set the behaviour
	injected []injectedBehaviour
}

// RecoverArgs implements workerpool.TaskMayPanic interface.
func (*regionJob) RecoverArgs() (metricsLabel string, funcInfo string, err error) {
	return "regionJob", "regionJob", nil
}

type tikvWriteResult struct {
	// means there is no data inside this job
	emptyJob          bool
	count             int64
	totalBytes        int64
	remainingStartKey []byte

	// below fields are for OP generation store engine.
	// this field might be modified in-place to remove SSTs that are ingested successfully.
	sstMeta []*sst.SSTMeta

	// below fields are for cloud generation store engine.
	// the filename of the written sst file by tikv-worker.
	nextGenWriteResp *ingestcli.WriteResponse
}

type injectedBehaviour struct {
	write  injectedWriteBehaviour
	ingest injectedIngestBehaviour
}

type injectedWriteBehaviour struct {
	result *tikvWriteResult
	err    error
}

type injectedIngestBehaviour struct {
	err error
}

func newRegionJob(
	region *split.RegionInfo,
	data engineapi.IngestData,
	jobStart []byte,
	jobEnd []byte,
	regionSplitSize int64,
	regionSplitKeys int64,
	metrics *metric.Common,
) *regionJob {
	log.L().Debug("new region job",
		zap.Binary("jobStart", jobStart),
		zap.Binary("jobEnd", jobEnd),
		zap.Uint64("id", region.Region.GetId()),
		zap.Stringer("epoch", region.Region.GetRegionEpoch()),
		zap.Binary("regionStart", region.Region.GetStartKey()),
		zap.Binary("regionEnd", region.Region.GetEndKey()),
		zap.Reflect("peers", region.Region.GetPeers()))
	return &regionJob{
		keyRange:        engineapi.Range{Start: jobStart, End: jobEnd},
		region:          region,
		stage:           regionScanned,
		ingestData:      data,
		regionSplitSize: regionSplitSize,
		regionSplitKeys: regionSplitKeys,
		metrics:         metrics,
	}
}

// newRegionJobs creates a list of regionJob from the given regions and job
// ranges.
//
// pre-condition:
// - sortedRegions must be non-empty, sorted and continuous
// - sortedJobRanges must be non-empty, sorted and continuous
// - sortedRegions can cover sortedJobRanges
func newRegionJobs(
	sortedRegions []*split.RegionInfo,
	data engineapi.IngestData,
	sortedJobRanges []engineapi.Range,
	regionSplitSize int64,
	regionSplitKeys int64,
	metrics *metric.Common,
) []*regionJob {
	var (
		lenRegions   = len(sortedRegions)
		lenJobRanges = len(sortedJobRanges)
		ret          = make([]*regionJob, 0, max(lenRegions, lenJobRanges)*2)

		curRegionIdx   = 0
		curRegion      = sortedRegions[curRegionIdx].Region
		curRegionStart []byte
		curRegionEnd   []byte
	)

	_, curRegionStart, _ = codec.DecodeBytes(curRegion.StartKey, nil)
	_, curRegionEnd, _ = codec.DecodeBytes(curRegion.EndKey, nil)

	for _, jobRange := range sortedJobRanges {
		// build the job and move to next region for these cases:
		//
		// --region--)           or   -----region--)
		// -------job range--)        --job range--)
		for !beforeEnd(jobRange.End, curRegionEnd) {
			ret = append(ret, newRegionJob(
				sortedRegions[curRegionIdx],
				data,
				largerStartKey(jobRange.Start, curRegionStart),
				curRegionEnd,
				regionSplitSize,
				regionSplitKeys,
				metrics,
			))

			curRegionIdx++
			if curRegionIdx >= lenRegions {
				return ret
			}
			curRegion = sortedRegions[curRegionIdx].Region
			_, curRegionStart, _ = codec.DecodeBytes(curRegion.StartKey, nil)
			_, curRegionEnd, _ = codec.DecodeBytes(curRegion.EndKey, nil)
		}

		// now we can make sure
		//
		//               --region--)
		// --job range--)
		//
		// only need to handle the case that job range has remaining part after above loop:
		//
		//            [----region--)
		// --job range--)
		if bytes.Compare(curRegionStart, jobRange.End) < 0 {
			ret = append(ret, newRegionJob(
				sortedRegions[curRegionIdx],
				data,
				largerStartKey(jobRange.Start, curRegionStart),
				jobRange.End,
				regionSplitSize,
				regionSplitKeys,
				metrics,
			))
		}
	}

	return ret
}

func (j *regionJob) recordWriteResult(result *tikvWriteResult) {
	j.writeResult = result
	j.stage = wrote
}

// completeIngest retains the result so the executor can continue a partial write.
func (j *regionJob) completeIngest() {
	j.stage = ingested
	// Writing is skipped when the key range is empty.
	if j.writeResult == nil {
		return
	}

	j.ingestData.Finish(j.writeResult.totalBytes, j.writeResult.count)
	if j.metrics != nil {
		j.metrics.BytesCounter.WithLabelValues(metric.StateImported).
			Add(float64(j.writeResult.totalBytes))
	}
}

func (j *regionJob) restartWriting() {
	j.stage = regionScanned
	j.writeResult = nil
}

func (j *regionJob) requestRescan() {
	j.stage = needRescan
	j.region = nil
}

// ref means that the ingestData of job will be accessed soon.
func (j *regionJob) ref(wg *sync.WaitGroup) {
	if wg != nil {
		wg.Add(1)
	}
	if j.ingestData != nil {
		j.ingestData.IncRef()
	}
}

// done promises that the ingestData of job will not be accessed. Same amount of
// done should be called to release the ingestData.
func (j *regionJob) done(wg *sync.WaitGroup) {
	if j.ingestData != nil {
		j.ingestData.DecRef()
	}
	if wg != nil {
		wg.Done()
	}
}

func extractRegionFromErr(job *regionJob, currentRegions []*metapb.Region) *split.RegionInfo {
	// unlike classic kernel, nextgen cannot return the full current region infos
	// for the range of the region which is used for ingest, it can only return
	// region info of the same region ID.
	if kerneltype.IsNextGen() || len(currentRegions) == 0 {
		return nil
	}

	intest.Assert(len(job.writeResult.sstMeta) > 0)
	var currentRegion *metapb.Region
	for _, r := range currentRegions {
		// nextgen doesn't have job.writeResult.sstMeta, be careful when modify it
		// when nextgen can return correct current region infos.
		if insideRegion(r, job.writeResult.sstMeta) {
			currentRegion = r
			break
		}
	}
	if currentRegion != nil {
		var newLeader *metapb.Peer
		for _, p := range currentRegion.Peers {
			if p.GetStoreId() == job.region.Leader.GetStoreId() {
				newLeader = p
				break
			}
		}
		if newLeader != nil {
			return &split.RegionInfo{
				Leader: newLeader,
				Region: currentRegion,
			}
		}
	}
	return nil
}

// the input error must be an retryable error
func getNextStageOnIngestError(err error) (*split.RegionInfo, jobStageTp) {
	var theErr *ingestcli.IngestAPIError
	if goerrors.As(err, &theErr) {
		switch {
		case goerrors.Is(theErr.Err, errdef.ErrKVIngestFailed):
			return nil, regionScanned
		case goerrors.Is(theErr.Err, errdef.ErrKVServerIsBusy):
			return nil, wrote
		default:
			if theErr.NewRegion != nil {
				return theErr.NewRegion, regionScanned
			}
			return nil, needRescan
		}
	}
	// we failed to call Ingest or MultiIngest on some retryable errors, such as
	// network errors
	return nil, wrote
}
