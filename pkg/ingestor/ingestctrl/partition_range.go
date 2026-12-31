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
	"time"

	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/engine"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

const partitionRangeTTLSeconds = uint64(3600)

type partitionRangeTarget struct {
	client  sst.ImportSSTClient
	address string
}

// partitionRangeLease keeps a table range eligible for forced partitioning until
// close stops renewal and removes the range. It borrows clients and the live
// concurrency setting; it does not own their lifetimes.
type partitionRangeLease struct {
	targets     []partitionRangeTarget
	keyRange    *sst.Range
	concurrency *atomic.Int32
	cancel      context.CancelFunc
	renewal     util.WaitGroupWrapper
}

// startPartitionRangeLease installs the range before starting renewal.
// All store operations are best effort, including cleanup.
func startPartitionRangeLease(ctx context.Context, factory importClientFactory,
	concurrency *atomic.Int32, keyRange *sst.Range, stores []*metapb.Store) *partitionRangeLease {
	subctx, cancel := context.WithCancel(ctx)
	lease := &partitionRangeLease{
		keyRange:    keyRange,
		concurrency: concurrency,
		cancel:      cancel,
	}
	for _, store := range stores {
		if store.StatusAddress == "" || engine.IsTiFlash(store) {
			continue
		}
		client, err := factory.create(subctx, store.Id)
		if err != nil {
			tidblogutil.Logger(subctx).Warn("create import client failed", zap.Error(err), zap.String("store", store.StatusAddress))
			continue
		}
		lease.targets = append(lease.targets, partitionRangeTarget{client: client, address: store.StatusAddress})
	}
	lease.setEnabled(subctx, true)
	lease.renewal.RunWithLog(func() { lease.renew(subctx) })
	return lease
}

func (l *partitionRangeLease) renew(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(partitionRangeTTLSeconds) * time.Second / 5)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			l.setEnabled(ctx, true)
		}
	}
}

// close joins renewal before removing the range using the caller's context.
func (l *partitionRangeLease) close(ctx context.Context) {
	l.cancel()
	l.renewal.Wait()
	l.setEnabled(ctx, false)
}

func (l *partitionRangeLease) setEnabled(ctx context.Context, enabled bool) {
	var (
		firstErr      error
		mu            sync.Mutex
		successStores = make([]string, 0, len(l.targets))
		failedStores  = make([]string, 0, len(l.targets))
	)
	addReq := &sst.AddPartitionRangeRequest{Range: l.keyRange, TtlSeconds: partitionRangeTTLSeconds}
	removeReq := &sst.RemovePartitionRangeRequest{Range: l.keyRange}
	eg := util.NewErrorGroupWithRecover()
	eg.SetLimit(max(1, int(l.concurrency.Load())))
	for _, target := range l.targets {
		if enabled && ctx.Err() != nil {
			break
		}
		eg.Go(func() error {
			var err error
			if enabled {
				// The lease can be canceled while eg.Go waits for a worker slot.
				if ctx.Err() != nil {
					return nil
				}
				failpoint.InjectCall("AddPartitionRangeForTable")
				_, err = target.client.AddForcePartitionRange(ctx, addReq)
			} else {
				failpoint.InjectCall("RemovePartitionRangeRequest")
				_, err = target.client.RemoveForcePartitionRange(ctx, removeReq)
			}
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successStores = append(successStores, target.address)
			} else {
				failedStores = append(failedStores, target.address)
				if firstErr == nil {
					firstErr = err
				}
			}
			return nil
		})
	}
	_ = eg.Wait()
	message := "call AddForcePartitionRange"
	if !enabled {
		message = "call RemoveForcePartitionRange"
	}
	tidblogutil.Logger(ctx).Info(message,
		zap.Strings("success stores", successStores),
		zap.Strings("failed stores", failedStores),
		zap.Error(firstErr))
}
