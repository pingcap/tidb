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

package mpp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/tiflash"
	"github.com/pingcap/tidb/pkg/util/tiflashcompute"
	"github.com/stretchr/testify/require"
)

type recoveryErrorCoordinator struct {
	kv.MppCoordinator
	err error
}

func (c *recoveryErrorCoordinator) Next(context.Context) (kv.ResultSubset, error) {
	return nil, c.err
}

type testRecoveryHandler struct {
	recover func(context.Context, *RecoveryInfo) error
}

func (*testRecoveryHandler) chooseHandlerImpl(error) bool { return true }

func (h *testRecoveryHandler) doRecovery(ctx context.Context, info *RecoveryInfo) error {
	return h.recover(ctx, info)
}

type recoveryTopologyContext struct {
	*mock.Context
	client kv.MPPClient
}

func (c *recoveryTopologyContext) GetMPPClient() kv.MPPClient { return c.client }

type recoveryTopologyClient struct {
	kv.MPPClient
	fetcher tiflashcompute.TopoFetcher
}

func (c *recoveryTopologyClient) ConstructMPPTasks(ctx context.Context, _ *kv.MPPBuildTasksRequest, _ time.Duration,
	_ tiflashcompute.DispatchPolicy, _ tiflash.ReplicaRead, _ func(error)) ([]kv.MPPTaskMeta, error) {
	_, err := c.fetcher.FetchAndGetTopo(ctx)
	return nil, err
}

func TestMPPRecoveryCancellation(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline", "http_error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			if mode == "deadline" {
				cancel()
				ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			}
			defer cancel()

			mppErr := errors.New("Memory limit exceeded")
			handler := &testRecoveryHandler{recover: func(recoveryCtx context.Context, info *RecoveryInfo) error {
				require.Same(t, ctx, recoveryCtx)
				require.Same(t, mppErr, info.MPPErr)
				require.Equal(t, 2, info.NodeCnt)
				if mode == "cancel" {
					cancel()
				}
				return errors.New("autoscaler request failed")
			}}
			retryer := &ExecutorWithRetry{
				ctx:     context.Background(),
				coord:   &recoveryErrorCoordinator{err: mppErr},
				nodeCnt: 2,
				mppErrRecovery: &RecoveryHandler{
					enable:         true,
					maxRecoveryCnt: 3,
					holder:         &mppResultHolder{capacity: 1},
					handlers:       []handlerImpl{handler},
				},
			}
			err := retryer.nextWithRecovery(ctx)
			if mode == "http_error" {
				require.Same(t, mppErr, err)
			} else {
				require.ErrorIs(t, err, ctx.Err())
			}
			require.Equal(t, uint32(1), retryer.mppErrRecovery.RecoveryCnt())
		})
	}

	t.Run("cancel_topology_fetch_after_recovery", func(t *testing.T) {
		originalCtx, cancelOriginal := context.WithCancel(context.Background())
		nextCtx, cancelNext := context.WithCancel(originalCtx)
		client := &recoveryTopologyClient{}
		sctx := &recoveryTopologyContext{Context: mock.NewContext(), client: client}
		scan := physicalop.PhysicalTableScan{
			Table:  &model.TableInfo{ID: 1},
			Ranges: ranger.FullIntRange(false),
		}.Init(sctx.GetPlanCtx(), 0)
		scan.SetSchema(expression.NewSchema())
		sender := physicalop.PhysicalExchangeSender{}.Init(sctx.GetPlanCtx(), nil)
		sender.SetChildren(scan)

		mppErr := errors.New("Memory limit exceeded")
		originalCoord := &localMppCoordinator{
			respChan: make(chan *mppResponse, 1),
			finishCh: make(chan struct{}),
		}
		originalCoord.respChan <- &mppResponse{err: mppErr}
		tracker := memory.NewTracker(-1, -1)
		retryer := &ExecutorWithRetry{
			ctx:        originalCtx,
			sctx:       sctx,
			coord:      originalCoord,
			plan:       sender,
			memTracker: tracker,
			queryID:    kv.MPPQueryID{LocalQueryID: physicalop.AllocMPPQueryID()},
			nodeCnt:    1,
			mppErrRecovery: &RecoveryHandler{
				enable:         true,
				maxRecoveryCnt: 3,
				holder:         newMPPResultHolder(1, tracker),
				handlers: []handlerImpl{&testRecoveryHandler{
					recover: func(context.Context, *RecoveryInfo) error { return nil },
				}},
			},
		}

		started := make(chan struct{})
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			close(started)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		client.fetcher = tiflashcompute.NewMockAutoScalerFetcher(strings.TrimPrefix(server.URL, "http://"))
		result := make(chan error, 1)
		finished := make(chan struct{})
		t.Cleanup(func() {
			cancelNext()
			cancelOriginal()
			close(release)
			server.Close()
			<-finished
			require.NoError(t, retryer.Close())
		})
		go func() {
			defer close(finished)
			_, err := retryer.Next(nextCtx)
			result <- err
		}()

		// The request can start only after recovery succeeds and a new coordinator executes.
		select {
		case <-started:
		case err := <-result:
			t.Fatalf("Next finished before requesting the retry topology: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("coordinator recreation did not request the topology")
		}
		require.NoError(t, originalCtx.Err())
		cancelNext()
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("coordinator recreation remained blocked after Next cancellation")
		}
		require.NoError(t, originalCtx.Err())
		require.Equal(t, uint32(1), retryer.mppErrRecovery.RecoveryCnt())
		require.True(t, originalCoord.IsClosed())
		require.NotSame(t, originalCoord, retryer.coord)
	})
}
