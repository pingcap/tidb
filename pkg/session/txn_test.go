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

package session

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

func TestTxnFutureFallbackSQLCancellation(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	storage, dom := CreateStoreAndBootstrap(t)
	t.Cleanup(func() {
		dom.Close()
		require.NoError(t, storage.Close())
	})
	se, err := createSession(storage)
	require.NoError(t, err)
	t.Cleanup(se.Close)
	MustExec(t, se, "create table test.start_ts_cancellation (id int primary key)")

	config.UpdateGlobal(func(conf *config.Config) { conf.Store = config.StoreTypeTiKV })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	waits := 0
	failFuture := true
	store := &txnFutureTestStore{Storage: storage, oracle: &txnFutureTestOracle{
		Oracle: storage.GetOracle(),
		getTimestampAsync: func(gotCtx context.Context, opt *oracle.Option) oracle.Future {
			if failFuture {
				failFuture = false
				return txnFutureTestFuture(func() (uint64, error) {
					waits++
					cancel()
					return 0, errors.New("mock get timestamp fail")
				})
			}
			return storage.GetOracle().GetTimestampAsync(gotCtx, opt)
		},
		getTimestamp: func(gotCtx context.Context, _ *oracle.Option) (uint64, error) {
			calls++
			return 0, gotCtx.Err()
		},
	}}
	se.store = store
	results, err := se.Execute(ctx, "insert into test.start_ts_cancellation values (1)")
	for _, rs := range results {
		require.NoError(t, rs.Close())
	}
	require.Equal(t, 1, waits)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Zero(t, store.beginCalls)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls)

	// A subsequent statement must succeed without a transaction left by the canceled request.
	MustExec(t, se, "insert into test.start_ts_cancellation values (1)")
}

func TestTxnFutureFallbackCancellation(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) { conf.Store = config.StoreTypeTiKV })

	for _, name := range []string{"canceled", "expired", "cancel RPC", "deadline RPC", "cancel backoff", "retry budget"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				wantErr := error(context.Canceled)
				switch name {
				case "canceled":
					cancel()
				case "expired":
					ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
					defer cancel()
					wantErr = context.DeadlineExceeded
				case "deadline RPC":
					ctx, cancel = context.WithTimeout(ctx, time.Second)
					defer cancel()
					wantErr = context.DeadlineExceeded
				}

				calls := 0
				store := &txnFutureTestStore{oracle: &txnFutureTestOracle{
					getTimestamp: func(gotCtx context.Context, opt *oracle.Option) (uint64, error) {
						calls++
						require.Same(t, ctx, gotCtx)
						require.Equal(t, "dc-1", opt.TxnScope)
						if name == "cancel RPC" || name == "deadline RPC" {
							<-gotCtx.Done()
							return 0, gotCtx.Err()
						}
						return 0, errors.New("temporary TSO failure")
					},
				}}
				txn := &LazyTxn{}
				txn.changeToPending(&txnFuture{future: txnFailFuture{}, store: store, txnScope: "dc-1"})
				se := &session{sessionVars: variable.NewSessionVars(nil)}
				result := make(chan error, 1)
				go func() {
					_, err := txn.Wait(ctx, se)
					result <- err
				}()
				// Wait until the request has returned or reached a blocked RPC or backoff.
				synctest.Wait()
				if name == "cancel RPC" || name == "cancel backoff" {
					cancel()
				}
				err := <-result
				if name == "retry budget" {
					require.True(t, derr.ErrPDServerTimeout.Equal(err), "%v", err)
					require.Greater(t, calls, 1)
				} else {
					require.ErrorIs(t, err, wantErr)
					if name == "canceled" || name == "expired" {
						require.Zero(t, calls)
					} else {
						require.Equal(t, 1, calls)
					}
				}
				require.Zero(t, store.beginCalls)
				require.False(t, txn.validOrPending())
				require.Zero(t, se.GetSessionVars().TxnCtx.StartTS)
			})
		})
	}
}

func TestTxnFutureFallbackRecovery(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) { conf.Store = config.StoreTypeTiKV })
	storage, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, storage.Close()) })

	for _, tc := range []struct {
		name      string
		future    oracle.Future
		failures  int
		pipelined bool
		wantCalls int
	}{
		{name: "prepared timestamp", future: sessiontxn.ConstantFuture(42)},
		{name: "fallback", future: txnFailFuture{}, wantCalls: 1},
		{name: "retry fallback", future: txnFailFuture{}, failures: 1, wantCalls: 2},
		{name: "pipelined fallback", future: txnFailFuture{}, pipelined: true, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			store := &txnFutureTestStore{Storage: storage, oracle: &txnFutureTestOracle{
				getTimestamp: func(gotCtx context.Context, opt *oracle.Option) (uint64, error) {
					require.Same(t, ctx, gotCtx)
					require.Equal(t, "dc-1", opt.TxnScope)
					calls++
					if calls <= tc.failures {
						return 0, errors.New("temporary TSO failure")
					}
					return 42, nil
				},
			}}
			txn := &LazyTxn{}
			txn.changeToPending(&txnFuture{
				future:                          tc.future,
				store:                           store,
				txnScope:                        "dc-1",
				pipelined:                       tc.pipelined,
				pipelinedFlushConcurrency:       16,
				pipelinedResolveLockConcurrency: 4,
				pipelinedWriteThrottleRatio:     0.25,
			})
			se := &session{sessionVars: variable.NewSessionVars(nil)}
			_, err := txn.Wait(ctx, se)
			require.NoError(t, err)
			require.True(t, txn.Valid())
			require.Equal(t, uint64(42), txn.StartTS())
			require.Equal(t, tc.pipelined, txn.IsPipelined())
			require.Equal(t, tc.wantCalls, calls)
			require.Equal(t, 1, store.beginCalls)
			require.Equal(t, "dc-1", store.options.TxnScope)
			if tc.pipelined {
				require.Equal(t, transaction.PipelinedTxnOptions{
					Enable: true, FlushConcurrency: 16, ResolveLockConcurrency: 4, WriteThrottleRatio: 0.25,
				}, store.options.PipelinedTxn)
			}
			require.NoError(t, txn.Rollback())
		})
	}
}

func TestTxnFutureUniStoreFailure(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) { conf.Store = config.StoreTypeUniStore })
	store := &txnFutureTestStore{}
	txn := &LazyTxn{}
	txn.changeToPending(&txnFuture{future: txnFailFuture{}, store: store})
	se := &session{sessionVars: variable.NewSessionVars(nil)}
	_, err := txn.Wait(context.Background(), se)
	require.EqualError(t, err, "mock get timestamp fail")
	require.Zero(t, store.beginCalls)
	require.False(t, txn.validOrPending())
}

type txnFutureTestStore struct {
	kv.Storage
	oracle     oracle.Oracle
	beginCalls int
	options    transaction.TxnOptions
}

func (s *txnFutureTestStore) GetOracle() oracle.Oracle { return s.oracle }

func (s *txnFutureTestStore) Begin(opts ...tikv.TxnOption) (kv.Transaction, error) {
	s.beginCalls++
	for _, opt := range opts {
		opt(&s.options)
	}
	if s.Storage == nil {
		return nil, errors.New("unexpected transaction creation")
	}
	return s.Storage.Begin(opts...)
}

type txnFutureTestOracle struct {
	oracle.Oracle
	getTimestamp      func(context.Context, *oracle.Option) (uint64, error)
	getTimestampAsync func(context.Context, *oracle.Option) oracle.Future
}

func (o *txnFutureTestOracle) GetTimestamp(ctx context.Context, opt *oracle.Option) (uint64, error) {
	return o.getTimestamp(ctx, opt)
}

func (o *txnFutureTestOracle) GetTimestampAsync(ctx context.Context, opt *oracle.Option) oracle.Future {
	if o.getTimestampAsync != nil {
		return o.getTimestampAsync(ctx, opt)
	}
	return o.Oracle.GetTimestampAsync(ctx, opt)
}

type txnFutureTestFuture func() (uint64, error)

func (f txnFutureTestFuture) Wait() (uint64, error) { return f() }
