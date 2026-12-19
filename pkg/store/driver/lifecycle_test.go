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

package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/constants"
	"go.etcd.io/etcd/tests/v3/integration"
)

func waitDriverResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for driver lifecycle operation")
		var zero T
		return zero
	}
}

func invalidDriverSecurity(t *testing.T) config.Security {
	t.Helper()
	// PD validates TLS before dialing, so these opens never need a PD server.
	dir := t.TempDir()
	return config.Security{
		ClusterSSLCA:   filepath.Join(dir, "missing-ca.pem"),
		ClusterSSLCert: filepath.Join(dir, "missing-cert.pem"),
		ClusterSSLKey:  filepath.Join(dir, "missing-key.pem"),
	}
}

func openDriverAsync(d *TiKVDriver, path string, options ...Option) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := d.OpenWithOptions(path, options...)
		done <- err
	}()
	return done
}

func waitDriverKeyspaceUsers(t *testing.T, name string, expected int) *keyspaceLock {
	t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		mc.Lock()
		lock := mc.keyspaceLocks[name]
		users := 0
		if lock != nil {
			users = lock.users
		}
		mc.Unlock()
		if users == expected {
			return lock
		}
		select {
		case <-timeout.C:
			t.Fatalf("keyspace %q has %d lifecycle users, expected %d", name, users, expected)
		default:
			runtime.Gosched()
		}
	}
}

func TestOpenWithOptionsConcurrentKeyspaces(t *testing.T) {
	d := &TiKVDriver{}
	security := invalidDriverSecurity(t)
	entered := make(chan *TiKVDriver, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	firstDone := openDriverAsync(d, "tikv://first-pd?keyspaceName=first", WithSecurity(security), func(config *TiKVDriver) {
		entered <- config
		<-release
	})
	firstConfig := waitDriverResult(t, entered)
	secondSecurity := invalidDriverSecurity(t)
	secondConfig := make(chan *TiKVDriver, 1)
	secondDone := openDriverAsync(d, "tikv://second-pd?keyspaceName=second", WithSecurity(secondSecurity), func(config *TiKVDriver) {
		secondConfig <- config
	})
	t.Cleanup(func() {
		unblock()
		require.Error(t, waitDriverResult(t, firstDone))
		require.Error(t, waitDriverResult(t, secondDone))
	})

	// A different keyspace must reach configuration while the first open is blocked.
	otherConfig := waitDriverResult(t, secondConfig)
	require.NotSame(t, firstConfig, otherConfig)
	require.Equal(t, security, firstConfig.security)
	require.Equal(t, secondSecurity, otherConfig.security)
	listed := make(chan []kv.Storage, 1)
	go func() { listed <- ListCachedStores() }()
	require.Empty(t, waitDriverResult(t, listed))
}

func TestOpenWithOptionsIsolatesConfig(t *testing.T) {
	d := &TiKVDriver{}
	security := invalidDriverSecurity(t)
	var first, second *TiKVDriver
	_, err := d.OpenWithOptions("tikv://first-pd?keyspaceName=first", WithSecurity(security),
		WithTxnLocalLatches(config.TxnLocalLatches{Enabled: true, Capacity: 123}), func(c *TiKVDriver) { first = c })
	require.Error(t, err)
	_, err = d.OpenWithOptions("tikv://second-pd?keyspaceName=second", WithSecurity(security), func(c *TiKVDriver) { second = c })
	require.Error(t, err)

	require.NotSame(t, d, first)
	require.NotSame(t, first, second)
	require.Equal(t, config.TxnLocalLatches{Enabled: true, Capacity: 123}, first.txnLocalLatches)
	require.Equal(t, config.GetGlobalConfig().TxnLocalLatches, second.txnLocalLatches)
	require.Equal(t, TiKVDriver{}, *d)
}

func TestOpenWithOptionsSerializesKeyspace(t *testing.T) {
	for _, name := range []string{"shared", ""} {
		t.Run("keyspace="+name, func(t *testing.T) {
			d := &TiKVDriver{}
			security := invalidDriverSecurity(t)
			entered := make(chan int, 3)
			var release [3]func()
			var done [3]<-chan error
			var completed [3]bool
			finish := func(i int) {
				if done[i] != nil && !completed[i] {
					require.Error(t, waitDriverResult(t, done[i]))
					completed[i] = true
				}
			}
			t.Cleanup(func() {
				for _, unblock := range release {
					if unblock != nil {
						unblock()
					}
				}
				for i := range done {
					finish(i)
				}
			})
			start := func(i int, endpoint string) {
				proceed := make(chan struct{})
				var once sync.Once
				release[i] = func() { once.Do(func() { close(proceed) }) }
				done[i] = openDriverAsync(d, "tikv://"+endpoint+"?keyspaceName="+name, WithSecurity(security), func(*TiKVDriver) {
					entered <- i
					<-proceed
				})
			}

			start(0, "pd")
			require.Zero(t, waitDriverResult(t, entered))
			lock := waitDriverKeyspaceUsers(t, name, 1)
			start(1, "pd-alias")
			start(2, "pd-another-alias")
			require.Same(t, lock, waitDriverKeyspaceUsers(t, name, 3))
			select {
			case <-entered:
				t.Fatal("same-keyspace opens overlapped")
			default:
			}
			release[0]()
			finish(0)
			next := waitDriverResult(t, entered)
			require.Same(t, lock, waitDriverKeyspaceUsers(t, name, 2))
			release[next]()
			finish(next)
			last := waitDriverResult(t, entered)
			require.NotEqual(t, next, last)
			require.Same(t, lock, waitDriverKeyspaceUsers(t, name, 1))
			release[last]()
			finish(last)
			require.Nil(t, waitDriverKeyspaceUsers(t, name, 0))
		})
	}
}

type blockingMembersPDClient struct {
	pd.Client
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (c *blockingMembersPDClient) GetAllMembers(ctx context.Context) (*pdpb.GetMembersResponse, error) {
	if c.calls.Add(1) == 1 {
		close(c.entered)
		<-c.release
	}
	return c.Client.GetAllMembers(ctx)
}

func TestOpenWithOptionsReusesCachedStore(t *testing.T) {
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	t.Cleanup(func() { cluster.Terminate(t) })
	for _, name := range []string{"shared", ""} {
		t.Run("keyspace="+name, func(t *testing.T) {
			keyspaceID := constants.NullKeyspaceID
			var keyspaces []*keyspacepb.KeyspaceMeta
			if name != "" {
				keyspaceID = 42
				keyspaces = []*keyspacepb.KeyspaceMeta{{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID},
					Name:     name,
					State:    keyspacepb.KeyspaceState_ENABLED,
				}}
			}
			rpcClient, pdClient, _, err := unistore.New("", cluster.Client(0).Endpoints(), keyspaceID, keyspaces)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, rpcClient.Close()) })
			client := &blockingMembersPDClient{
				Client: pdClient, entered: make(chan struct{}), release: make(chan struct{}),
			}
			const failpointName = "github.com/pingcap/tidb/pkg/store/driver/mockOpenWithOptionsPDClient"
			require.NoError(t, failpoint.EnableCall(failpointName, func(c *pd.Client) { *c = client }))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(failpointName)) })
			unblock := sync.OnceFunc(func() { close(client.release) })
			var results [2]struct {
				store kv.Storage
				err   error
			}
			var done [2]chan struct{}
			t.Cleanup(func() {
				unblock()
				for i, ch := range done {
					if ch == nil {
						continue
					}
					waitDriverResult(t, ch)
					if results[i].store != nil {
						require.NoError(t, results[i].store.Close())
					}
				}
			})
			d := &TiKVDriver{}
			start := func(i int, endpoint string) {
				done[i] = make(chan struct{})
				go func() {
					defer close(done[i])
					results[i].store, results[i].err = d.OpenWithOptions(
						"tikv://"+endpoint+"?keyspaceName="+name, WithSecurity(config.Security{}))
				}()
			}
			start(0, "pd")
			// Member discovery runs after the cache miss and before store publication.
			waitDriverResult(t, client.entered)
			start(1, "pd-alias")
			waitDriverKeyspaceUsers(t, name, 2)
			for _, ch := range done {
				select {
				case <-ch:
					t.Fatal("open returned before initialization was released")
				default:
				}
			}
			unblock()
			for i, ch := range done {
				waitDriverResult(t, ch)
				require.NoError(t, results[i].err)
			}
			require.Same(t, results[0].store, results[1].store)
			require.Equal(t, int32(1), client.calls.Load(), "the waiting opener must reuse the initialized store")
			uuid := fmt.Sprintf("tikv-%v/%s", pdClient.GetClusterID(context.Background()), name)
			require.Equal(t, uuid, results[0].store.UUID())
			mc.Lock()
			cached := mc.cache[uuid]
			mc.Unlock()
			require.Same(t, results[0].store, cached)
			var matching int
			for _, store := range ListCachedStores() {
				if store.UUID() == uuid {
					matching++
					require.Same(t, results[0].store, store)
				}
			}
			require.Equal(t, 1, matching)
			require.Nil(t, waitDriverKeyspaceUsers(t, name, 0))
		})
	}
}

func TestOpenWithOptionsCleanupHoldsKeyspace(t *testing.T) {
	d := &TiKVDriver{}
	security := invalidDriverSecurity(t)
	cleaning := make(chan struct{})
	release := make(chan struct{})
	var cleanupCalls atomic.Int32
	const failpointName = "github.com/pingcap/tidb/pkg/store/driver/beforeOpenWithOptionsCleanup"
	require.NoError(t, failpoint.EnableCall(failpointName, func(keyspace string) {
		if keyspace == "cleanup" && cleanupCalls.Add(1) == 1 {
			close(cleaning)
			<-release
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(failpointName)) })
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	firstDone := openDriverAsync(d, "tikv://first-pd?keyspaceName=cleanup", WithSecurity(security))
	waitDriverResult(t, cleaning)
	sameEntered := make(chan struct{}, 1)
	sameDone := openDriverAsync(d, "tikv://alias-pd?keyspaceName=cleanup", WithSecurity(security), func(*TiKVDriver) {
		sameEntered <- struct{}{}
	})
	otherEntered := make(chan struct{}, 1)
	otherDone := openDriverAsync(d, "tikv://other-pd?keyspaceName=other", WithSecurity(security), func(*TiKVDriver) {
		otherEntered <- struct{}{}
	})
	t.Cleanup(func() {
		unblock()
		require.Error(t, waitDriverResult(t, firstDone))
		require.Error(t, waitDriverResult(t, sameDone))
		require.Error(t, waitDriverResult(t, otherDone))
	})

	waitDriverKeyspaceUsers(t, "cleanup", 2)
	waitDriverResult(t, otherEntered)
	select {
	case <-sameEntered:
		t.Fatal("same-keyspace open proceeded before error cleanup finished")
	default:
	}
	unblock()
	waitDriverResult(t, sameEntered)
}

type blockingCloseClient struct {
	tikv.Client
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (c *blockingCloseClient) Close() error {
	if c.calls.Add(1) == 1 {
		close(c.entered)
	}
	<-c.release
	return c.Client.Close()
}

func newDriverLifecycleStore(t *testing.T, uuid, keyspace string, wrap func(tikv.Client) tikv.Client) *tikvStore {
	t.Helper()
	client, pdClient, _, err := unistore.New("", nil, constants.NullKeyspaceID, nil)
	require.NoError(t, err)
	var rpcClient tikv.Client = client
	if wrap != nil {
		rpcClient = wrap(client)
	}
	kvStore, err := tikv.NewKVStore(uuid, tikv.NewCodecPDClient(tikv.ModeTxn, pdClient), tikv.NewMockSafePointKV(), rpcClient)
	require.NoError(t, err)
	coprStore, err := copr.NewStore(kvStore, &config.CoprocessorCache{})
	require.NoError(t, err)
	store := &tikvStore{KVStore: kvStore, coprStore: coprStore, keyspace: keyspace}
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func cacheDriverStore(t *testing.T, store *tikvStore) {
	t.Helper()
	mc.Lock()
	mc.cache[store.UUID()] = store
	mc.Unlock()
	t.Cleanup(func() {
		mc.Lock()
		delete(mc.cache, store.UUID())
		mc.Unlock()
	})
}

func TestTiKVStoreCloseConcurrentKeyspaces(t *testing.T) {
	var client *blockingCloseClient
	store := newDriverLifecycleStore(t, t.Name(), "closing", func(c tikv.Client) tikv.Client {
		client = &blockingCloseClient{Client: c, entered: make(chan struct{}), release: make(chan struct{})}
		return client
	})
	cacheDriverStore(t, store)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(client.release) }) }
	t.Cleanup(unblock)
	closed := make(chan error, 1)
	go func() { closed <- store.Close() }()
	waitDriverResult(t, client.entered)

	d := &TiKVDriver{}
	security := invalidDriverSecurity(t)
	sameEntered := make(chan struct{}, 1)
	sameDone := openDriverAsync(d, "tikv://alias-pd?keyspaceName=closing", WithSecurity(security), func(*TiKVDriver) {
		sameEntered <- struct{}{}
	})
	otherEntered := make(chan struct{}, 1)
	otherDone := openDriverAsync(d, "tikv://other-pd?keyspaceName=other", WithSecurity(security), func(*TiKVDriver) {
		otherEntered <- struct{}{}
	})
	t.Cleanup(func() {
		unblock()
		require.NoError(t, waitDriverResult(t, closed))
		require.Error(t, waitDriverResult(t, sameDone))
		require.Error(t, waitDriverResult(t, otherDone))
	})

	waitDriverKeyspaceUsers(t, "closing", 2)
	waitDriverResult(t, otherEntered)
	listed := make(chan []kv.Storage, 1)
	go func() { listed <- ListCachedStores() }()
	require.NotContains(t, waitDriverResult(t, listed), store)
	select {
	case <-sameEntered:
		t.Fatal("same-keyspace open proceeded before close finished")
	default:
	}
	unblock()
	waitDriverResult(t, sameEntered)
	require.NoError(t, store.Close())
	require.Equal(t, int32(1), client.calls.Load())
}

func TestTiKVStoreClosePreservesReplacement(t *testing.T) {
	old := newDriverLifecycleStore(t, t.Name(), "replaced", nil)
	replacement := newDriverLifecycleStore(t, t.Name(), "replaced", nil)
	cacheDriverStore(t, replacement)

	require.NoError(t, old.Close())
	require.Contains(t, ListCachedStores(), replacement)
	require.NoError(t, old.Close())
	require.Contains(t, ListCachedStores(), replacement)
}
