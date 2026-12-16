package audit

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
)

type watchEntry struct {
	ch        chan clientv3.WatchResponse
	closeOnce sync.Once
	onClose   func()
}

func (e *watchEntry) close() {
	e.closeOnce.Do(func() {
		close(e.ch)
		if e.onClose != nil {
			e.onClose()
		}
	})
}

type fakeEtcdWatcher struct {
	mu            sync.Mutex
	closed        bool
	entries       []*watchEntry
	watchCalls    atomic.Int32
	activeWatches atomic.Int32
	watchStarted  chan struct{}
}

func newFakeEtcdWatcher() *fakeEtcdWatcher {
	return &fakeEtcdWatcher{
		watchStarted: make(chan struct{}, 16),
	}
}

func (f *fakeEtcdWatcher) Watch(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
	f.watchCalls.Add(1)
	select {
	case f.watchStarted <- struct{}{}:
	default:
	}

	entry := &watchEntry{
		ch: make(chan clientv3.WatchResponse),
		onClose: func() {
			f.activeWatches.Add(-1)
		},
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		close(entry.ch)
		return entry.ch
	}
	f.activeWatches.Add(1)
	f.entries = append(f.entries, entry)
	f.mu.Unlock()

	go func() {
		<-ctx.Done()
		entry.close()
	}()
	return entry.ch
}

func (*fakeEtcdWatcher) RequestProgress(context.Context) error {
	return nil
}

func (f *fakeEtcdWatcher) Close() error {
	f.mu.Lock()
	f.closed = true
	entries := f.entries
	f.entries = nil
	f.mu.Unlock()

	for _, entry := range entries {
		entry.close()
	}
	return nil
}

func newNamespacedEtcdClient(w clientv3.Watcher) *clientv3.Client {
	cli := clientv3.NewCtxClient(context.Background())
	cli.Watcher = namespace.NewWatcher(w, "/keyspaces/tidb/0")
	return cli
}

type fakeAuditSQLExecutor struct {
	sqlexec.SQLExecutor
	onExec atomic.Pointer[func()]
}

func (e *fakeAuditSQLExecutor) ExecuteInternal(_ context.Context, _ string, _ ...any) (sqlexec.RecordSet, error) {
	if fn := e.onExec.Load(); fn != nil && *fn != nil {
		(*fn)()
	}
	return nil, nil
}

func (*fakeAuditSQLExecutor) Close() {}

type fakeAuditSessionPool struct {
	exec *fakeAuditSQLExecutor
}

func (p *fakeAuditSessionPool) Get() (pools.Resource, error) {
	return p.exec, nil
}

func (*fakeAuditSessionPool) Put(pools.Resource) {}

type mockBootstrapContext struct {
	context.Context
	etcdCli  *clientv3.Client
	sessPool extension.SessionPool
}

func (*mockBootstrapContext) ExecuteSQL(context.Context, string) ([]chunk.Row, error) {
	return nil, nil
}

func (c *mockBootstrapContext) EtcdClient() *clientv3.Client {
	return c.etcdCli
}

func (c *mockBootstrapContext) SessionPool() extension.SessionPool {
	return c.sessPool
}

type domainRunnerBootstrapContext struct {
	*mockBootstrapContext
	domainCtx context.Context
	wg        sync.WaitGroup
	mu        sync.Mutex
	runNames  []string
}

func (c *domainRunnerBootstrapContext) RunBackground(name string, fn func(context.Context)) {
	c.mu.Lock()
	c.runNames = append(c.runNames, name)
	c.mu.Unlock()
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		fn(c.domainCtx)
	}()
}

func (c *domainRunnerBootstrapContext) names() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.runNames))
	copy(out, c.runNames)
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestKeyWatcherRenewClosedChanCanceledContext(t *testing.T) {
	fakeWatcher := newFakeEtcdWatcher()
	cli := newNamespacedEtcdClient(fakeWatcher)
	defer func() {
		_ = cli.Close()
	}()

	ctx, cancel := context.WithCancel(context.Background())
	w := newKeyWatcher(ctx, cli, EtcdKeyNotifyPrefix)
	if got := fakeWatcher.watchCalls.Load(); got != 1 {
		t.Fatalf("initial watchCalls = %d, want 1", got)
	}

	// Simulate an existing watcher older than MinEtcdReWatchInterval (sleep=0s path).
	w.chCreateTime = time.Now().Add(-2 * MinEtcdReWatchInterval)
	cancel()
	w.RenewClosedChan()

	if got := fakeWatcher.watchCalls.Load(); got != 1 {
		t.Fatalf("RenewClosedChan() with canceled context and sleep=0s made %d Watch calls, want 1", got)
	}
}

func TestKeyWatcherRenewClosedChanConcurrentCloseRace(t *testing.T) {
	fakeWatcher := newFakeEtcdWatcher()
	cli := newNamespacedEtcdClient(fakeWatcher)

	ctx, cancel := context.WithCancel(context.Background())
	w := newKeyWatcher(ctx, cli, EtcdKeyNotifyPrefix)
	w.chCreateTime = time.Now().Add(-2 * MinEtcdReWatchInterval)

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		for {
			_, ok := <-w.Chan
			if !ok {
				w.RenewClosedChan()
				if ctx.Err() != nil {
					return
				}
			}
		}
	}()

	// Cancel context and concurrently close the namespaced etcd client.
	// Without the ctx.Err() guard in RenewClosedChan, the watcher re-calls
	// namespace.watcherPrefix.Watch (wg.Add(1)) while watcherPrefix.Close is in wg.Wait().
	cancel()
	_ = cli.Close()

	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("watcher loop did not exit after cancel and etcd close")
	}

	if got := fakeWatcher.watchCalls.Load(); got != 1 {
		t.Fatalf("watchCalls after cancel and close = %d, want 1", got)
	}
	if got := fakeWatcher.activeWatches.Load(); got != 0 {
		t.Fatalf("activeWatches after close = %d, want 0", got)
	}
}

func TestLogManagerNotifyLoopDomainCloseBarrier(t *testing.T) {
	fakeWatcher := newFakeEtcdWatcher()
	cli := newNamespacedEtcdClient(fakeWatcher)

	var m LogManager
	if err := m.Init(); err != nil {
		t.Fatalf("LogManager.Init() failed: %v", err)
	}
	if err := m.SetLogConfigPath(filepath.Join(t.TempDir(), "tidb-audit.log")); err != nil {
		t.Fatalf("LogManager.SetLogConfigPath() failed: %v", err)
	}
	defer m.Close()

	domainCtx, domainCancel := context.WithCancel(context.Background())
	bctx := &domainRunnerBootstrapContext{
		mockBootstrapContext: &mockBootstrapContext{
			Context:  context.Background(),
			etcdCli:  cli,
			sessPool: &fakeAuditSessionPool{exec: &fakeAuditSQLExecutor{}},
		},
		domainCtx: domainCtx,
	}

	if err := m.Bootstrap(bctx); err != nil {
		t.Fatalf("LogManager.Bootstrap() failed: %v", err)
	}

	select {
	case <-fakeWatcher.watchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("audit notify loop did not start watching etcd")
	}

	names := bctx.names()
	if len(names) != 1 || names[0] != "auditNotifyLoop" {
		t.Fatalf("RunBackground names = %v, want [auditNotifyLoop]", names)
	}

	// Simulate Domain.Close(): cancel domain context -> wait domain wg -> close etcd client.
	domainCancel()
	waitDone := make(chan struct{})
	go func() {
		bctx.wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("domain wait group did not finish after domainCtx cancel")
	}

	waitUntil(t, 2*time.Second, "active watches to drain before etcd Close", func() bool {
		return fakeWatcher.activeWatches.Load() == 0
	})

	_ = cli.Close()
	m.Close()

	if got := fakeWatcher.watchCalls.Load(); got != 1 {
		t.Fatalf("watchCalls = %d, want 1", got)
	}
}

func TestLogManagerCloseWithoutRunnerAndConcurrentReloadFilter(t *testing.T) {
	fakeWatcher := newFakeEtcdWatcher()
	cli := newNamespacedEtcdClient(fakeWatcher)
	defer func() {
		_ = cli.Close()
	}()

	var m LogManager
	if err := m.Init(); err != nil {
		t.Fatalf("LogManager.Init() failed: %v", err)
	}
	if err := m.SetLogConfigPath(filepath.Join(t.TempDir(), "tidb-audit.log")); err != nil {
		t.Fatalf("LogManager.SetLogConfigPath() failed: %v", err)
	}

	inReload := make(chan struct{}, 1)
	releaseReload := make(chan struct{})
	exec := &fakeAuditSQLExecutor{}
	bctx := &mockBootstrapContext{
		Context:  context.Background(),
		etcdCli:  cli,
		sessPool: &fakeAuditSessionPool{exec: exec},
	}

	if err := m.Bootstrap(bctx); err != nil {
		t.Fatalf("LogManager.Bootstrap() failed: %v", err)
	}

	select {
	case <-fakeWatcher.watchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("audit notify loop did not start watching etcd")
	}

	// Trigger ReloadFilter concurrently with m.Close() to ensure Close() does not hold m.Mutex while waiting.
	var blockOnce sync.Once
	hook := func() {
		blockOnce.Do(func() {
			inReload <- struct{}{}
			<-releaseReload
		})
	}
	exec.onExec.Store(&hook)
	reloadDone := make(chan struct{})
	go func() {
		defer close(reloadDone)
		_ = m.ReloadFilter()
	}()

	select {
	case <-inReload:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent ReloadFilter did not enter executor")
	}

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		m.Close()
	}()

	close(releaseReload)

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent ReloadFilter deadlocked with LogManager.Close")
	}
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("LogManager.Close did not return")
	}

	waitUntil(t, 2*time.Second, "active watches to drain after LogManager.Close", func() bool {
		return fakeWatcher.activeWatches.Load() == 0
	})
	if got := fakeWatcher.watchCalls.Load(); got != 1 {
		t.Fatalf("watchCalls = %d, want 1", got)
	}
}
