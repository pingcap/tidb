// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/metrics"
	sessiontypes "github.com/pingcap/tidb/pkg/session/types"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

type restartBlockingSession struct {
	sessiontypes.Session
	vars    *variable.SessionVars
	info    *util.ProcessInfo
	closeFn func()
	closed  atomic.Int32
}

// GetSessionVars supplies the session state used by connection cleanup.
func (s *restartBlockingSession) GetSessionVars() *variable.SessionVars { return s.vars }

// ShowProcess supplies immutable process information to concurrent readers.
func (s *restartBlockingSession) ShowProcess() *util.ProcessInfo { return s.info }

// Close blocks cleanup so the test can inspect the server during disconnection.
func (s *restartBlockingSession) Close() {
	s.closed.Add(1)
	if s.closeFn != nil {
		s.closeFn()
	}
}

// TestRestartKillConnectionsDetachesBeforeClosing runs real server connection
// cleanup against process-list readers. A blocked session close must leave all
// old connections detached and allow a new connection to register and survive.
func TestRestartKillConnectionsDetachesBeforeClosing(t *testing.T) {
	_, dom := testkit.CreateMockStoreAndDomain(t)
	srv := &Server{dom: dom, clients: make(map[uint64]*clientConn)}
	started, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	sessions := make([]*restartBlockingSession, 0, 32)
	for range 32 {
		id := dom.NextConnID()
		se := &restartBlockingSession{vars: variable.NewSessionVars(nil), info: &util.ProcessInfo{ID: id}, closeFn: func() {
			first.Do(func() { close(started) })
			<-release
		}}
		cc := &clientConn{server: srv, connectionID: id}
		cc.SetCtx(&TiDBContext{Session: se})
		metrics.ConnGauge.WithLabelValues(se.vars.ResourceGroupName).Inc()
		srv.clients[id] = cc
		sessions = append(sessions, se)
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			srv.ShowProcessList()
			srv.GetProcessInfo(sessions[0].info.ID)
		}
	}()
	defer func() { close(stop); readers.Wait() }()
	done := make(chan struct{})
	go func() { srv.KillAllConnections(); close(done) }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("cleanup did not start")
	}
	require.Empty(t, srv.ShowProcessList())
	registered := make(chan *clientConn, 1)
	go func() {
		id := dom.NextConnID()
		se := &restartBlockingSession{vars: variable.NewSessionVars(nil), info: &util.ProcessInfo{ID: id}}
		cc := &clientConn{server: srv, connectionID: id}
		cc.SetCtx(&TiDBContext{Session: se})
		metrics.ConnGauge.WithLabelValues(se.vars.ResourceGroupName).Inc()
		srv.rwlock.Lock()
		srv.clients[id] = cc
		srv.rwlock.Unlock()
		registered <- cc
	}()
	var newConn *clientConn
	select {
	case newConn = <-registered:
	case <-time.After(10 * time.Second):
		t.Fatal("cleanup holds the connection map lock")
	}
	unblock.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("cleanup did not finish")
	}
	for _, se := range sessions {
		require.Equal(t, int32(1), se.closed.Load())
	}
	require.Len(t, srv.ShowProcessList(), 1)
	require.NoError(t, newConn.Close())
}
