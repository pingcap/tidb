// Copyright 2026 PingCAP, Inc.

package server

import (
	"context"
	"database/sql"

	mysqldriver "github.com/YangKeao/go-mysql-driver"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"io"
	"net"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal"
	serverutil "github.com/pingcap/tidb/pkg/server/internal/util"
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/stretchr/testify/require"
)

func TestSecureSQLDispatcherSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dispatcher.sock")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, os.Chmod(path, 0o666))

	previous := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() { dispatcherFDHandoffEnabled.Store(previous) })
	require.NoError(t, secureSQLDispatcherSocket(path))

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestDispatcherReadinessProbeRequiresTrustedSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dispatcher.sock")
	listener, err := net.Listen("unix", path)
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, os.Chmod(path, 0o600))

	server := &Server{cfg: config.NewConfig()}
	server.cfg.Socket = path
	conn := &clientConn{
		server:       server,
		isUnixSocket: true,
		attrs:        map[string]string{dispatcherReadinessAttr: dispatcherReadinessV1},
	}
	previousSocketOnly := SQLDispatcherSocketOnly
	previousHandoff := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() {
		SQLDispatcherSocketOnly = previousSocketOnly
		dispatcherFDHandoffEnabled.Store(previousHandoff)
	})

	SQLDispatcherSocketOnly = true
	require.True(t, conn.isDispatcherReadinessProbe())

	conn.attrs[dispatcherReadinessAttr] = "v2"
	require.False(t, conn.isDispatcherReadinessProbe())
	conn.attrs[dispatcherReadinessAttr] = dispatcherReadinessV1
	SQLDispatcherSocketOnly = false
	require.False(t, conn.isDispatcherReadinessProbe())
	SQLDispatcherSocketOnly = true
	require.NoError(t, os.Chmod(path, 0o660))
	require.False(t, conn.isDispatcherReadinessProbe())
	require.NoError(t, os.Chmod(path, 0o600))
	conn.isUnixSocket = false
	require.False(t, conn.isDispatcherReadinessProbe())
	conn.isUnixSocket = true
	dispatcherFDHandoffEnabled.Store(false)
	require.False(t, conn.isDispatcherReadinessProbe())
	dispatcherFDHandoffEnabled.Store(true)
	link := filepath.Join(filepath.Dir(path), "alias.sock")
	require.NoError(t, os.Symlink(path, link))
	server.cfg.Socket = link
	require.False(t, conn.isDispatcherReadinessProbe())
	regular := filepath.Join(filepath.Dir(path), "regular")
	require.NoError(t, os.WriteFile(regular, nil, 0o600))
	server.cfg.Socket = regular
	require.False(t, conn.isDispatcherReadinessProbe())
}

func TestDispatcherReadinessPingAndQuit(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	require.NoError(t, server.SetDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
	cc := &clientConn{pkt: internal.NewPacketIO(serverutil.NewBufferedReadConn(server)), alloc: arena.NewAllocator(32), capability: mysql.ClientProtocol41}
	cc.pkt.SetSequence(2)
	done := make(chan error, 1)
	go func() { done <- cc.runDispatcherReadiness(context.Background()) }()
	initial := make([]byte, 11)
	_, err := io.ReadFull(client, initial)
	require.NoError(t, err)
	require.Equal(t, []byte{7, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0}, initial)
	for range 2 {
		_, err := client.Write([]byte{1, 0, 0, 0, mysql.ComPing})
		require.NoError(t, err)
		reply := make([]byte, 11)
		_, err = io.ReadFull(client, reply)
		require.NoError(t, err)
		require.Equal(t, []byte{7, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0}, reply)
	}
	_, err = client.Write([]byte{1, 0, 0, 0, mysql.ComQuit})
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.Nil(t, cc.getCtx())
}

func TestDispatcherReadinessWithProtectedRoot(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("ALTER USER 'root'@'%' IDENTIFIED BY 'readiness-test-secret'")
	tk.MustExec("SET GLOBAL init_connect = 'SELECT * FROM nonexistent_readiness_table'")
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	cfg.Socket = filepath.Join(t.TempDir(), "sql.sock")
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	srv.SetDomain(dom)
	defer srv.Close()
	listener, err := net.Listen("unix", cfg.Socket)
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, os.Chmod(cfg.Socket, 0o600))
	oldSocketOnly := SQLDispatcherSocketOnly
	oldHandoff := dispatcherFDHandoffEnabled.Swap(true)
	SQLDispatcherSocketOnly = true
	defer func() { SQLDispatcherSocketOnly = oldSocketOnly; dispatcherFDHandoffEnabled.Store(oldHandoff) }()

	extension.Reset()
	defer extension.Reset()
	var events []extension.ConnEventTp
	require.NoError(t, extension.Register("readiness-test", extension.WithSessionHandlerFactory(func() *extension.SessionHandler {
		return &extension.SessionHandler{OnConnectionEvent: func(tp extension.ConnEventTp, _ *extension.ConnEventInfo) { events = append(events, tp) }}
	})))
	require.NoError(t, extension.Setup())

	for _, tc := range []struct {
		name, marker, password string
		probe, query           bool
	}{
		{name: "ping_quit", marker: "v1", probe: true},
		{name: "query_rejected", marker: "v1", probe: true, query: true},
		{name: "missing_marker"},
		{name: "unknown_marker", marker: "v2"},
		{name: "ordinary_password", password: "readiness-test-secret", query: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events = nil
			before := tk.MustQuery("SELECT COUNT(*) FROM mysql.login_history").Rows()
			// Readiness must not depend on the login whitelist either.
			oldWhitelist := variable.EnableWhitelist.Swap(tc.probe)
			defer variable.EnableWhitelist.Store(oldWhitelist)
			done := make(chan *clientConn, 1)
			go func() {
				conn, acceptErr := listener.Accept()
				if acceptErr != nil {
					done <- nil
					return
				}
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				cc := srv.newConn(conn)
				cc.isUnixSocket, cc.peerHost = true, "localhost"
				srv.onConn(cc)
				done <- cc
			}()
			clientCfg := mysqldriver.NewConfig()
			clientCfg.Net, clientCfg.Addr, clientCfg.User = "unix", cfg.Socket, "root"
			clientCfg.Passwd = tc.password
			clientCfg.Timeout, clientCfg.ReadTimeout, clientCfg.WriteTimeout = 10*time.Second, 10*time.Second, 10*time.Second
			if tc.marker != "" {
				clientCfg.ConnectionAttributes = dispatcherReadinessAttr + ":" + tc.marker
			}
			connector, openErr := mysqldriver.NewConnector(clientCfg)
			require.NoError(t, openErr)
			db := sql.OpenDB(connector)
			db.SetMaxOpenConns(1)
			defer db.Close()
			pingErr := db.Ping()
			if tc.probe || tc.password != "" {
				require.NoError(t, pingErr)
				require.NoError(t, db.Ping())
				if tc.query {
					var value int
					conn, err := db.Conn(context.Background())
					require.NoError(t, err)
					queryErr := conn.QueryRowContext(context.Background(), "SELECT 1").Scan(&value)
					require.NoError(t, conn.Close())
					if tc.probe {
						require.Error(t, queryErr)
					} else {
						require.NoError(t, queryErr)
						require.Equal(t, 1, value)
					}
				}
			} else {
				var mysqlErr *mysqldriver.MySQLError
				require.ErrorAs(t, pingErr, &mysqlErr)
				require.Equal(t, uint16(mysql.ErrAccessDenied), mysqlErr.Number)
				require.Equal(t, [5]byte{'2', '8', '0', '0', '0'}, mysqlErr.SQLState)
			}
			require.NoError(t, db.Close())
			select {
			case cc := <-done:
				require.NotNil(t, cc)
				if tc.probe {
					require.Nil(t, cc.getCtx())
					require.Empty(t, events)
					require.Equal(t, before, tk.MustQuery("SELECT COUNT(*) FROM mysql.login_history").Rows())
				} else if tc.password != "" {
					require.Equal(t, []extension.ConnEventTp{extension.ConnConnected, extension.ConnHandshakeAccepted, extension.ConnDisconnected}, events)
				} else {
					require.Equal(t, []extension.ConnEventTp{extension.ConnConnected, extension.ConnHandshakeRejected, extension.ConnDisconnected}, events)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("connection did not exit")
			}
			require.Zero(t, srv.ConnectionCount())
		})
	}
}
