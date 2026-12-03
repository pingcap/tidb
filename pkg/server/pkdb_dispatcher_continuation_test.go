// Copyright 2026 PingCAP, Inc.

package server

import (
	"bytes"
	"encoding/binary"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal"
	"github.com/pingcap/tidb/pkg/server/internal/dump"
	serverutil "github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestDispatcherContinuationInitializesPublicSessionOnce(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE TABLE test.init_audit (id INT)")
	tk.MustExec("CREATE USER 'continuation'@'%'")
	tk.MustExec("CREATE USER 'password'@'%' IDENTIFIED BY 'secret'")
	tk.MustExec("GRANT INSERT ON test.init_audit TO 'continuation'@'%'")
	tk.MustExec("SET GLOBAL init_connect='INSERT INTO test.init_audit VALUES (1)'")
	defer tk.MustExec("SET GLOBAL init_connect=''")
	tk.MustExec("SET GLOBAL tidbx_execution_engine='auto'")
	defer tk.MustExec("SET GLOBAL tidbx_execution_engine='v1'")

	// Keep the UDS path below sockaddr_un's limit, including in CI's TMPDIR.
	dir, err := os.MkdirTemp("", "continuation-")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	cfg := serverutil.NewTestConfig()
	cfg.Port, cfg.Status.StatusPort = 0, 0
	cfg.Status.ReportStatus = false
	cfg.Socket = filepath.Join(dir, "sql.sock")
	srv, err := NewServer(cfg, NewTiDBDriver(store))
	require.NoError(t, err)
	srv.SetDomain(dom)
	defer srv.Close()
	uds, err := net.Listen("unix", cfg.Socket)
	require.NoError(t, err)
	defer uds.Close()
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer tcp.Close()
	oldSocketOnly, oldHandoff := SQLDispatcherSocketOnly, dispatcherFDHandoffEnabled.Swap(true)
	defer func() { SQLDispatcherSocketOnly = oldSocketOnly; dispatcherFDHandoffEnabled.Store(oldHandoff) }()

	for _, tc := range []struct {
		name, marker, user      string
		ordinary, tcp, insecure bool
		rows                    string
		errorCode               uint16
	}{
		{name: "first_login", rows: "1"},
		{name: "continuation", marker: "v1", rows: "0"},
		{name: "unknown_marker", marker: "v2", rows: "1"},
		{name: "ordinary_socket", marker: "v1", ordinary: true, rows: "1"},
		{name: "ordinary_tcp", marker: "v1", tcp: true, rows: "1"},
		{name: "unprotected_socket", marker: "v1", insecure: true, rows: "1"},
		{name: "password_required", marker: "v1", user: "password", rows: "0", errorCode: mysql.ErrAccessDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk.MustExec("TRUNCATE TABLE test.init_audit")
			SQLDispatcherSocketOnly = !tc.ordinary
			mode := os.FileMode(0o600)
			if tc.insecure {
				mode = 0o660
			}
			require.NoError(t, os.Chmod(cfg.Socket, mode))
			listener := uds
			if tc.tcp {
				listener = tcp
			}
			conn, err := net.Dial(listener.Addr().Network(), listener.Addr().String())
			require.NoError(t, err)
			done := make(chan struct{})
			go func() {
				defer close(done)
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				cc := srv.newConn(conn)
				cc.isUnixSocket, cc.peerHost = !tc.tcp, "localhost"
				srv.onConn(cc)
			}()
			defer func() {
				_ = conn.Close()
				select {
				case <-done:
				case <-time.After(15 * time.Second):
					t.Error("connection did not exit during cleanup")
				}
			}()
			require.NoError(t, conn.SetDeadline(time.Now().Add(15*time.Second)))
			packet := internal.NewPacketIO(serverutil.NewBufferedReadConn(conn))
			greeting, err := packet.ReadPacket()
			require.NoError(t, err)
			pos := bytes.IndexByte(greeting[1:], 0) + 1 + 1 + 4 + 8 + 1
			advertised := uint32(binary.LittleEndian.Uint16(greeting[pos:])) | uint32(binary.LittleEndian.Uint16(greeting[pos+5:]))<<16
			response := make([]byte, 32)
			binary.LittleEndian.PutUint32(response, mysql.ClientProtocol41|mysql.ClientSecureConnection|mysql.ClientPluginAuth|mysql.ClientConnectAtts)
			response[8] = mysql.DefaultCollationID
			user := tc.user
			if user == "" {
				user = "continuation"
			}
			response = append(response, user...)
			response = append(response, 0, 0)
			response = append(response, mysql.AuthNativePassword...)
			response = append(response, 0)
			attrs := dump.LengthEncodedString(nil, []byte("tidbx_execution_engine"))
			attrs = dump.LengthEncodedString(attrs, []byte("v1"))
			if tc.marker != "" {
				attrs = dump.LengthEncodedString(attrs, []byte("tidbx_session_continuation"))
				attrs = dump.LengthEncodedString(attrs, []byte(tc.marker))
			}
			response = dump.LengthEncodedString(response, attrs)
			require.NoError(t, packet.WritePacket(append(make([]byte, 4), response...)))
			require.NoError(t, packet.Flush())
			response, err = packet.ReadPacket()
			require.NoError(t, err)
			if tc.errorCode != 0 {
				require.Equal(t, byte(mysql.ErrHeader), response[0])
				require.Equal(t, tc.errorCode, binary.LittleEndian.Uint16(response[1:3]))
			} else {
				require.Equal(t, byte(mysql.OKHeader), response[0])
				// An alias bypasses the canonical-query dispatcher shortcut.
				packet.SetSequence(0)
				query := append([]byte{mysql.ComQuery}, "SELECT @@SESSION.tidbx_execution_engine AS owner"...)
				require.NoError(t, packet.WritePacket(append(make([]byte, 4), query...)))
				require.NoError(t, packet.Flush())
				for range 3 { // column count, definition, EOF
					_, err = packet.ReadPacket()
					require.NoError(t, err)
				}
				row, err := packet.ReadPacket()
				require.NoError(t, err)
				owner := "auto"
				if !tc.ordinary && !tc.tcp && !tc.insecure {
					owner = "v1"
				}
				require.Equal(t, dump.LengthEncodedString(nil, []byte(owner)), row)
				_, err = packet.ReadPacket()
				require.NoError(t, err)
			}
			require.NoError(t, conn.Close())
			select {
			case <-done:
			case <-time.After(15 * time.Second):
				t.Fatal("connection did not exit")
			}
			require.Equal(t, tc.rows, tk.MustQuery("SELECT COUNT(*) FROM test.init_audit").Rows()[0][0])
			require.Equal(t, !tc.ordinary && !tc.tcp && !tc.insecure, advertised&(1<<30) != 0)
		})
	}
}
