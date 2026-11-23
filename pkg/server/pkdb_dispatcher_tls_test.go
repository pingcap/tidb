// Copyright 2026 PingCAP, Inc.

package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"math/big"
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

func TestDispatcherTLSAuthenticationAndSessionState(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	for user, requirement := range map[string]string{
		"ssl": "SSL", "x509": "X509", "cipher": "CIPHER 'TLS_AES_128_GCM_SHA256'",
		"issuer": "ISSUER '/CN=dispatcher-ca'", "subject": "SUBJECT '/CN=dispatcher-client'",
		"wrong_cipher": "CIPHER 'TLS_AES_256_GCM_SHA384'", "wrong_issuer": "ISSUER '/CN=other'",
		"wrong_subject": "SUBJECT '/CN=other'",
	} {
		tk.MustExec("CREATE USER '" + user + "'@'%' REQUIRE " + requirement)
	}
	tk.MustExec("CREATE USER 'password'@'%' IDENTIFIED BY 'secret' REQUIRE SSL")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "dispatcher-client"}}
	ca := &x509.Certificate{Subject: pkix.Name{CommonName: "dispatcher-ca"}}
	der, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, key)
	require.NoError(t, err)
	encode := func(chains [][][]byte) string {
		data, err := json.Marshal(map[string]any{"version": tls.VersionTLS13, "cipher_suite": tls.TLS_AES_128_GCM_SHA256, "verified_chains": chains})
		require.NoError(t, err)
		return string(data)
	}
	tlsOnly, verified := encode(nil), encode([][][]byte{{der}})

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
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer tcp.Close()
	oldSocketOnly, oldHandoff := SQLDispatcherSocketOnly, dispatcherFDHandoffEnabled.Swap(true)
	defer func() { SQLDispatcherSocketOnly = oldSocketOnly; dispatcherFDHandoffEnabled.Store(oldHandoff) }()

	for _, tc := range []struct {
		name, user, state        string
		errorCode                uint16
		untrusted, tcp, insecure bool
	}{
		{name: "ssl", user: "ssl", state: tlsOnly},
		{name: "x509", user: "x509", state: verified},
		{name: "cipher", user: "cipher", state: verified},
		{name: "issuer", user: "issuer", state: verified},
		{name: "subject", user: "subject", state: verified},
		{name: "plaintext", user: "root"},
		{name: "ssl_plaintext", user: "ssl", errorCode: mysql.ErrAccessDenied},
		{name: "x509_without_certificate", user: "x509", state: tlsOnly, errorCode: mysql.ErrAccessDenied},
		{name: "wrong_cipher", user: "wrong_cipher", state: verified, errorCode: mysql.ErrAccessDenied},
		{name: "wrong_issuer", user: "wrong_issuer", state: verified, errorCode: mysql.ErrAccessDenied},
		{name: "wrong_subject", user: "wrong_subject", state: verified, errorCode: mysql.ErrAccessDenied},
		{name: "password_still_required", user: "password", state: verified, errorCode: mysql.ErrAccessDenied},
		{name: "ordinary_unix", user: "ssl", state: verified, untrusted: true, errorCode: mysql.ErrAccessDenied},
		{name: "ordinary_tcp", user: "ssl", state: verified, tcp: true, errorCode: mysql.ErrAccessDenied},
		{name: "unprotected_socket", user: "ssl", state: verified, insecure: true, errorCode: mysql.ErrAccessDenied},
		{name: "malformed_state", user: "root", state: "{", errorCode: mysql.ErrUnknown},
		{name: "malformed_certificate", user: "root", state: encode([][][]byte{{[]byte("bad")}}), errorCode: mysql.ErrUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			SQLDispatcherSocketOnly = !tc.untrusted
			mode := os.FileMode(0o600)
			if tc.insecure {
				mode = 0o660
			}
			require.NoError(t, os.Chmod(cfg.Socket, mode))
			ln := listener
			if tc.tcp {
				ln = tcp
			}
			done := make(chan *clientConn, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					done <- nil
					return
				}
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				cc := srv.newConn(conn)
				cc.isUnixSocket, cc.peerHost = !tc.tcp, "localhost"
				srv.onConn(cc)
				done <- cc
			}()
			conn, err := net.Dial(ln.Addr().Network(), ln.Addr().String())
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(15*time.Second)))
			io := internal.NewPacketIO(serverutil.NewBufferedReadConn(conn))
			_, err = io.ReadPacket()
			require.NoError(t, err)
			write := func(payload []byte) {
				require.NoError(t, io.WritePacket(append(make([]byte, 4), payload...)))
				require.NoError(t, io.Flush())
			}
			read := func() []byte { data, err := io.ReadPacket(); require.NoError(t, err); return data }
			capability := uint32(mysql.ClientProtocol41 | mysql.ClientSecureConnection | mysql.ClientPluginAuth | mysql.ClientConnectAtts)
			response := make([]byte, 32)
			binary.LittleEndian.PutUint32(response, capability)
			response[8] = mysql.DefaultCollationID
			response = append(response, tc.user...)
			response = append(response, 0, 0) // username terminator, empty password
			response = append(response, mysql.AuthNativePassword...)
			response = append(response, 0)
			var attrs []byte
			if tc.state != "" {
				attrs = dump.LengthEncodedString(attrs, []byte(dispatcherTLSAttr))
				attrs = dump.LengthEncodedString(attrs, []byte(tc.state))
			}
			response = dump.LengthEncodedString(response, attrs)
			write(response)
			response = read()
			if tc.errorCode != 0 {
				require.Equal(t, byte(mysql.ErrHeader), response[0])
				require.Equal(t, tc.errorCode, binary.LittleEndian.Uint16(response[1:3]))
			} else {
				require.Equal(t, byte(mysql.OKHeader), response[0])
				command := func(payload []byte) []byte { io.SetSequence(0); write(payload); return read() }
				checkStatus := func() {
					for name, value := range map[string]string{"Ssl_cipher": "TLS_AES_128_GCM_SHA256", "Ssl_version": "TLSv1.3"} {
						if tc.state == "" {
							value = ""
						}
						require.Equal(t, []byte{2}, command(append([]byte{mysql.ComQuery}, "SHOW SESSION STATUS LIKE '"+name+"'"...)))
						read()
						read() // column definitions
						require.Equal(t, byte(mysql.EOFHeader), read()[0])
						expected := dump.LengthEncodedString(nil, []byte(name))
						expected = dump.LengthEncodedString(expected, []byte(value))
						require.Equal(t, expected, read())
						require.Equal(t, byte(mysql.EOFHeader), read()[0])
					}
				}
				checkStatus()
				require.Equal(t, byte(mysql.OKHeader), command([]byte{mysql.ComResetConnection})[0])
				checkStatus()
				changeUser := append([]byte{mysql.ComChangeUser}, tc.user...)
				changeUser = append(changeUser, 0, 0, 0, mysql.DefaultCollationID, 0)
				changeUser = append(changeUser, mysql.AuthNativePassword...)
				changeUser = append(changeUser, 0)
				require.Equal(t, byte(mysql.OKHeader), command(changeUser)[0])
				checkStatus()
				io.SetSequence(0)
				write([]byte{mysql.ComQuit})
			}
			require.NoError(t, conn.Close())
			select {
			case cc := <-done:
				require.NotNil(t, cc)
				require.NotContains(t, cc.attrs, dispatcherTLSAttr)
			case <-time.After(15 * time.Second):
				t.Fatal("connection did not exit")
			}
		})
	}
}
