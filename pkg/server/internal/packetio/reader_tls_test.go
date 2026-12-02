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

package packetio

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal/util"
	"github.com/stretchr/testify/require"
)

func newReaderTLSConnPair(t *testing.T) (clientTLS, serverTLS *tls.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	server := <-accepted
	require.NotNil(t, server)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, publicKey, privateKey)
	require.NoError(t, err)
	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	serverTLS = tls.Server(server, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: privateKey}},
	})
	clientTLS = tls.Client(client, &tls.Config{RootCAs: roots, ServerName: "localhost"})
	require.NoError(t, serverTLS.SetDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, clientTLS.SetDeadline(time.Now().Add(5*time.Second)))
	serverHandshake := make(chan error, 1)
	go func() { serverHandshake <- serverTLS.Handshake() }()
	require.NoError(t, clientTLS.Handshake())
	require.NoError(t, <-serverHandshake)
	require.NoError(t, serverTLS.SetDeadline(time.Time{}))
	require.NoError(t, clientTLS.SetDeadline(time.Time{}))
	return clientTLS, serverTLS
}

type observedTLSReadConn struct {
	net.Conn
	reads   atomic.Int64
	reading atomic.Bool
}

func (conn *observedTLSReadConn) Read(data []byte) (int, error) {
	conn.reading.Store(true)
	conn.reads.Add(1)
	defer conn.reading.Store(false)
	return conn.Conn.Read(data)
}

func TestPacketIOReadLoopTLSCommands(t *testing.T) {
	for _, compression := range []int{mysql.CompressionNone, mysql.CompressionZlib, mysql.CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			clientTLS, serverTLS := newReaderTLSConnPair(t)
			observed := &observedTLSReadConn{Conn: serverTLS}
			conn := util.NewBufferedReadConn(observed)
			t.Cleanup(func() { _ = conn.Close() })
			p := New(conn)
			peer := New(util.NewBufferedReadConn(clientTLS))
			if compression != mysql.CompressionNone {
				p.SetCompressionAlgorithm(compression)
				peer.SetCompressionAlgorithm(compression)
			}
			p.SetReadTimeout(time.Second)
			peer.SetReadTimeout(time.Second)
			p.StartReadLoop()
			response := []byte{mysql.OKHeader, 0, 0, 2, 0, 0, 0}
			for i := range 64 {
				require.Eventually(t, observed.reading.Load, time.Second, time.Millisecond)
				previousReads := observed.reads.Load()
				query := fmt.Sprintf("select %d", i)
				require.NoError(t, peer.WritePacket(append([]byte{0, 0, 0, 0, mysql.ComQuery}, query...)))
				require.NoError(t, peer.Flush())
				// Wait for idle prefetch to buffer the command and block in its
				// next transport read. ReadCommand must wake that TLS read.
				require.Eventually(t, func() bool {
					return observed.reads.Load() > previousReads && observed.reading.Load()
				}, time.Second, time.Millisecond)
				command, err := p.ReadCommand()
				require.NoError(t, err)
				require.Equal(t, mysql.ComQuery, command.Type)
				require.Equal(t, query, string(command.Data))
				require.Equal(t, uint8(1), p.Sequence())
				require.NoError(t, p.WritePacket(append(make([]byte, 4), response...)))
				require.NoError(t, p.Flush())
				got, err := peer.ReadPacket()
				require.NoError(t, err)
				require.Equal(t, response, got)
				p.SetSequence(0)
				p.SetCompressedSequence(0)
				peer.SetSequence(0)
				peer.SetCompressedSequence(0)
			}
			require.Equal(t, 1, conn.IsAlive(), "idle wakeups must not mark the TLS connection dead")
		})
	}
}

func TestPacketIOReadLoopTLSCloseAfterReadDeadline(t *testing.T) {
	clientTLS, serverTLS := newReaderTLSConnPair(t)
	conn := util.NewBufferedReadConn(serverTLS)
	t.Cleanup(func() { _ = conn.Close() })
	p := New(conn)
	peer := New(util.NewBufferedReadConn(clientTLS))
	const readTimeout = 20 * time.Millisecond
	p.SetReadTimeout(readTimeout)
	p.StartReadLoop()
	require.NoError(t, peer.WritePacket([]byte{0, 0, 0, 0, mysql.ComPing}))
	require.NoError(t, peer.Flush())
	command, err := p.ReadCommand()
	require.NoError(t, err)
	require.Equal(t, mysql.ComPing, command.Type)

	// Simulate statement execution lasting beyond the last packet deadline.
	// An uncleared deadline would stop idle prefetch before close_notify arrives.
	time.Sleep(3 * readTimeout)
	peer.SetSequence(0)
	pending := "select 42"
	require.NoError(t, peer.WritePacket(append([]byte{0, 0, 0, 0, mysql.ComQuery}, pending...)))
	require.NoError(t, peer.Flush())
	// CloseWrite sends only TLS close_notify; the underlying TCP connection
	// stays open until test cleanup, so observing a TCP FIN cannot pass this test.
	require.NoError(t, clientTLS.CloseWrite())
	require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, 2*time.Second, time.Millisecond)

	p.SetSequence(0)
	command, err = p.ReadCommand()
	require.NoError(t, err)
	require.Equal(t, mysql.ComQuery, command.Type)
	require.Equal(t, pending, string(command.Data))
	_, err = p.ReadCommand()
	require.ErrorIs(t, err, io.EOF)
}
