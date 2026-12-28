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

package testutil

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// NewTCPConnPair returns connected loopback sockets, closed during test cleanup.
func NewTCPConnPair(t testing.TB) (client, server net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() {
		require.NoError(t, listener.Close())
	}()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	client, err = net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	server = <-accepted
	require.NotNil(t, server)
	t.Cleanup(func() { _ = server.Close() })
	return client, server
}

// NewTLSConnPair returns a handshaken TLS pair with deadlines cleared. Cleanup
// closes the underlying TCP sockets, so tests explicitly control close_notify.
func NewTLSConnPair(t testing.TB) (clientTLS, serverTLS *tls.Conn) {
	t.Helper()
	client, server := NewTCPConnPair(t)
	return HandshakeTLS(t, client, server, 0)
}

// HandshakeTLS establishes TLS over the supplied transports, optionally pinning the protocol version.
func HandshakeTLS(t testing.TB, client, server net.Conn, version uint16) (clientTLS, serverTLS *tls.Conn) {
	t.Helper()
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
		MinVersion:   version,
		MaxVersion:   version,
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
