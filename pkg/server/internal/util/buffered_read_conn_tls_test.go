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

package util

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"hash"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestBufferedReadConnIsAliveTLSKeyUpdate(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	certificate := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}

	for _, testCase := range []struct {
		name string
		wrap func(net.Conn) net.Conn
	}{
		{"direct", func(conn net.Conn) net.Conn { return conn }},
		{"NetConn wrapper", func(conn net.Conn) net.Conn { return &netConnWrapper{conn} }},
		{"nested buffered connection", func(conn net.Conn) net.Conn { return NewBufferedReadConn(conn) }},
		{"opaque wrapper", func(conn net.Conn) net.Conn { return &embeddedConnWrapper{conn} }},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			clientRaw, serverRaw := net.Pipe()
			var workers sync.WaitGroup
			start := func(f func()) {
				workers.Add(1)
				go func() {
					defer workers.Done()
					f()
				}()
			}
			t.Cleanup(func() {
				// TLS Close can wait for the same output lock as the failing probe.
				// Closing the raw endpoints releases both TLS reads and writes.
				_ = clientRaw.Close()
				_ = serverRaw.Close()
				done := make(chan struct{})
				go func() { workers.Wait(); close(done) }()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("TLS fixture workers did not stop after closing the raw connections")
				}
			})

			transport := &tlsProbeTransport{Conn: serverRaw}
			var keyLog bytes.Buffer
			serverTLS := tls.Server(transport, &tls.Config{
				Certificates:           []tls.Certificate{certificate},
				MinVersion:             tls.VersionTLS13,
				MaxVersion:             tls.VersionTLS13,
				SessionTicketsDisabled: true,
				KeyLogWriter:           &keyLog,
			})
			clientTLS := tls.Client(clientRaw, &tls.Config{
				MinVersion:         tls.VersionTLS13,
				MaxVersion:         tls.VersionTLS13,
				InsecureSkipVerify: true, // The certificate belongs to this in-memory test peer.
			})
			require.NoError(t, clientRaw.SetDeadline(time.Now().Add(5*time.Second)))
			require.NoError(t, serverRaw.SetDeadline(time.Now().Add(5*time.Second)))
			handshakes := make(chan error, 2)
			start(func() { handshakes <- serverTLS.Handshake() })
			start(func() { handshakes <- clientTLS.Handshake() })
			for range 2 {
				select {
				case err := <-handshakes:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("TLS handshake did not finish")
				}
			}
			require.NoError(t, clientRaw.SetDeadline(time.Time{}))
			require.NoError(t, serverRaw.SetDeadline(time.Time{}))

			// No application records have been sent, so both sequence numbers are
			// zero. The initial traffic IV is therefore the AEAD nonce directly.
			suite := serverTLS.ConnectionState().CipherSuite
			clientCipher, clientIV := tlsProbeCipher(t, suite, keyLog.String(), "CLIENT_TRAFFIC_SECRET_0")
			serverCipher, serverIV := tlsProbeCipher(t, suite, keyLog.String(), "SERVER_TRAFFIC_SECRET_0")
			// RFC 8446 sections 4.6.3 and 5.2: KeyUpdate(update_requested),
			// followed by the encrypted inner handshake content type.
			request := []byte{24, 0, 0, 1, 1, 22}
			header := []byte{23, 3, 3, 0, byte(len(request) + clientCipher.Overhead())}
			transport.prefix = clientCipher.Seal(header, clientIV, request, header)
			transport.writeAttempted = make(chan []byte, 1)

			conn := NewBufferedReadConn(testCase.wrap(serverTLS))
			writeDeadline := time.Now().Add(10 * time.Second)
			require.NoError(t, conn.SetWriteDeadline(writeDeadline))
			probeDone := make(chan int, 1)
			start(func() { probeDone <- conn.IsAlive() })
			select {
			case alive := <-probeDone:
				require.Equal(t, -1, alive, "a TLS connection over a pipe has no socket liveness probe")
			case <-time.After(time.Second):
				t.Fatal("IsAlive blocked while TLS tried to write a KeyUpdate response")
			}
			transport.deadlineMu.Lock()
			writeDeadlines := append([]time.Time(nil), transport.writeDeadlines...)
			transport.deadlineMu.Unlock()
			require.Equal(t, []time.Time{writeDeadline}, writeDeadlines,
				"the liveness probe must not change the caller's write deadline")
			select {
			case <-transport.writeAttempted:
				t.Fatal("IsAlive tried to generate a TLS response")
			default:
			}

			// Prove that the queued record really causes a KeyUpdate response,
			// even with an expired read deadline. net.Pipe provides output
			// backpressure because the client never reads that response.
			require.NoError(t, serverRaw.SetReadDeadline(time.Now().Add(-time.Second)))
			readDone := make(chan error, 1)
			start(func() {
				_, err := serverTLS.Read(make([]byte, 1))
				readDone <- err
			})
			var response []byte
			select {
			case response = <-transport.writeAttempted:
			case <-time.After(time.Second):
				t.Fatal("the queued KeyUpdate did not cause a TLS response")
			}
			require.Greater(t, len(response), 5)
			require.Equal(t, []byte{23, 3, 3}, response[:3])
			plaintext, err := serverCipher.Open(nil, serverIV, response[5:], response[:5])
			require.NoError(t, err)
			require.Equal(t, []byte{24, 0, 0, 1, 0, 22}, plaintext,
				"the blocked TLS write must contain KeyUpdate(update_not_requested), not an alert")
			select {
			case err := <-readDone:
				t.Fatalf("TLS Read escaped output backpressure despite the unread response: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
		})
	}
}

// tlsProbeTransport delivers an already-buffered input record after the real
// handshake. This removes a race with the probe's short read deadline without
// replacing any TLS behavior. Its writes still go to an actual net.Pipe.
type tlsProbeTransport struct {
	net.Conn
	prefix         []byte
	writeAttempted chan []byte
	deadlineMu     sync.Mutex
	writeDeadlines []time.Time
}

func (conn *tlsProbeTransport) Read(p []byte) (int, error) {
	if len(conn.prefix) != 0 {
		n := copy(p, conn.prefix)
		conn.prefix = conn.prefix[n:]
		return n, nil
	}
	return conn.Conn.Read(p)
}

func (conn *tlsProbeTransport) Write(p []byte) (int, error) {
	if conn.writeAttempted != nil {
		select {
		case conn.writeAttempted <- append([]byte(nil), p...):
		default:
		}
	}
	return conn.Conn.Write(p)
}

func (conn *tlsProbeTransport) SetWriteDeadline(deadline time.Time) error {
	conn.deadlineMu.Lock()
	conn.writeDeadlines = append(conn.writeDeadlines, deadline)
	conn.deadlineMu.Unlock()
	return conn.Conn.SetWriteDeadline(deadline)
}

func (conn *tlsProbeTransport) SetDeadline(deadline time.Time) error {
	conn.deadlineMu.Lock()
	conn.writeDeadlines = append(conn.writeDeadlines, deadline)
	conn.deadlineMu.Unlock()
	return conn.Conn.SetDeadline(deadline)
}

// tlsProbeCipher derives only the initial record key and IV needed by this
// fixture, using the public NSS key log and RFC 8446 section 7.3.
func tlsProbeCipher(t *testing.T, suite uint16, keyLog, label string) (cipher.AEAD, []byte) {
	t.Helper()
	var secret []byte
	for line := range strings.SplitSeq(keyLog, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[0] == label {
			var err error
			secret, err = hex.DecodeString(fields[2])
			require.NoError(t, err)
			break
		}
	}
	require.NotEmpty(t, secret, "TLS key log is missing %s", label)
	var hashFunc func() hash.Hash = sha256.New
	keySize := 16
	switch suite {
	case tls.TLS_AES_128_GCM_SHA256:
	case tls.TLS_AES_256_GCM_SHA384:
		hashFunc, keySize = sha512.New384, 32
	case tls.TLS_CHACHA20_POLY1305_SHA256:
		keySize = chacha20poly1305.KeySize
	default:
		t.Fatalf("unsupported TLS 1.3 cipher suite: %x", suite)
	}
	expand := func(label string, length int) []byte {
		label = "tls13 " + label
		info := append([]byte{byte(length >> 8), byte(length), byte(len(label))}, label...)
		info = append(info, 0) // Empty HKDF context.
		value, err := hkdf.Expand(hashFunc, secret, string(info), length)
		require.NoError(t, err)
		return value
	}
	key, iv := expand("key", keySize), expand("iv", 12)
	if suite == tls.TLS_CHACHA20_POLY1305_SHA256 {
		aead, err := chacha20poly1305.New(key)
		require.NoError(t, err)
		return aead, iv
	}
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	aead, err := cipher.NewGCM(block)
	require.NoError(t, err)
	return aead, iv
}
