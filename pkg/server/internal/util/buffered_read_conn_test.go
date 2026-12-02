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
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTCPConnPair(t testing.TB) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	serverCh := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		serverCh <- c
	}()

	client, err = net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	server = <-serverCh
	require.NotNil(t, server)

	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

func newTLSConnPair(t testing.TB) (clientTLS, serverTLS *tls.Conn) {
	t.Helper()
	client, server := newTCPConnPair(t)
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
	parsedCertificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(parsedCertificate)

	serverTLS = tls.Server(server, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: privateKey}},
	})
	clientTLS = tls.Client(client, &tls.Config{RootCAs: roots, ServerName: "localhost"})
	serverHandshake := make(chan error, 1)
	go func() { serverHandshake <- serverTLS.Handshake() }()
	require.NoError(t, clientTLS.Handshake())
	require.NoError(t, <-serverHandshake)
	return clientTLS, serverTLS
}

// startReadActions keeps all buffered reads on the connection's one reader.
func startReadActions(t *testing.T, conn *BufferedReadConn) chan func() {
	t.Helper()
	actions := make(chan func())
	require.True(t, conn.StartReadLoop(func() {
		for {
			select {
			case action := <-actions:
				action()
			case <-conn.Done():
				return
			}
		}
	}))
	t.Cleanup(func() { _ = conn.Close() })
	return actions
}

func runReadAction(t *testing.T, actions chan func(), action func()) {
	t.Helper()
	done := make(chan struct{})
	select {
	case actions <- func() { action(); close(done) }:
	case <-time.After(time.Second):
		t.Fatal("reader did not accept an action")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reader did not complete an action")
	}
}

func TestBufferedReadConnIsAlive(t *testing.T) {
	client, server := newTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	require.Equal(t, -1, conn.IsAlive())
	actions := startReadActions(t, conn)
	require.Equal(t, 1, conn.IsAlive())
	require.False(t, conn.StartReadLoop(func() { t.Error("reader started twice") }))

	payload := []byte("ping")
	_, err := client.Write(payload)
	require.NoError(t, err)
	var got []byte
	runReadAction(t, actions, func() {
		got = make([]byte, len(payload))
		_, err = io.ReadFull(conn, got)
	})
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.Equal(t, 1, conn.IsAlive())

	require.NoError(t, client.Close())
	runReadAction(t, actions, func() { _, err = conn.Peek(1) })
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 0, conn.IsAlive())
}

func TestBufferedReadConnIsAliveAfterTLSClose(t *testing.T) {
	clientTLS, serverTLS := newTLSConnPair(t)
	conn := NewBufferedReadConn(serverTLS)
	actions := startReadActions(t, conn)
	pending := []byte("next command")
	_, err := clientTLS.Write(pending)
	require.NoError(t, err)
	require.NoError(t, clientTLS.CloseWrite())

	// Prefetch without consuming protocol bytes until the TLS close_notify.
	var buffered int
	runReadAction(t, actions, func() {
		for conn.Buffered() < conn.Size() {
			if _, err = conn.Peek(conn.Buffered() + 1); err != nil {
				break
			}
		}
		buffered = conn.Buffered()
	})
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 0, conn.IsAlive())
	require.Equal(t, len(pending), buffered)

	var got []byte
	runReadAction(t, actions, func() {
		got = make([]byte, len(pending))
		_, err = io.ReadFull(conn, got)
	})
	require.NoError(t, err)
	require.Equal(t, pending, got)
	runReadAction(t, actions, func() { _, err = conn.Read(make([]byte, 1)) })
	require.ErrorIs(t, err, io.EOF, "Peek must preserve EOF after buffered bytes are consumed")
}

type errorAfterDataConn struct {
	net.Conn
	err   error
	reads int
}

func (conn *errorAfterDataConn) Read(data []byte) (int, error) {
	conn.reads++
	if conn.reads > 1 {
		return 0, errors.New("read after a terminal transport error")
	}
	return copy(data, "pending"), conn.err
}

func TestBufferedReadConnPreservesPeekError(t *testing.T) {
	_, server := newTCPConnPair(t)
	terminal := errors.New("terminal transport error")
	underlying := &errorAfterDataConn{Conn: server, err: terminal}
	conn := NewBufferedReadConn(underlying)
	actions := startReadActions(t, conn)
	var got []byte
	var err error
	runReadAction(t, actions, func() { got, err = conn.Peek(8) })
	require.ErrorIs(t, err, terminal)
	require.Equal(t, "pending", string(got))
	require.Equal(t, 0, conn.IsAlive())
	runReadAction(t, actions, func() { got, err = conn.Peek(8) })
	require.ErrorIs(t, err, terminal)
	require.Equal(t, "pending", string(got))
	runReadAction(t, actions, func() {
		got = make([]byte, 7)
		_, err = io.ReadFull(conn, got)
	})
	require.NoError(t, err)
	require.Equal(t, "pending", string(got))
	runReadAction(t, actions, func() { _, err = conn.Read(make([]byte, 1)) })
	require.ErrorIs(t, err, terminal)
	require.Equal(t, 1, underlying.reads, "Peek must not discard the terminal error")
}

func TestBufferedReadConnReadLoopPreservesDataAndDeadline(t *testing.T) {
	for _, transport := range []string{"tcp", "tls"} {
		t.Run(transport, func(t *testing.T) {
			var client, server net.Conn
			if transport == "tls" {
				client, server = newTLSConnPair(t)
			} else {
				client, server = newTCPConnPair(t)
			}
			conn := NewBufferedReadConn(server)
			first := []byte("buffered before the read loop starts")
			_, err := client.Write(first)
			require.NoError(t, err)
			_, err = conn.Peek(len(first))
			require.NoError(t, err)
			actions := startReadActions(t, conn)
			var got []byte
			runReadAction(t, actions, func() {
				got = make([]byte, len(first))
				_, err = io.ReadFull(conn, got)
			})
			require.NoError(t, err)
			require.Equal(t, first, got)

			require.NoError(t, conn.SetReadDeadline(time.Now()))
			runReadAction(t, actions, func() { _, err = conn.Peek(1) })
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, 1, conn.IsAlive(), "a wakeup timeout does not mean the peer is dead")

			require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
			second := []byte("following packet")
			_, err = client.Write(second)
			require.NoError(t, err)
			runReadAction(t, actions, func() {
				got = make([]byte, len(second))
				_, err = io.ReadFull(conn, got)
			})
			require.NoError(t, err)
			require.Equal(t, second, got)

			require.NoError(t, conn.SetDeadline(time.Now()))
			runReadAction(t, actions, func() { _, err = conn.Read(make([]byte, 1)) })
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, 1, conn.IsAlive())
		})
	}
}

func TestBufferedReadConnInterruptRead(t *testing.T) {
	for _, beforeStart := range []bool{false, true} {
		t.Run(map[bool]string{false: "running", true: "before start"}[beforeStart], func(t *testing.T) {
			client, server := newTCPConnPair(t)
			conn := NewBufferedReadConn(server)
			_, err := client.Write([]byte("pending"))
			require.NoError(t, err)
			_, err = conn.Peek(1)
			require.NoError(t, err)
			if beforeStart {
				conn.InterruptRead()
			}
			actions := startReadActions(t, conn)
			conn.InterruptRead()
			require.ErrorIs(t, conn.SetReadDeadline(time.Time{}), os.ErrDeadlineExceeded)
			require.ErrorIs(t, conn.SetReadDeadline(time.Now().Add(time.Hour)), os.ErrDeadlineExceeded)
			runReadAction(t, actions, func() { _, err = conn.Read(make([]byte, 1)) })
			require.ErrorIs(t, err, os.ErrDeadlineExceeded, "interrupt must also reject buffered bytes")
			runReadAction(t, actions, func() { _, err = conn.Peek(1) })
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		})
	}

	t.Run("blocked read", func(t *testing.T) {
		_, server := newTCPConnPair(t)
		conn := NewBufferedReadConn(server)
		started := make(chan struct{})
		result := make(chan error, 1)
		require.True(t, conn.StartReadLoop(func() {
			close(started)
			_, err := conn.Read(make([]byte, 1))
			result <- err
		}))
		t.Cleanup(func() { _ = conn.Close() })
		<-started
		conn.InterruptRead()
		select {
		case err := <-result:
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		case <-time.After(time.Second):
			t.Fatal("interrupt did not unblock the network read")
		}
	})
}

func TestBufferedReadConnPrefetchIsBounded(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	conn := NewBufferedReadConn(server)
	actions := startReadActions(t, conn)
	payload := bytes.Repeat([]byte("x"), conn.Size()+1)
	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write(payload)
		writeDone <- err
		_ = client.Close()
	}()
	var err error
	var buffered int
	runReadAction(t, actions, func() {
		for conn.Buffered() < conn.Size() {
			if _, err = conn.Peek(conn.Buffered() + 1); err != nil {
				break
			}
		}
		buffered = conn.Buffered()
	})
	require.NoError(t, err)
	require.Equal(t, DefaultReaderSize, buffered)
	select {
	case <-writeDone:
		t.Fatal("prefetch exceeded the fixed buffer capacity")
	default:
	}
	runReadAction(t, actions, func() { _, err = conn.Peek(conn.Size() + 1) })
	require.ErrorIs(t, err, bufio.ErrBufferFull)
	require.Equal(t, 1, conn.IsAlive(), "buffer capacity is not a connection error")
	var got []byte
	runReadAction(t, actions, func() { got, err = io.ReadAll(conn) })
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.NoError(t, <-writeDone)
	require.Equal(t, 0, conn.IsAlive())
}

func TestBufferedReadConnConcurrentReadAndIsAlive(t *testing.T) {
	client, server := newTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	readDone := make(chan error, 1)
	require.True(t, conn.StartReadLoop(func() {
		_, err := io.Copy(io.Discard, conn)
		readDone <- err
	}))
	t.Cleanup(func() { _ = conn.Close() })
	payload := bytes.Repeat([]byte("x"), 4096)
	for range 100 {
		require.Equal(t, 1, conn.IsAlive())
		_, err := client.Write(payload)
		require.NoError(t, err)
	}
	require.NoError(t, client.Close())
	select {
	case err := <-readDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("reader did not observe EOF")
	}
	require.Equal(t, 0, conn.IsAlive())
}

type blockedReadConn struct {
	net.Conn
	readStarted   chan struct{}
	releaseRead   chan struct{}
	closeReturned chan struct{}
}

func (c *blockedReadConn) Read(b []byte) (int, error) {
	close(c.readStarted)
	<-c.releaseRead
	return c.Conn.Read(b)
}

func (c *blockedReadConn) Close() error {
	err := c.Conn.Close()
	close(c.closeReturned)
	return err
}

func TestBufferedReadConnCloseWaitsForReadLoop(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	underlying := &blockedReadConn{
		Conn:          server,
		readStarted:   make(chan struct{}),
		releaseRead:   make(chan struct{}),
		closeReturned: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(underlying.releaseRead) }) }
	defer release()
	conn := NewBufferedReadConn(underlying)
	require.True(t, conn.StartReadLoop(func() { _, _ = conn.Peek(1) }))
	select {
	case <-underlying.readStarted:
	case <-time.After(time.Second):
		t.Fatal("network reader did not start")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.Close() }()
	select {
	case <-underlying.closeReturned:
	case <-time.After(time.Second):
		t.Fatal("underlying connection was not closed")
	}
	select {
	case <-conn.Done():
	default:
		t.Fatal("Close did not signal packet waiters")
	}
	select {
	case <-closeDone:
		t.Fatal("Close returned before the network reader exited")
	default:
	}
	release()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not wait for the network reader to exit")
	}
	require.Equal(t, 0, conn.IsAlive())
}

func TestBufferedReadConnStartReadLoopAfterClose(t *testing.T) {
	_, server := newTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	require.NoError(t, conn.Close())
	require.False(t, conn.StartReadLoop(func() { t.Error("closed connection started a reader") }))
	require.Equal(t, 0, conn.IsAlive())
	_, err := conn.Peek(1)
	require.ErrorIs(t, err, net.ErrClosed)
}
