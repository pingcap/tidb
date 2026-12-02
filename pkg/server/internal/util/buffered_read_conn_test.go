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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func newTCPConnPair(t *testing.T) (client, server net.Conn) {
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

func TestBufferedReadConnFieldAlignment(t *testing.T) {
	// Keep each connection in the 80-byte allocation class and stop scanning
	// connReadLoop for pointers after its first 88 bytes.
	t.Run("connection size", func(t *testing.T) {
		require.Equal(t, uintptr(80), unsafe.Sizeof(BufferedReadConn{}))
	})
	t.Run("read loop pointer data", func(t *testing.T) {
		require.Equal(t, uintptr(88), unsafe.Offsetof(connReadLoop{}.pending)+unsafe.Sizeof(uintptr(0)))
	})
}

func TestBufferedReadConnIsAlive(t *testing.T) {
	client, server := newTCPConnPair(t)
	c := NewBufferedReadConn(server)
	require.Equal(t, -1, c.IsAlive(), "liveness is unknown before the read loop starts")
	c.StartReadLoop()
	t.Cleanup(func() { _ = c.Close() })
	require.Equal(t, 1, c.IsAlive(), "an idle but connected peer must be alive")

	// The reader must preserve pending protocol bytes while reporting liveness.
	payload := []byte("ping")
	_, err := client.Write(payload)
	require.NoError(t, err)
	require.Equal(t, 1, c.IsAlive(), "a peer with pending data must be alive")
	buf := make([]byte, len(payload))
	_, err = io.ReadFull(c, buf)
	require.NoError(t, err)
	require.Equal(t, payload, buf, "the reader must preserve protocol bytes")

	// A closed peer must be reported as not alive.
	require.NoError(t, client.Close())
	require.Eventually(t, func() bool { return c.IsAlive() == 0 }, 2*time.Second, 10*time.Millisecond,
		"a closed peer must be reported as not alive")

	t.Run("full read ahead", func(t *testing.T) {
		client, server := net.Pipe()
		conn := NewBufferedReadConn(server)
		conn.StartReadLoop()
		defer client.Close()
		defer conn.Close()

		writeDone := make(chan error, 1)
		go func() {
			_, err := client.Write(make([]byte, 4*DefaultReaderSize))
			writeDone <- err
		}()
		loop := conn.readLoop.Load()
		require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
		require.NoError(t, <-writeDone)
		require.NoError(t, client.Close())
		require.Equal(t, 1, conn.IsAlive(), "a full read-ahead buffer delays EOF detection")

		buf := make([]byte, DefaultReaderSize)
		_, err := io.ReadFull(conn, buf)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
	})
}

func TestBufferedReadConnIsAliveAfterTLSClose(t *testing.T) {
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

	serverTLS := tls.Server(server, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: privateKey}},
	})
	clientTLS := tls.Client(client, &tls.Config{RootCAs: roots, ServerName: "localhost"})
	serverHandshake := make(chan error, 1)
	go func() { serverHandshake <- serverTLS.Handshake() }()
	require.NoError(t, clientTLS.Handshake())
	require.NoError(t, <-serverHandshake)

	conn := NewBufferedReadConn(serverTLS)
	conn.StartReadLoop()
	t.Cleanup(func() { _ = conn.Close() })
	require.Equal(t, 1, conn.IsAlive())
	pending := []byte("next command")
	_, err = clientTLS.Write(pending)
	require.NoError(t, err)
	require.NoError(t, clientTLS.CloseWrite())
	require.Eventually(t, func() bool { return conn.IsAlive() == 0 },
		2*time.Second, 10*time.Millisecond,
		"a TLS close_notify must be observed without a packet read")
	got := make([]byte, len(pending))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, pending, got)
	_, err = conn.Read(got)
	require.ErrorIs(t, err, io.EOF)
}

func TestBufferedReadConnReadLoopPreservesDataAndDeadline(t *testing.T) {
	client, server := newTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	first := []byte("buffered before the read loop starts")
	_, err := client.Write(first)
	require.NoError(t, err)
	_, err = conn.rb.Peek(len(first))
	require.NoError(t, err)

	conn.StartReadLoop()
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	got := make([]byte, len(first))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, first, got)

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(20*time.Millisecond)))
	_, err = conn.Read(got)
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
	require.Equal(t, 1, conn.IsAlive(), "a handler timeout must not stop the network reader")

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	second := []byte("following packet")
	_, err = client.Write(second)
	require.NoError(t, err)
	got = make([]byte, len(second))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, second, got)

	require.NoError(t, conn.SetDeadline(time.Now()))
	_, err = conn.Read(got)
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
	require.Equal(t, 1, conn.IsAlive(), "a combined deadline must not stop the network reader")

	// An interrupt must let a pending packet read return without waiting for peer data.
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Hour)))
	readWaiting := make(chan struct{})
	conn.readLoop.Load().beforeReadWait = func() { close(readWaiting) }
	readDone := make(chan error, 1)
	go func() {
		_, readErr := conn.Read(got)
		readDone <- readErr
	}()
	select {
	case <-readWaiting:
	case <-time.After(time.Second):
		t.Fatal("packet read did not reach the blocking wait")
	}
	conn.InterruptRead()
	select {
	case err = <-readDone:
	case <-time.After(time.Second):
		t.Fatal("packet read did not return after interruption")
	}
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())

	// An interrupt before StartReadLoop must still affect later packet reads.
	_, preLoopServer := newTCPConnPair(t)
	preLoopConn := NewBufferedReadConn(preLoopServer)
	preLoopConn.InterruptRead()
	preLoopConn.StartReadLoop()
	t.Cleanup(func() { _ = preLoopConn.Close() })
	_, err = preLoopConn.Read(got)
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
}

// TestBufferedReadConnConcurrentReadAndIsAlive checks that the SQLKiller
// liveness check does not race with the packet handler. Run with -race.
func TestBufferedReadConnConcurrentReadAndIsAlive(t *testing.T) {
	client, server := newTCPConnPair(t)
	c := NewBufferedReadConn(server)
	c.StartReadLoop()
	t.Cleanup(func() { _ = c.Close() })

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Keep the server socket busy so the connection read loop is active.
	wg.Add(1)
	go func() {
		defer wg.Done()
		payload := bytes.Repeat([]byte("x"), 4096)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := client.Write(payload); err != nil {
				return
			}
		}
	}()

	// The packet handler reads while IsAlive checks the reader's state.
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, 1024)
		for {
			if _, err := c.Read(buf); err != nil {
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	probes := 0
	for time.Now().Before(deadline) {
		c.IsAlive()
		probes++
	}

	close(stop)
	_ = client.Close()
	wg.Wait()
	require.Greater(t, probes, 0)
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
	conn.StartReadLoop()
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
	case <-closeDone:
		t.Fatal("Close returned before the network reader exited")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not wait for the network reader to exit")
	}
}

func TestBufferedReadConnStartReadLoopAfterClose(t *testing.T) {
	_, server := newTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	require.NoError(t, conn.Close())
	conn.StartReadLoop()
	if conn.readLoop.Load() != nil {
		t.Fatal("a closed connection must not start a network reader")
	}
}

type readDestinationConn struct {
	net.Conn
	readDestinations chan *byte
}

func (c *readDestinationConn) Read(b []byte) (int, error) {
	c.readDestinations <- &b[0]
	return c.Conn.Read(b)
}

func TestBufferedReadConnBulkReadReusesBuffers(t *testing.T) {
	t.Run("reused chunk reads directly", func(t *testing.T) {
		client, server := net.Pipe()
		underlying := &readDestinationConn{Conn: server, readDestinations: make(chan *byte, 8)}
		conn := NewBufferedReadConn(underlying)
		conn.StartReadLoop()
		defer client.Close()
		defer conn.Close()

		writeDone := make(chan error, 1)
		go func() {
			_, err := client.Write(make([]byte, 4*DefaultReaderSize))
			writeDone <- err
		}()
		loop := conn.readLoop.Load()
		require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
		require.NoError(t, <-writeDone)
		for range cap(loop.chunks) {
			<-underlying.readDestinations
		}
		chunk := <-loop.chunks
		loop.reusableChunks <- chunk[:cap(chunk)]
		select {
		case destination := <-underlying.readDestinations:
			require.True(t, destination == &chunk[0], "the reused chunk should bypass bufio.Reader's internal buffer")
		case <-time.After(time.Second):
			t.Fatal("the reader did not reuse the returned chunk")
		}
	})

	const uploadSize = 4 << 20
	payload := make([]byte, uploadSize)
	for i := range payload {
		payload[i] = byte(i >> 14)
	}
	dst := make([]byte, 1<<10)
	allocs := testing.AllocsPerRun(3, func() {
		client, server := net.Pipe()
		conn := NewBufferedReadConn(server)
		conn.StartReadLoop()
		defer client.Close()
		defer conn.Close()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))

		writeDone := make(chan error, 1)
		go func() {
			_, err := client.Write(payload)
			writeDone <- err
		}()
		for offset := 0; offset < uploadSize; offset += len(dst) {
			if _, err := io.ReadFull(conn, dst); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(dst, payload[offset:offset+len(dst)]) {
				t.Fatal("bulk read returned data out of order")
			}
		}
		if err := <-writeDone; err != nil {
			t.Fatal(err)
		}
	})
	require.Less(t, allocs, float64(64), "a bulk read should reuse its bounded chunk buffers")
}

func BenchmarkBufferedReadConnBulkUpload(b *testing.B) {
	const uploadSize = 64 << 20
	payload := bytes.Repeat([]byte("x"), uploadSize)
	dst := make([]byte, 1<<20)
	for _, startReadLoop := range []bool{false, true} {
		name := "direct"
		if startReadLoop {
			name = "read_loop"
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(uploadSize)
			b.ReportAllocs()
			for range b.N {
				client, server := net.Pipe()
				conn := NewBufferedReadConn(server)
				if startReadLoop {
					conn.StartReadLoop()
				}
				if err := conn.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
					b.Fatal(err)
				}
				writeDone := make(chan error, 1)
				go func() {
					_, err := client.Write(payload)
					writeDone <- err
				}()
				for offset := 0; offset < uploadSize; offset += len(dst) {
					if _, err := io.ReadFull(conn, dst); err != nil {
						b.Fatal(err)
					}
				}
				if err := <-writeDone; err != nil {
					b.Fatal(err)
				}
				_ = client.Close()
				_ = conn.Close()
			}
		})
	}
}
