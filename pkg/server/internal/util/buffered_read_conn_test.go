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
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"
	"unsafe"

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

func TestBufferedReadConnIsAliveAfterTLSClose(t *testing.T) {
	clientTLS, serverTLS := newTLSConnPair(t)
	conn := NewBufferedReadConn(serverTLS)
	conn.StartReadLoop()
	t.Cleanup(func() { _ = conn.Close() })
	require.Equal(t, 1, conn.IsAlive())
	pending := []byte("next command")
	_, err := clientTLS.Write(pending)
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
	readDestinations chan []byte
	readCapacities   chan int
	readCalls        int
}

func (c *readDestinationConn) Read(b []byte) (int, error) {
	if c.readDestinations != nil {
		c.readDestinations <- b
	}
	if c.readCapacities != nil {
		c.readCapacities <- cap(b)
	}
	c.readCalls++
	return c.Conn.Read(b)
}

func TestBufferedReadConnBulkReadReusesBuffers(t *testing.T) {
	for _, next := range []string{"next upload", "peer close", "local close"} {
		t.Run("release idle bulk buffers then "+next, func(t *testing.T) {
			client, server := net.Pipe()
			// Record capacities only: the observation must not retain the buffers.
			underlying := &readDestinationConn{Conn: server, readCapacities: make(chan int, 128)}
			conn := NewBufferedReadConn(underlying)
			conn.ReleaseReadBuffers() // Safe before the read loop starts.
			conn.StartReadLoop()
			defer client.Close()
			defer conn.Close()
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))
			loop := conn.readLoop.Load()
			waitRead := func(size int) {
				t.Helper()
				select {
				case capacity := <-underlying.readCapacities:
					require.Equal(t, size, capacity)
				case <-time.After(time.Second):
					t.Fatal("network reader did not start its next read")
				}
			}
			waitFull := func() {
				t.Helper()
				require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
			}
			assertReleased := func() {
				t.Helper()
				require.Len(t, loop.reusableChunks, 3, "release must preserve logical buffer slots")
				for range 3 {
					chunk := <-loop.reusableChunks
					require.Zero(t, cap(chunk), "idle connections must release reusable backing arrays")
					loop.reusableChunks <- chunk
				}
			}

			// Fill all four slots, then recycle each full chunk once so all four
			// buffers grow to 64 KiB independently of goroutine scheduling.
			initial := bytes.Repeat([]byte("i"), 4*DefaultReaderSize)
			writeDone := make(chan error, 1)
			go func() {
				_, err := client.Write(initial)
				writeDone <- err
			}()
			waitFull()
			require.NoError(t, <-writeDone)
			for range 4 {
				waitRead(DefaultReaderSize)
			}
			upload := bytes.Repeat([]byte("u"), 4*DefaultReaderSize)
			dst := make([]byte, len(upload))
			for range 4 {
				_, err := io.ReadFull(conn, dst[:DefaultReaderSize])
				require.NoError(t, err)
				require.Equal(t, initial[:DefaultReaderSize], dst[:DefaultReaderSize])
				waitRead(len(upload))
				_, err = client.Write(upload)
				require.NoError(t, err)
				waitFull()
			}
			for range 4 {
				_, err := io.ReadFull(conn, dst)
				require.NoError(t, err)
				require.Equal(t, upload, dst)
			}
			// With the peer still open, exactly one buffer is pinned in Read.
			waitRead(len(upload))
			conn.ReleaseReadBuffers()
			assertReleased()
			require.Equal(t, 1, conn.IsAlive())

			command := []byte("next command")
			_, err := client.Write(command)
			require.NoError(t, err)
			_, err = io.ReadFull(conn, dst[:len(command)])
			require.NoError(t, err)
			require.Equal(t, command, dst[:len(command)])
			// A released slot waits in the 16 KiB bufio buffer before allocating
			// its replacement, rather than immediately growing nil to 64 KiB.
			waitRead(DefaultReaderSize)
			conn.ReleaseReadBuffers()
			assertReleased()
			require.Equal(t, 1, conn.IsAlive())
			switch next {
			case "next upload":
				payload := bytes.Repeat([]byte("b"), 1<<20)
				go func() {
					_, err := client.Write(payload)
					writeDone <- err
				}()
				got := make([]byte, len(payload))
				_, err := io.ReadFull(conn, got)
				require.NoError(t, err)
				require.NoError(t, <-writeDone)
				require.Equal(t, payload, got, "released slots must remain available for subsequent uploads")
			case "peer close":
				require.NoError(t, client.Close())
				require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
				_, err := conn.Read(dst)
				require.ErrorIs(t, err, io.EOF)
			case "local close":
				require.NoError(t, conn.Close())
				require.Equal(t, 0, conn.IsAlive())
			}
		})
	}

	t.Run("release preserves pending and queued data", func(t *testing.T) {
		client, server := net.Pipe()
		underlying := &readDestinationConn{Conn: server, readCapacities: make(chan int, 8)}
		conn := NewBufferedReadConn(underlying)
		conn.StartReadLoop()
		defer client.Close()
		defer conn.Close()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))
		payload := make([]byte, 4*DefaultReaderSize)
		for i := range payload {
			payload[i] = byte(i >> 14)
		}
		writeDone := make(chan error, 1)
		go func() {
			_, err := client.Write(payload)
			writeDone <- err
		}()
		loop := conn.readLoop.Load()
		require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
		require.NoError(t, <-writeDone)
		for range 4 {
			<-underlying.readCapacities
		}
		got := make([]byte, len(payload))
		_, err := io.ReadFull(conn, got[:DefaultReaderSize])
		require.NoError(t, err)
		select {
		case <-underlying.readCapacities:
		case <-time.After(time.Second):
			t.Fatal("network reader did not reuse the first chunk")
		}
		prefix := 2*DefaultReaderSize + 1
		_, err = io.ReadFull(conn, got[DefaultReaderSize:prefix])
		require.NoError(t, err)
		require.NotEmpty(t, loop.pending)
		require.Len(t, loop.chunks, 1)
		conn.ReleaseReadBuffers()
		require.Zero(t, cap(<-loop.reusableChunks))
		loop.reusableChunks <- nil
		_, err = io.ReadFull(conn, got[prefix:])
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})

	for _, transport := range []string{"pipe", "tls"} {
		t.Run("bulk reads over "+transport, func(t *testing.T) {
			var client, server net.Conn
			var underlying *readDestinationConn
			maxRetained := 256 << 10
			if transport == "tls" {
				client, server = newTLSConnPair(t)
				maxRetained = 64 << 10
			} else {
				client, server = net.Pipe()
				underlying = &readDestinationConn{Conn: server}
				server = underlying
			}
			conn := NewBufferedReadConn(server)
			conn.StartReadLoop()
			defer client.Close()
			defer conn.Close()
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Minute)))
			payload := make([]byte, 1<<20)
			for i := range payload {
				payload[i] = byte(i >> 14)
			}
			writeDone := make(chan error, 1)
			go func() {
				_, err := client.Write(payload)
				writeDone <- err
				_ = client.Close()
			}()
			got, err := io.ReadAll(conn)
			require.NoError(t, err)
			require.NoError(t, <-writeDone)
			require.Equal(t, payload, got)
			if underlying != nil {
				require.LessOrEqual(t, underlying.readCalls, 24, "bulk reads should amortize network calls after warming up")
			}
			loop := conn.readLoop.Load()
			require.LessOrEqual(t, len(loop.reusableChunks), 4)
			retained := 0
			for len(loop.reusableChunks) > 0 {
				chunk := <-loop.reusableChunks
				require.LessOrEqual(t, cap(chunk), maxRetained/4)
				retained += cap(chunk)
			}
			require.LessOrEqual(t, retained, maxRetained, "read-ahead memory must stay bounded")
		})
	}

	t.Run("short chunks retain small buffers", func(t *testing.T) {
		client, server := net.Pipe()
		underlying := &readDestinationConn{Conn: server, readDestinations: make(chan []byte, 8)}
		conn := NewBufferedReadConn(underlying)
		conn.StartReadLoop()
		defer client.Close()
		defer conn.Close()
		payload := bytes.Repeat([]byte("x"), 37)
		for range 4 {
			_, err := client.Write(payload)
			require.NoError(t, err)
			<-underlying.readDestinations
		}
		loop := conn.readLoop.Load()
		require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
		prefix := make([]byte, 1)
		_, err := conn.Read(prefix)
		require.NoError(t, err)
		dst := make([]byte, DefaultReaderSize)
		n, err := conn.Read(dst)
		require.NoError(t, err)
		require.Equal(t, payload[1:], dst[:n])
		select {
		case destination := <-underlying.readDestinations:
			require.Len(t, destination, DefaultReaderSize, "a short read must not grow its recycled buffer")
		case <-time.After(time.Second):
			t.Fatal("the reader did not reuse the returned short chunk")
		}
	})

	t.Run("reused chunk reads directly", func(t *testing.T) {
		client, server := net.Pipe()
		underlying := &readDestinationConn{Conn: server, readDestinations: make(chan []byte, 8)}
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
		loop.reusableChunks <- chunk
		var warmed []byte
		select {
		case warmed = <-underlying.readDestinations:
		case <-time.After(time.Second):
			t.Fatal("the reader did not reuse the returned chunk")
		}
		go func() {
			_, err := client.Write(make([]byte, len(warmed)))
			writeDone <- err
		}()
		require.Eventually(t, func() bool { return len(loop.chunks) == cap(loop.chunks) }, time.Second, time.Millisecond)
		require.NoError(t, <-writeDone)
		for range cap(loop.chunks) - 1 {
			<-loop.chunks
		}
		chunk = <-loop.chunks
		loop.reusableChunks <- chunk
		select {
		case destination := <-underlying.readDestinations:
			require.True(t, &destination[0] == &chunk[0], "the warmed chunk should bypass bufio.Reader's internal buffer")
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

// legacyBufferedReadConn retains the read path from before the connection read
// loop was introduced, including forwarding deadlines to the network connection.
type legacyBufferedReadConn struct {
	net.Conn
	rb *bufio.Reader
}

func (c *legacyBufferedReadConn) Read(p []byte) (int, error) {
	return c.rb.Read(p)
}

// BenchmarkBufferedReadConnLoadData isolates connection reading for the mysql
// CLI's default 16 KiB net-buffer-length. Headers and 16 KiB payloads share the
// client network buffer, with the remainder flushed after the empty terminator.
// It reuses payload buffers and excludes PacketIO allocations and metrics, SQL
// parsing, and storage work. Each operation receives 300 MiB plus the terminator.
func BenchmarkBufferedReadConnLoadData(b *testing.B) {
	const (
		payloadSize = 16 << 10
		uploadSize  = 300 << 20
		packetCount = uploadSize / payloadSize
	)
	for _, transport := range []string{"tcp", "tls"} {
		b.Run(transport, func(b *testing.B) {
			for _, mode := range []string{"legacy_direct", "direct", "read_loop_retain", "read_loop"} {
				b.Run(mode, func(b *testing.B) {
					var client, server net.Conn
					if transport == "tls" {
						client, server = newTLSConnPair(b)
					} else {
						client, server = newTCPConnPair(b)
					}
					var conn net.Conn
					var buffered *BufferedReadConn
					if mode == "legacy_direct" {
						conn = &legacyBufferedReadConn{Conn: server, rb: bufio.NewReaderSize(server, DefaultReaderSize)}
					} else {
						buffered = NewBufferedReadConn(server)
						if mode == "read_loop" || mode == "read_loop_retain" {
							buffered.StartReadLoop()
						}
						conn = buffered
					}

					packet := bytes.Repeat([]byte("x"), 4+payloadSize)
					writer := bufio.NewWriterSize(client, DefaultReaderSize)
					dst := make([]byte, payloadSize)
					var header [4]byte
					start := make(chan struct{})
					uploadDone := make(chan struct{})
					stop := make(chan struct{})
					writerDone := make(chan struct{})
					var writeErr error
					b.Cleanup(func() {
						// Closing both ends also unblocks the writer after a failed read.
						close(stop)
						_ = client.Close()
						_ = conn.Close()
						<-writerDone
					})
					go func() {
						defer close(writerDone)
						<-start
						writeErr = func() error {
							for range b.N {
								for sequence := 0; sequence <= packetCount; sequence++ {
									length := payloadSize
									if sequence == packetCount {
										length = 0
									}
									packet[0] = byte(length)
									packet[1] = byte(length >> 8)
									packet[2] = byte(length >> 16)
									packet[3] = byte(sequence)
									// libmysql buffers the header before the payload, so the network
									// buffer fills across packet boundaries rather than per packet.
									if n, err := writer.Write(packet[:4]); err != nil {
										return err
									} else if n != 4 {
										return io.ErrShortWrite
									}
									if n, err := writer.Write(packet[4 : 4+length]); err != nil {
										return err
									} else if n != length {
										return io.ErrShortWrite
									}
								}
								if err := writer.Flush(); err != nil {
									return err
								}
								// Wait for upload cleanup before sending the next file, as
								// a client waits for the statement response in production.
								select {
								case <-uploadDone:
								case <-stop:
									return nil
								}
							}
							return nil
						}()
						if writeErr != nil {
							// Make a failed write visible to a blocked reader immediately.
							_ = client.Close()
						}
					}()

					b.SetBytes(uploadSize)
					b.ReportAllocs()
					b.ResetTimer()
					close(start)
					for range b.N {
						total := 0
						var sequence byte
						for {
							if err := conn.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
								b.Fatal(err)
							}
							if _, err := io.ReadFull(conn, header[:]); err != nil {
								b.Fatal(err)
							}
							length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
							if header[3] != sequence || (length != 0 && length != payloadSize) || total+length > uploadSize {
								b.Fatalf("invalid packet: header %v, sequence %d, received %d bytes", header, sequence, total)
							}
							sequence++
							if err := conn.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
								b.Fatal(err)
							}
							if _, err := io.ReadFull(conn, dst[:length]); err != nil {
								b.Fatal(err)
							}
							total += length
							if length == 0 {
								if total != uploadSize {
									b.Fatalf("received %d bytes, expected %d", total, uploadSize)
								}
								break
							}
						}
						if mode == "read_loop" {
							buffered.ReleaseReadBuffers()
						}
						uploadDone <- struct{}{}
					}
					<-writerDone
					b.StopTimer()
					if writeErr != nil {
						b.Fatal(writeErr)
					}
				})
			}
		})
	}
}
