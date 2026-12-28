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
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/server/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestBufferedReadConnIsAlive(t *testing.T) {
	client, server := testutil.NewTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	require.Equal(t, 1, conn.IsAlive())

	payload := []byte("ping")
	_, err := client.Write(payload)
	require.NoError(t, err)
	got := make([]byte, len(payload))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.Equal(t, 1, conn.IsAlive())

	require.NoError(t, client.Close())
	require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 0, conn.IsAlive())
}

type closedDeadlineConn struct {
	net.Conn
	err error
}

func (c *closedDeadlineConn) SetReadDeadline(time.Time) error {
	return &net.OpError{Op: "set", Err: c.err}
}

func TestBufferedReadConnClosedDeadline(t *testing.T) {
	for _, err := range []error{net.ErrClosed, io.ErrClosedPipe} {
		conn := NewBufferedReadConn(&closedDeadlineConn{err: err})
		require.Equal(t, 0, conn.IsAlive())
	}
}

func TestBufferedReadConnIsAliveAfterTLSClose(t *testing.T) {
	clientTLS, serverTLS := testutil.NewTLSConnPair(t)
	conn := NewBufferedReadConn(serverTLS)
	pending := []byte("next command")
	_, err := clientTLS.Write(pending)
	require.NoError(t, err)
	require.NoError(t, clientTLS.CloseWrite())

	require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
	require.Equal(t, len(pending), conn.Buffered())

	got := make([]byte, len(pending))
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, pending, got)
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF, "IsAlive must preserve EOF after buffered bytes are consumed")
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

func TestBufferedReadConnPreservesProbeError(t *testing.T) {
	_, server := testutil.NewTCPConnPair(t)
	terminal := errors.New("terminal transport error")
	underlying := &errorAfterDataConn{Conn: server, err: terminal}
	conn := NewBufferedReadConn(underlying)
	// The first successful one-byte peek leaves the accompanying error in bufio.
	require.Equal(t, 1, conn.IsAlive())
	require.Equal(t, 0, conn.IsAlive())

	got := make([]byte, 7)
	_, err := io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, "pending", string(got))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, terminal)
	require.Equal(t, 1, underlying.reads, "IsAlive must not discard the terminal error")
}

func TestBufferedReadConnPreservesDataAndDeadline(t *testing.T) {
	for _, transport := range []string{"tcp", "tls"} {
		t.Run(transport, func(t *testing.T) {
			var client, server net.Conn
			if transport == "tls" {
				client, server = testutil.NewTLSConnPair(t)
			} else {
				client, server = testutil.NewTCPConnPair(t)
			}
			conn := NewBufferedReadConn(server)
			first := []byte("buffered before a probe")
			_, err := client.Write(first)
			require.NoError(t, err)
			require.Equal(t, 1, conn.IsAlive())
			got := make([]byte, len(first))
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err)
			require.Equal(t, first, got)

			require.NoError(t, conn.SetReadDeadline(time.Now()))
			_, err = conn.Read(make([]byte, 1))
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, 1, conn.IsAlive(), "a wakeup timeout does not mean the peer is dead")

			require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
			second := []byte("following packet")
			_, err = client.Write(second)
			require.NoError(t, err)

			got = make([]byte, len(second))
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err)
			require.Equal(t, second, got)

			require.NoError(t, conn.SetDeadline(time.Now()))
			_, err = conn.Read(make([]byte, 1))
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, 1, conn.IsAlive())
		})
	}
}

func TestBufferedReadConnAbortReads(t *testing.T) {
	t.Run("buffered", func(t *testing.T) {
		client, server := testutil.NewTCPConnPair(t)
		conn := NewBufferedReadConn(server)
		_, err := client.Write([]byte("pending"))
		require.NoError(t, err)
		_, err = conn.Read(make([]byte, 1))
		require.NoError(t, err)
		require.Positive(t, conn.Buffered())
		conn.AbortReads()
		conn.AbortReads()
		require.ErrorIs(t, conn.SetPacketReadTimeout(time.Hour), os.ErrDeadlineExceeded)
		require.ErrorIs(t, conn.SetReadDeadline(time.Time{}), os.ErrDeadlineExceeded)
		require.ErrorIs(t, conn.SetReadDeadline(time.Now().Add(time.Hour)), os.ErrDeadlineExceeded)
		_, err = conn.Read(make([]byte, 1))
		require.ErrorIs(t, err, os.ErrDeadlineExceeded, "interrupt must also reject buffered bytes")
	})

	t.Run("blocked read", func(t *testing.T) {
		_, server := testutil.NewTCPConnPair(t)
		underlying := &blockedReadConn{
			Conn:        server,
			readStarted: make(chan struct{}),
		}
		conn := NewBufferedReadConn(underlying)
		result := make(chan error, 1)
		go func() {
			_, err := conn.Read(make([]byte, 1))
			result <- err
		}()
		t.Cleanup(func() { _ = conn.Close() })
		// Read must pass its initial interruption check before KILL, so this
		// case requires the transport deadline to wake the pending read.
		select {
		case <-underlying.readStarted:
		case <-time.After(time.Second):
			t.Fatal("network reader did not start")
		}
		require.Equal(t, -1, conn.IsAlive())
		conn.AbortReads()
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
	payload := bytes.Repeat([]byte("x"), DefaultReaderSize+1)
	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write(payload)
		writeDone <- err
		_ = client.Close()
	}()
	require.Eventually(t, func() bool {
		return conn.IsAlive() == 1 && conn.Buffered() == DefaultReaderSize
	}, time.Second, time.Millisecond)
	select {
	case <-writeDone:
		t.Fatal("prefetch exceeded the fixed buffer capacity")
	default:
	}
	require.Equal(t, 1, conn.IsAlive(), "buffer capacity is not a connection error")
	got, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.NoError(t, <-writeDone)
	require.Equal(t, 0, conn.IsAlive())
}

func TestBufferedReadConnConcurrentReadAndIsAlive(t *testing.T) {
	client, server := testutil.NewTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	readDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, conn)
		readDone <- err
	}()
	t.Cleanup(func() { _ = conn.Close() })
	payload := bytes.Repeat([]byte("x"), 4096)
	for range 100 {
		require.NotZero(t, conn.IsAlive())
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
	readStarted chan struct{}
}

func (c *blockedReadConn) Read(b []byte) (int, error) {
	close(c.readStarted)
	return c.Conn.Read(b)
}

// splitRecordConn holds back the tail of a real encrypted record.
type splitRecordConn struct {
	net.Conn
	split bool
	tail  []byte
	batch *bytes.Buffer
}

func (c *splitRecordConn) Write(p []byte) (int, error) {
	if c.batch != nil {
		if c.batch.Len() == 0 {
			return c.batch.Write(p)
		}
		_, err := c.Conn.Write(append(c.batch.Bytes(), p...))
		return len(p), err
	}
	if !c.split {
		return c.Conn.Write(p)
	}
	c.split = false
	c.tail = bytes.Clone(p[8:])
	_, err := c.Conn.Write(p[:8])
	return len(p), err
}

type deadlineCountConn struct {
	net.Conn
	deadlineCalls int
}

func (c *deadlineCountConn) NetConn() net.Conn {
	return c.Conn
}

func (c *deadlineCountConn) SetReadDeadline(deadline time.Time) error {
	c.deadlineCalls++
	return c.Conn.SetReadDeadline(deadline)
}

func TestTLSProbe(t *testing.T) {
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		for _, scenario := range []string{"split", "coalesced", "direct coalesced", "notify", "notify and FIN", "FIN", "partial FIN", "pipeline", "concurrent"} {
			t.Run(tls.VersionName(version)+"/"+scenario, func(t *testing.T) {
				raw, server := testutil.NewTCPConnPair(t)
				wire := &splitRecordConn{Conn: raw}
				counter := &deadlineCountConn{Conn: server}
				if scenario == "split" {
					server = counter
				}
				if scenario != "direct coalesced" {
					server = NewBufferedReadConn(server)
				}
				client, secured := testutil.HandshakeTLS(t, wire, server, version)
				conn := NewBufferedReadConn(secured)
				payload := []byte("select value from t where id=1")
				write := func() {
					_, err := client.Write(payload)
					require.NoError(t, err)
				}
				read := func() {
					got := make([]byte, len(payload))
					_, err := io.ReadFull(conn, got)
					require.NoError(t, err)
					require.Equal(t, payload, got)
				}
				switch scenario {
				case "split", "partial FIN":
					wire.split = true
					write()
					require.NotEmpty(t, wire.tail)
					if scenario == "split" {
						if supportsNonBlockingFD {
							require.Equal(t, probeTLSNonBlocking, conn.probe)
							require.Eventually(t, func() bool { return probeConnAliveDetailed(conn.sc) == probeAliveData }, time.Second, time.Millisecond)
						}
						counter.deadlineCalls = 0
						require.Equal(t, 1, conn.IsAlive())
						if supportsNonBlockingFD {
							require.Zero(t, counter.deadlineCalls)
							require.Equal(t, probeAliveEmpty, probeConnAliveDetailed(conn.sc))
						}
						_, err := raw.Write(wire.tail)
						require.NoError(t, err)
						read()
						return
					}
					require.NoError(t, raw.Close())
				case "coalesced", "direct coalesced":
					if scenario == "direct coalesced" {
						require.Equal(t, probeTLSDeadline, conn.probe)
					}
					// Deliver both records in one TCP write, leaving the socket open.
					wire.batch = new(bytes.Buffer)
					write()
					require.NoError(t, client.CloseWrite())
					read()
					if supportsNonBlockingFD {
						require.Equal(t, probeAliveEmpty, probeConnAliveDetailed(conn.sc))
					}
					require.Equal(t, 0, conn.IsAlive())
					return
				case "FIN":
					require.NoError(t, raw.Close())
				case "notify", "notify and FIN", "pipeline":
					if scenario == "pipeline" {
						write()
						write()
					}
					require.NoError(t, client.CloseWrite())
					if scenario == "notify and FIN" {
						require.NoError(t, raw.Close())
					}
				case "concurrent":
					done := make(chan error, 1)
					go func() { _, err := io.Copy(io.Discard, conn); done <- err }()
					for range 100 {
						write()
						require.NotZero(t, conn.IsAlive())
					}
					require.NoError(t, client.CloseWrite())
					require.NoError(t, <-done)
				}
				require.Eventually(t, func() bool { return conn.IsAlive() == 0 }, time.Second, time.Millisecond)
				if scenario == "pipeline" {
					read()
					read()
					_, err := conn.Read(make([]byte, 1))
					require.ErrorIs(t, err, io.EOF)
				}
			})
		}
	}
}

func TestSetPacketReadTimeout(t *testing.T) {
	client, server := testutil.NewTCPConnPair(t)
	conn := NewBufferedReadConn(server)
	require.NoError(t, conn.SetPacketReadTimeout(50*time.Millisecond))
	first := conn.netDeadline
	require.NoError(t, conn.SetPacketReadTimeout(time.Second))
	require.Equal(t, first, conn.netDeadline)
	_, err := client.Write([]byte{1, 0})
	require.NoError(t, err)
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, _ = client.Write([]byte{0, 0})
	}()
	var header [4]byte
	_, err = io.ReadFull(conn, header[:])
	require.NoError(t, err)
	require.Equal(t, [4]byte{1}, header)
	require.Equal(t, conn.deadline, conn.netDeadline)
}

type partialTimeoutConn struct {
	net.Conn
	deadline time.Time
	reads    int
}

func (c *partialTimeoutConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}

func (c *partialTimeoutConn) Read(p []byte) (int, error) {
	c.reads++
	if c.reads == 1 {
		return copy(p, "part"), os.ErrDeadlineExceeded
	}
	return copy(p, "ial"), nil
}

func TestSetPacketReadTimeoutPartialRead(t *testing.T) {
	transport := &partialTimeoutConn{}
	conn := NewBufferedReadConn(transport)
	require.NoError(t, conn.SetPacketReadTimeout(time.Minute))
	first := transport.deadline
	require.NoError(t, conn.SetPacketReadTimeout(2*time.Minute))
	require.Equal(t, first, transport.deadline)
	want := conn.deadline
	require.True(t, want.After(first))

	// A large read bypasses bufio and exposes the bytes and timeout together.
	buf := make([]byte, DefaultReaderSize)
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Equal(t, 1, transport.reads)
	require.Equal(t, want, transport.deadline)
	_, err = io.ReadFull(conn, buf[n:len("partial")])
	require.NoError(t, err)
	require.Equal(t, "partial", string(buf[:len("partial")]))
}
