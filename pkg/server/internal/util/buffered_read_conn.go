// Copyright 2017 PingCAP, Inc.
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
	"io"
	"net"
	"sync"
	"syscall"
	"time"
)

// DefaultReaderSize is the default size of bufio.Reader.
const DefaultReaderSize = 16 * 1024

// BufferedReadConn is a net.Conn compatible structure that reads from bufio.Reader.
type BufferedReadConn struct {
	net.Conn
	rb           *bufio.Reader
	readDeadline time.Time
	readMu       sync.Mutex

	// Deadline changes must not race with the probe's temporary deadline. This
	// lock is separate from readMu so a deadline can interrupt a blocked Read.
	deadlineMu sync.Mutex
}

// NewBufferedReadConn creates a BufferedReadConn.
func NewBufferedReadConn(conn net.Conn) *BufferedReadConn {
	return &BufferedReadConn{
		Conn: conn,
		rb:   bufio.NewReaderSize(conn, DefaultReaderSize),
	}
}

// Read reads data from the connection.
func (conn *BufferedReadConn) Read(b []byte) (n int, err error) {
	conn.readMu.Lock()
	defer conn.readMu.Unlock()
	return conn.rb.Read(b)
}

// SetDeadline sets both deadlines and preserves the read deadline across liveness probes.
func (conn *BufferedReadConn) SetDeadline(t time.Time) error {
	conn.deadlineMu.Lock()
	defer conn.deadlineMu.Unlock()
	if err := conn.Conn.SetDeadline(t); err != nil {
		return err
	}
	conn.readDeadline = t
	return nil
}

// SetReadDeadline sets the read deadline and preserves it across liveness probes.
func (conn *BufferedReadConn) SetReadDeadline(t time.Time) error {
	conn.deadlineMu.Lock()
	defer conn.deadlineMu.Unlock()
	if err := conn.Conn.SetReadDeadline(t); err != nil {
		return err
	}
	conn.readDeadline = t
	return nil
}

// IsAlive detects the connection is alive or not.
// return value < 0, means unknown
// return value = 0, means not alive
// return value = 1, means still alive
//
// Direct TCP and Unix connections first use the buffered reader under the read
// lock. Wrapped connections, a busy reader, or an unknown buffered result use a
// non-consuming socket probe instead.
func (conn *BufferedReadConn) IsAlive() int {
	// A read deadline cannot bound a TLS control-message response write or a
	// nested reader's lock. Opaque wrappers can hide either, so only enter Read
	// on concrete transports whose reads are bounded by the deadline.
	switch conn.Conn.(type) {
	case *net.TCPConn, *net.UnixConn:
		if alive := conn.isAliveWithBufferedRead(); alive >= 0 {
			return alive
		}
	}
	sc := unwrapSyscallConn(conn.Conn)
	if sc == nil {
		return -1
	}
	return probeConnAlive(sc)
}

func (conn *BufferedReadConn) isAliveWithBufferedRead() int {
	// SQLKiller checkpoints can run concurrently with the connection read loop.
	// Never wait behind a blocked Read or access its bufio.Reader concurrently.
	if !conn.readMu.TryLock() {
		return -1
	}
	defer conn.readMu.Unlock()
	conn.deadlineMu.Lock()
	defer conn.deadlineMu.Unlock()
	if err := conn.Conn.SetReadDeadline(time.Now().Add(30 * time.Microsecond)); err != nil {
		return -1
	}
	defer func() { _ = conn.Conn.SetReadDeadline(conn.readDeadline) }()
	_, err := conn.rb.Peek(1)
	if err == io.EOF {
		return 0
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return 1
	}
	// Buffered data may outlive the peer, so a successful peek is inconclusive.
	return -1
}

// underlayConn is implemented by net.Conn wrappers that can hand back the
// net.Conn they wrap: *tls.Conn and, since go-proxyprotocol v1.0.8, the
// PROXY-protocol conn. Naming the method the same as *crypto/tls.Conn lets a
// single unwrap rule cover every wrapper.
type underlayConn interface {
	NetConn() net.Conn
}

// unwrapSyscallConn returns a syscall.Conn for conn so that the peer-liveness
// probe can work on the underlying file descriptor. TiDB wraps the raw socket
// with BufferedReadConn and, when TLS or the PROXY protocol is enabled, with a
// *tls.Conn or the PROXY-protocol conn. Both provide an underlayConn, so unwrap
// through that shared interface until a syscall.Conn is reached. It returns nil
// when no probed connection is found.
func unwrapSyscallConn(conn net.Conn) syscall.Conn {
	c := conn
	for depth := 0; c != nil && depth < 16; depth++ {
		if sc, ok := c.(syscall.Conn); ok {
			return sc
		}
		switch v := c.(type) {
		case underlayConn:
			c = v.NetConn()
		case *BufferedReadConn:
			c = v.Conn
		default:
			return nil
		}
	}
	return nil
}
