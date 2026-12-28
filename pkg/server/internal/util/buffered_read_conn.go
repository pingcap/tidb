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
	"crypto/tls"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// DefaultReaderSize is the default size of bufio.Reader.
const DefaultReaderSize = 16 * 1024

type socketProbeResult int

const (
	probeUnknown socketProbeResult = iota - 1
	probeDead
	probeAliveEmpty
	probeAliveData
)

// BufferedReadConn buffers protocol reads. Only transports that need a
// consuming probe must serialize the protocol reader with IsAlive.
type BufferedReadConn struct {
	net.Conn
	sc                 syscall.Conn
	rb                 *bufio.Reader
	innerBRC           *BufferedReadConn
	terminalReadErr    error
	deadline           time.Time  // Logical deadline requested by the protocol reader.
	netDeadline        time.Time  // Deadline installed on the transport.
	mu                 sync.Mutex // Serializes deadline changes, Close and AbortReads.
	readMu             sync.Mutex
	alive              atomic.Int32
	interrupted        atomic.Bool
	closed             atomic.Bool
	probeMode          atomic.Bool
	isTLS              bool
	needsTransportPeek bool
}

// NewBufferedReadConn creates a BufferedReadConn.
func NewBufferedReadConn(conn net.Conn) *BufferedReadConn {
	buffered := &BufferedReadConn{
		Conn: conn,
		rb:   bufio.NewReaderSize(conn, DefaultReaderSize),
	}
	for conn != nil {
		switch c := conn.(type) {
		case *tls.Conn:
			buffered.isTLS = true
			conn = c.NetConn()
		case *BufferedReadConn:
			if buffered.isTLS {
				buffered.innerBRC = c
			}
			conn = c.Conn
		case syscall.Conn:
			if supportsNonBlockingFD {
				buffered.sc = c
			}
			conn = nil
		case interface{ NetConn() net.Conn }:
			conn = c.NetConn()
		case interface{ Unwrap() net.Conn }:
			conn = c.Unwrap()
		default:
			conn = nil
		}
	}
	buffered.needsTransportPeek = buffered.isTLS || buffered.sc == nil
	buffered.alive.Store(1)
	return buffered
}

// Read reads buffered bytes before returning a terminal error observed by Peek.
func (conn *BufferedReadConn) Read(data []byte) (int, error) {
	if conn.needsTransportPeek {
		conn.readMu.Lock()
		defer conn.readMu.Unlock()
	}
	if err := conn.readStopped(); err != nil {
		return 0, err
	}
	if len(data) == 0 {
		return 0, nil
	}
	if conn.rb.Buffered() == 0 && conn.terminalReadErr != nil {
		return 0, conn.terminalReadErr
	}
	if supportsNonBlockingFD && conn.probeMode.Load() && conn.rb.Buffered() == 0 && conn.sc != nil {
		return nonBlockingReadFD(conn.sc, data)
	}
	n, err := conn.rb.Read(data)
	if err != nil && conn.shouldRetryReadTimeout(err) {
		if n > 0 {
			return n, nil
		}
		n, err = conn.rb.Read(data)
	}
	conn.observeReadError(err)
	return n, err
}

// Peek returns buffered bytes without consuming them. Terminal transport errors
// are retained because bufio.Reader.Peek clears its underlying read error.
func (conn *BufferedReadConn) Peek(n int) ([]byte, error) {
	if conn.needsTransportPeek {
		conn.readMu.Lock()
		defer conn.readMu.Unlock()
	}
	if err := conn.readStopped(); err != nil {
		return nil, err
	}
	if conn.terminalReadErr != nil && n > conn.rb.Buffered() {
		data, _ := conn.rb.Peek(conn.rb.Buffered())
		return data, conn.terminalReadErr
	}
	data, err := conn.rb.Peek(n)
	if conn.shouldRetryReadTimeout(err) {
		data, err = conn.rb.Peek(n)
	}
	conn.observeReadError(err)
	return data, err
}

// Retry a cached timeout or a reused timer that fired before this packet's deadline.
func (conn *BufferedReadConn) shouldRetryReadTimeout(err error) bool {
	if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
		return false
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.readStopped() != nil || (!conn.deadline.IsZero() && !time.Now().Before(conn.deadline)) {
		return false
	}
	if conn.netDeadline != conn.deadline {
		return conn.setReadDeadline(conn.deadline) == nil
	}
	return true
}

// Buffered reports the number of bytes available without a transport read.
func (conn *BufferedReadConn) Buffered() int {
	if conn.needsTransportPeek {
		conn.readMu.Lock()
		defer conn.readMu.Unlock()
	}
	return conn.rb.Buffered()
}

// Size returns the fixed capacity available for liveness probes.
func (conn *BufferedReadConn) Size() int {
	return conn.rb.Size()
}

func (conn *BufferedReadConn) readStopped() error {
	if conn.interrupted.Load() {
		return os.ErrDeadlineExceeded
	}
	if conn.closed.Load() {
		return net.ErrClosed
	}
	return nil
}

func (conn *BufferedReadConn) observeReadError(err error) {
	if err == nil || err == bufio.ErrBufferFull || err == bufio.ErrNegativeCount {
		return
	}
	if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		return
	}
	conn.terminalReadErr = err
	conn.alive.Store(0)
}

// SetPacketReadTimeout reuses an earlier timer across adjacent headers. If
// the read blocks until that timer fires, shouldRetryReadTimeout extends it.
func (conn *BufferedReadConn) SetPacketReadTimeout(timeout time.Duration) error {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if err := conn.readStopped(); err != nil {
		return err
	}
	now := time.Now()
	deadline := now.Add(timeout)
	if conn.netDeadline.After(now) && !conn.netDeadline.After(deadline) {
		conn.deadline = deadline
		return nil
	}
	return conn.setReadDeadline(deadline)
}

// SetReadDeadline updates the transport deadline without undoing a permanent interruption.
func (conn *BufferedReadConn) SetReadDeadline(deadline time.Time) error {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if err := conn.readStopped(); err != nil {
		return err
	}
	return conn.setReadDeadline(deadline)
}

func (conn *BufferedReadConn) setReadDeadline(deadline time.Time) error {
	if err := conn.Conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	conn.netDeadline = deadline
	conn.deadline = deadline
	return nil
}

// AbortReads permanently interrupts reads, including reads of buffered data.
// Serialization with SetReadDeadline prevents a later refresh from undoing KILL.
func (conn *BufferedReadConn) AbortReads() {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.interrupted.Swap(true) || conn.closed.Load() {
		return
	}
	_ = conn.Conn.SetReadDeadline(time.Now())
}

// SetDeadline updates both the read deadline and the transport write deadline.
func (conn *BufferedReadConn) SetDeadline(deadline time.Time) error {
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	return conn.Conn.SetWriteDeadline(deadline)
}

// Close interrupts outstanding transport reads.
func (conn *BufferedReadConn) Close() error {
	conn.mu.Lock()
	conn.closed.Store(true)
	conn.alive.Store(0)
	conn.mu.Unlock()
	return conn.Conn.Close()
}

// IsAlive returns 0 for a known disconnect, 1 for a live connection and
// -1 when the transport cannot be checked without blocking the reader.
func (conn *BufferedReadConn) IsAlive() int {
	if conn.alive.Load() == 0 {
		return 0
	}
	// An empty socket can still have a close_notify buffered by TLS or its reader.
	if conn.canProbeTLSNonBlocking() {
		return conn.probeTLSOrFallback()
	}
	if conn.sc != nil {
		switch probeConnAliveDetailed(conn.sc) {
		case probeUnknown:
			return -1
		case probeDead:
			conn.alive.Store(0)
			return 0
		case probeAliveEmpty:
			return 1
		case probeAliveData:
			if !conn.needsTransportPeek {
				return 1
			}
		}
	}
	return conn.probeTLSOrFallback()
}

func (conn *BufferedReadConn) canProbeTLSNonBlocking() bool {
	return conn.isTLS && supportsNonBlockingFD && conn.innerBRC != nil && conn.innerBRC.sc != nil
}

func (conn *BufferedReadConn) probeTLSOrFallback() (alive int) {
	if !conn.readMu.TryLock() {
		return -1
	}
	defer conn.readMu.Unlock()
	if conn.rb.Buffered() >= conn.rb.Size() {
		return 1
	}
	if conn.canProbeTLSNonBlocking() {
		conn.innerBRC.probeMode.Store(true)
		defer conn.innerBRC.probeMode.Store(false)
	} else {
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
			if err == net.ErrClosed || err == io.ErrClosedPipe {
				conn.alive.Store(0)
				return 0
			}
			return -1
		}
		defer func() {
			if err := conn.SetReadDeadline(time.Time{}); err != nil && alive != 0 {
				alive = -1
			}
		}()
	}
	// TLS may have read the next record (including close_notify) into
	// rawInput already. Drain it before relying on another socket peek.
	for conn.rb.Buffered() < conn.rb.Size() {
		_, err := conn.rb.Peek(conn.rb.Buffered() + 1)
		if err == nil {
			if !conn.isTLS {
				return 1
			}
			continue
		}
		if err == bufio.ErrBufferFull {
			return 1
		}
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			return 1
		}
		conn.observeReadError(err)
		return 0
	}
	return 1
}
