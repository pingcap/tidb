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
	"os"
	"sync"
	"sync/atomic"
	"time"

	tidbutil "github.com/pingcap/tidb/pkg/util"
)

// DefaultReaderSize is the default size of bufio.Reader.
const DefaultReaderSize = 16 * 1024

// BufferedReadConn wraps a net.Conn and reads from a bufio.Reader.
type BufferedReadConn struct {
	net.Conn
	rb              *bufio.Reader
	readLoop        atomic.Pointer[connReadLoop]
	readInterruptCh chan struct{}
	readLoopWG      tidbutil.WaitGroupWrapper
	interruptOnce   sync.Once
	readLoopMu      sync.Mutex // Protects read-loop startup against Close.
	closed          bool       // Protected by readLoopMu.
}

type connReadLoop struct {
	deadline       time.Time
	err            error // Written before chunks closes; read only after it closes.
	chunks         chan []byte
	done           chan struct{}
	reusableChunks chan []byte
	pending        []byte // Only the packet handler reads from the loop.
	pendingOffset  int
	closeOnce      sync.Once
	alive          atomic.Bool
}

// NewBufferedReadConn creates a BufferedReadConn.
func NewBufferedReadConn(conn net.Conn) *BufferedReadConn {
	return &BufferedReadConn{
		Conn:            conn,
		rb:              bufio.NewReaderSize(conn, DefaultReaderSize),
		readInterruptCh: make(chan struct{}),
	}
}

// Read reads data from the connection.
func (conn *BufferedReadConn) Read(b []byte) (n int, err error) {
	loop := conn.readLoop.Load()
	if loop != nil && len(b) == 0 {
		return 0, nil
	}
	select {
	case <-conn.readInterruptCh:
		return 0, os.ErrDeadlineExceeded
	default:
	}
	if loop == nil {
		return conn.rb.Read(b)
	}
	if len(loop.pending) > 0 {
		n = copy(b, loop.pending[loop.pendingOffset:])
		loop.pendingOffset += n
		if loop.pendingOffset == len(loop.pending) {
			loop.reusableChunks <- loop.pending[:cap(loop.pending)]
			loop.pending = nil
			loop.pendingOffset = 0
		}
		return n, nil
	}
	var timer *time.Timer
	var timeout <-chan time.Time
	if !loop.deadline.IsZero() {
		remaining := time.Until(loop.deadline)
		if remaining <= 0 {
			return 0, os.ErrDeadlineExceeded
		}
		timer = time.NewTimer(remaining)
		timeout = timer.C
	}
	select {
	case chunk, ok := <-loop.chunks:
		if timer != nil {
			timer.Stop()
		}
		if !ok {
			err = loop.err
			if err == nil {
				err = io.EOF
			}
			return 0, err
		}
		n = copy(b, chunk)
		if n < len(chunk) {
			loop.pending = chunk
			loop.pendingOffset = n
		} else {
			loop.reusableChunks <- chunk[:cap(chunk)]
		}
		return n, nil
	case <-timeout:
		return 0, os.ErrDeadlineExceeded
	case <-loop.done:
		if timer != nil {
			timer.Stop()
		}
		return 0, net.ErrClosed
	case <-conn.readInterruptCh:
		if timer != nil {
			timer.Stop()
		}
		return 0, os.ErrDeadlineExceeded
	}
}

// StartReadLoop starts a network reader after the connection handshake. The
// caller continues to decode packets from Read while the reader observes EOF,
// including TLS close_notify, during statement execution. The channel bounds
// read-ahead so a client cannot force unbounded buffering during a long query.
func (conn *BufferedReadConn) StartReadLoop() {
	conn.readLoopMu.Lock()
	defer conn.readLoopMu.Unlock()
	if conn.closed || conn.readLoop.Load() != nil {
		return
	}
	loop := &connReadLoop{
		chunks:         make(chan []byte, 4),
		done:           make(chan struct{}),
		reusableChunks: make(chan []byte, 4),
	}
	loop.alive.Store(true)
	conn.readLoop.Store(loop)
	conn.readLoopWG.Run(func() {
		defer close(loop.chunks)
		allocatedChunks := 0
		for {
			// Peek waits for data without allocating a second 16 KiB buffer
			// for every idle connection. This goroutine alone accesses rb.
			if _, err := conn.rb.Peek(1); err != nil {
				loop.err = err
				loop.alive.Store(false)
				return
			}
			var buf []byte
			select {
			case buf = <-loop.reusableChunks:
			default:
				if allocatedChunks < cap(loop.reusableChunks) {
					buf = make([]byte, DefaultReaderSize)
					allocatedChunks++
				} else {
					select {
					case buf = <-loop.reusableChunks:
					case <-loop.done:
						return
					}
				}
			}
			n, err := conn.rb.Read(buf)
			if err != nil {
				loop.err = err
				loop.alive.Store(false)
			}
			if n > 0 {
				select {
				case loop.chunks <- buf[:n]:
				case <-loop.done:
					return
				}
			} else {
				loop.reusableChunks <- buf
			}
			if err != nil {
				return
			}
		}
	})
}

// SetReadDeadline applies to the packet handler after StartReadLoop. The packet
// handler must set it before starting Read, never while a Read is pending. The
// background network reader ignores this deadline so it can detect peer closes
// during a query.
func (conn *BufferedReadConn) SetReadDeadline(t time.Time) error {
	if loop := conn.readLoop.Load(); loop != nil {
		loop.deadline = t
		return nil
	}
	return conn.Conn.SetReadDeadline(t)
}

// InterruptRead permanently interrupts packet reads when the connection is killed.
// The server registers connections after the handshake and starts the read loop
// before reading packets, so no pre-loop read can be pending when it calls this.
func (conn *BufferedReadConn) InterruptRead() {
	conn.interruptOnce.Do(func() { close(conn.readInterruptCh) })
}

// SetDeadline updates both the packet handler's read deadline and the
// underlying connection's write deadline. It must not run while Read is pending.
func (conn *BufferedReadConn) SetDeadline(t time.Time) error {
	if err := conn.SetReadDeadline(t); err != nil {
		return err
	}
	return conn.Conn.SetWriteDeadline(t)
}

// Close unblocks both the packet handler and the network reader.
func (conn *BufferedReadConn) Close() error {
	conn.readLoopMu.Lock()
	conn.closed = true
	if loop := conn.readLoop.Load(); loop != nil {
		loop.alive.Store(false)
		loop.closeOnce.Do(func() { close(loop.done) })
	}
	conn.readLoopMu.Unlock()
	err := conn.Conn.Close()
	conn.readLoopWG.Wait()
	return err
}

// IsAlive detects the connection is alive or not.
// return value < 0, means unknown
// return value = 0, means not alive
// return value = 1, means still alive
//
// Once StartReadLoop has started, the reader reports EOF independently of the
// packet handler. Before that, liveness is unknown.
func (conn *BufferedReadConn) IsAlive() int {
	if loop := conn.readLoop.Load(); loop != nil {
		if loop.alive.Load() {
			return 1
		}
		return 0
	}
	return -1
}
