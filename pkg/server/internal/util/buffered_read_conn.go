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
<<<<<<< HEAD
	"sync"
	"time"
=======
	"os"
	"sync"
	"sync/atomic"
	"time"

	tidbutil "github.com/pingcap/tidb/pkg/util"
>>>>>>> f611a281c40 (server: detect TLS client disconnects with a single packet reader (#73927))
)

// DefaultReaderSize is the default size of bufio.Reader.
const DefaultReaderSize = 16 * 1024

// BufferedReadConn owns a buffered transport and the lifetime of its protocol
// reader. After StartReadLoop, only the callback may access Read, Peek, Buffered,
// and Size; deadlines, interruption, liveness, and Close are concurrency-safe.
type BufferedReadConn struct {
	net.Conn
<<<<<<< HEAD
	rb *bufio.Reader
	// `mu` is for `IsAlive()` function.
	// We use this to ensure that `SetReadDeadline` is not called concurrently.
	mu *sync.Mutex
=======
	rb              *bufio.Reader
	done            chan struct{} // Closed under mu; also records that Close has begun.
	terminalReadErr error         // Only the reader accesses this retained terminal error.
	deadline        time.Time     // Protected by mu.
	readLoopWG      tidbutil.WaitGroupWrapper
	mu              sync.Mutex // Serializes Close, deadlines, and permanent interruption.
	alive           atomic.Int32
	interrupted     atomic.Bool
	started         bool // Only accessed by the connection owner during startup.
>>>>>>> f611a281c40 (server: detect TLS client disconnects with a single packet reader (#73927))
}

// NewBufferedReadConn creates a BufferedReadConn.
func NewBufferedReadConn(conn net.Conn) *BufferedReadConn {
<<<<<<< HEAD
	return &BufferedReadConn{
		mu:   &sync.Mutex{},
=======
	buffered := &BufferedReadConn{
>>>>>>> f611a281c40 (server: detect TLS client disconnects with a single packet reader (#73927))
		Conn: conn,
		rb:   bufio.NewReaderSize(conn, DefaultReaderSize),
		done: make(chan struct{}),
	}
	buffered.alive.Store(-1)
	return buffered
}

<<<<<<< HEAD
// Read reads data from the connection.
func (conn BufferedReadConn) Read(b []byte) (n int, err error) {
	return conn.rb.Read(b)
}

// Peek peeks from the connection.
func (conn BufferedReadConn) Peek(n int) ([]byte, error) {
	return conn.rb.Peek(n)
}

// IsAlive detects the connection is alive or not.
// return value < 0, means unknow
// return value = 0, means not alive
// return value = 1, means still alive
func (conn BufferedReadConn) IsAlive() int {
	if conn.mu.TryLock() {
		defer conn.mu.Unlock()
		err := conn.SetReadDeadline(time.Now().Add(30 * time.Microsecond))
		if err != nil {
			return -1
		}
		// nolint:errcheck
		defer conn.SetReadDeadline(time.Time{})
		// At the TCP level, a successful `Peek` operation doesn't guarantee
		// the connection remains active. However, in the MySQL protocol,
		// clients shouldn't send new data while the server is processing SQL.
		// Therefore, we can safely assume `Peek` won't intercept any data
		// during this period. Even if `Peek` does capture data, it only means
		// the liveness check might be inaccurate - this won't impact the
		// actual connection state or its operations.
		_, err = conn.Peek(1)
		if err == io.EOF {
			return 0
		} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return 1
		}
=======
// Read reads buffered bytes before returning a terminal error observed by Peek.
func (conn *BufferedReadConn) Read(data []byte) (int, error) {
	if err := conn.readStopped(); err != nil {
		return 0, err
	}
	if len(data) == 0 {
		return 0, nil
	}
	if conn.rb.Buffered() == 0 && conn.terminalReadErr != nil {
		return 0, conn.terminalReadErr
	}
	n, err := conn.rb.Read(data)
	if n == 0 && conn.shouldRetryReadTimeout(err) {
		n, err = conn.rb.Read(data)
	}
	conn.observeReadError(err)
	return n, err
}

// Peek returns buffered bytes without consuming them. Terminal transport errors
// are retained because bufio.Reader.Peek clears its underlying read error.
func (conn *BufferedReadConn) Peek(n int) ([]byte, error) {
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

// A read returning both bytes and a timeout can leave the timeout in bufio
// after an idle Peek succeeds. Once the wake deadline is cleared or refreshed,
// that cached error must not abort decoding or stop subsequent idle prefetch.
// Retry once only while the current deadline still allows reading.
func (conn *BufferedReadConn) shouldRetryReadTimeout(err error) bool {
	if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
		return false
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	return conn.readStopped() == nil &&
		(conn.deadline.IsZero() || time.Now().Before(conn.deadline))
}

// Buffered reports the number of bytes available without a transport read.
func (conn *BufferedReadConn) Buffered() int {
	return conn.rb.Buffered()
}

// Size returns the fixed capacity available for idle prefetch.
func (conn *BufferedReadConn) Size() int {
	return conn.rb.Size()
}

func (conn *BufferedReadConn) readStopped() error {
	if conn.interrupted.Load() {
		return os.ErrDeadlineExceeded
	}
	if conn.isClosed() {
		return net.ErrClosed
>>>>>>> f611a281c40 (server: detect TLS client disconnects with a single packet reader (#73927))
	}
	return -1
}

func (conn *BufferedReadConn) isClosed() bool {
	select {
	case <-conn.done:
		return true
	default:
		return false
	}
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

// StartReadLoop starts exactly one protocol reader after the connection
// handshake. It returns false if the reader already started or Close ran first.
// The connection owner must finish startup before publishing the connection to
// other goroutines. Startup must not run concurrently with Close.
// The callback must return when Done closes. After a terminal transport error,
// it may continue serving buffered bytes and the retained error until Close.
// Reader panics are recovered and logged, and any exit marks the connection dead.
// The connection owner remains responsible for calling Close.
func (conn *BufferedReadConn) StartReadLoop(readLoop func()) bool {
	if conn.isClosed() || conn.started {
		return false
	}
	conn.started = true
	conn.alive.CompareAndSwap(-1, 1)
	conn.readLoopWG.RunWithLog(func() {
		defer conn.alive.Store(0)
		readLoop()
	})
	return true
}

// Done closes when Close begins, before it waits for the reader to finish.
func (conn *BufferedReadConn) Done() <-chan struct{} {
	return conn.done
}

// SetReadDeadline updates the transport deadline without undoing a permanent
// interruption. It can also wake an idle protocol reader blocked in Peek.
func (conn *BufferedReadConn) SetReadDeadline(deadline time.Time) error {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if err := conn.readStopped(); err != nil {
		return err
	}
	if err := conn.Conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	conn.deadline = deadline
	return nil
}

// AbortReads permanently interrupts reads, including reads of buffered data.
// Serialization with SetReadDeadline prevents a later refresh from undoing KILL.
func (conn *BufferedReadConn) AbortReads() {
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.interrupted.Swap(true) || conn.isClosed() {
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

// Close unblocks transport reads and packet waiters, then joins the reader.
func (conn *BufferedReadConn) Close() error {
	conn.mu.Lock()
	if !conn.isClosed() {
		conn.alive.Store(0)
		close(conn.done)
	}
	conn.mu.Unlock()
	err := conn.Conn.Close()
	conn.readLoopWG.Wait()
	return err
}

// IsAlive returns -1 before the reader starts, 1 while the peer is presumed
// alive, and 0 after a terminal read error, reader exit, or Close. A full prefetch
// buffer can delay EOF detection until the protocol reader consumes buffered bytes.
func (conn *BufferedReadConn) IsAlive() int {
	return int(conn.alive.Load())
}
