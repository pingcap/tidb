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

package packetio

import (
	"net"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	tidbutil "github.com/pingcap/tidb/pkg/util"
)

// Command is a decoded command packet. Data excludes the command byte; it is
// owned by the consumer and remains valid across subsequent reads.
type Command struct {
	Data []byte
	Type byte
}

// Short commands can go straight from one read to the next without scheduling
// a prefetch. Keep this well below SQLKiller's liveness check interval.
const idlePrefetchDelay = 25 * time.Millisecond

// The handler always owns packet decoding and both sequence counters.
// The background reader only peeks at the transport while SQL executes.
// mu grants exclusive access to the buffer, including during blocking reads.
type packetReadLoop struct {
	mu      sync.Mutex
	idleAt  time.Time
	parked  bool
	stopped bool
	resume  chan struct{}
}

// StartReadLoop starts bounded read-ahead after TLS and compression
// negotiation. The connection owner must finish startup before publishing
// the connection or allowing concurrent Close calls. As before startup,
// the handler must serialize packet reads, writes and configuration changes.
func (p *PacketIO) StartReadLoop() {
	if p.readLoop != nil {
		return
	}
	loop := &packetReadLoop{resume: make(chan struct{}, 1)}
	p.readLoop = loop
	// Clear handshake deadlines before a handler can interrupt the first Peek.
	_ = p.bufReadConn.SetReadDeadline(time.Time{})
	loop.mu.Lock()
	if !p.bufReadConn.StartReadLoop(func() { p.runReadLoop(loop) }) {
		loop.stopped = true
		loop.mu.Unlock()
	}
}

// runReadLoop starts with the lock held. It always reacquires it before
// exiting so that Close also joins any pending read in the handler.
func (p *PacketIO) runReadLoop(loop *packetReadLoop) {
	defer func() {
		loop.stopped = true
		loop.mu.Unlock()
	}()
	var timer *time.Timer
	for {
		// Continue past pending bytes to observe EOF or TLS close_notify
		// without consuming any bytes needed for the next packet.
		err := p.bufReadConn.PrepareIdleRead()
		for err == nil && p.bufReadConn.Buffered() < p.bufReadConn.Size() {
			_, err = p.bufReadConn.Peek(p.bufReadConn.Buffered() + 1)
		}
		// The buffer filled, the handler interrupted Peek, or the transport
		// failed. There is no more work until the handler reads a packet.
		loop.parked = true
		var timeout <-chan time.Time
		for {
			loop.mu.Unlock()
			select {
			case <-loop.resume:
			case <-timeout:
			case <-p.bufReadConn.Done():
				loop.mu.Lock()
				return
			}
			loop.mu.Lock()
			if loop.stopped {
				return
			}
			// The handler extends idleAt under mu. A timer that expires
			// during a blocked handler read waits here without polling.
			delay := time.Until(loop.idleAt)
			if delay <= 0 {
				break
			}
			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}
			timeout = timer.C
		}
	}
}

func (p *PacketIO) readWithPrefetch(loop *packetReadLoop) (data []byte, err error) {
	if !loop.mu.TryLock() {
		// The only other reader is the prefetcher. Wake a blocked Peek.
		// readPacket installs the request's own deadline before decoding.
		_ = p.bufReadConn.SetReadDeadline(time.Now())
		loop.mu.Lock()
	}
	defer loop.mu.Unlock()
	if loop.stopped {
		return nil, net.ErrClosed
	}
	defer tidbutil.Recover("server", "packet read", func() {
		loop.stopped = true
		select {
		case loop.resume <- struct{}{}:
		default:
		}
		data, err = nil, net.ErrClosed
	}, false)
	data, err = p.readPacket()
	// Uncompressed reads can defer the transport timer update until the
	// next header or idle prefetch. Both paths still check for KILL/Close.
	if err == nil && p.compressionAlgorithm == mysql.CompressionNone && p.readTimeout > 0 {
		err = p.bufReadConn.SetPacketReadTimeout(0)
	} else if clearErr := p.bufReadConn.SetReadDeadline(time.Time{}); err == nil {
		err = clearErr
	}
	if p.compressionAlgorithm == mysql.CompressionNone {
		loop.idleAt = time.Now().Add(idlePrefetchDelay)
	}
	if loop.parked {
		loop.parked = false
		loop.resume <- struct{}{}
	}
	return data, err
}

// ReadCommand reads a command rather than an upload or authentication reply.
func (p *PacketIO) ReadCommand() (Command, error) {
	data, err := p.ReadPacket()
	if err != nil {
		return Command{}, err
	}
	if len(data) == 0 {
		return Command{}, mysql.ErrMalformPacket
	}
	return Command{Type: data[0], Data: data[1:]}, nil
}
