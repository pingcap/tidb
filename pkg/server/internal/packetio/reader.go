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
)

// Command is a decoded command packet. Data excludes the command byte; it is
// owned by the consumer and remains valid across subsequent reads.
type Command struct {
	Data []byte
	Type byte
}

type packetReadResult struct {
	err     error
	data    []byte
	command byte
}

type packetReadLoop struct {
	requests chan bool // true: command; false: upload/authentication continuation
	results  chan packetReadResult
	done     chan struct{}
	// Orders the idle-read wakeup before decoding starts. It is never held
	// across a network read or a result delivery.
	mu sync.Mutex
}

// StartReadLoop moves packet decoding to a single background reader after TLS
// and compression negotiation. The caller must serialize ReadCommand/ReadPacket
// with writes and configuration changes, just as before startup. Request and
// result delivery transfer ownership of the bidirectional sequence counters.
// Between requests only bounded byte read-ahead runs, without touching packet
// state, so EOF (including TLS close_notify) can interrupt a running statement.
func (p *PacketIO) StartReadLoop() {
	if p.readLoop != nil {
		return
	}
	loop := &packetReadLoop{
		requests: make(chan bool, 1),
		results:  make(chan packetReadResult),
		done:     make(chan struct{}),
	}
	p.readLoop = loop
	if !p.bufReadConn.StartReadLoop(func() { p.runReadLoop(loop) }) {
		close(loop.done)
	}
}

func (p *PacketIO) runReadLoop(loop *packetReadLoop) {
	defer close(loop.done)
	// Handshake deadlines must not apply while the handler executes SQL.
	_ = p.bufReadConn.SetReadDeadline(time.Time{})
	prefetchStopped := false
	for {
		var command bool
		select {
		case command = <-loop.requests:
		default:
			if !prefetchStopped && p.bufReadConn.Buffered() < p.bufReadConn.Size() {
				// Peek retains bytes for the protocol decoder. Keep filling the
				// fixed buffer so a close after pending input is still observed.
				_, err := p.bufReadConn.Peek(p.bufReadConn.Buffered() + 1)
				prefetchStopped = err != nil
				continue
			}
			select {
			case command = <-loop.requests:
			case <-p.bufReadConn.Done():
				return
			}
		}

		// The requester may have woken an idle Peek with an expired deadline.
		// Wait until that wakeup is installed, then remove it before parsing.
		loop.mu.Lock()
		err := p.bufReadConn.SetReadDeadline(time.Time{})
		loop.mu.Unlock()
		result := packetReadResult{err: err}
		if err == nil {
			result = p.decodeRead(command)
		}
		// Never leave wait_timeout armed during query execution. A permanent
		// KILL interrupt cannot be cleared by this call.
		if err := p.bufReadConn.SetReadDeadline(time.Time{}); result.err == nil {
			result.err = err
		}
		select {
		case loop.results <- result:
		case <-p.bufReadConn.Done():
			return
		}
		prefetchStopped = false
	}
}

func (p *PacketIO) requestRead(command bool) packetReadResult {
	loop := p.readLoop
	loop.mu.Lock()
	select {
	case loop.requests <- command:
		// net.Conn permits concurrent deadline updates. This wakes an idle
		// Peek even when a compressed envelope already holds the next packet.
		_ = p.bufReadConn.SetReadDeadline(time.Now())
	case <-loop.done:
		loop.mu.Unlock()
		return packetReadResult{err: net.ErrClosed}
	}
	loop.mu.Unlock()
	select {
	case result := <-loop.results:
		return result
	case <-loop.done:
		// Wait for decoder exit before returning ownership to the handler.
		return packetReadResult{err: net.ErrClosed}
	}
}

func (p *PacketIO) decodeRead(command bool) packetReadResult {
	data, err := p.readPacket()
	result := packetReadResult{data: data, err: err}
	if command && err == nil {
		if len(data) == 0 {
			result.err = mysql.ErrMalformPacket
		} else {
			result.command, result.data = data[0], data[1:]
		}
	}
	return result
}

// ReadCommand reads a command rather than an upload or authentication reply.
// After StartReadLoop all framing, decompression and command extraction happen
// in the reader; the caller only receives the decoded command.
func (p *PacketIO) ReadCommand() (Command, error) {
	var result packetReadResult
	if p.readLoop == nil {
		result = p.decodeRead(true)
	} else {
		result = p.requestRead(true)
	}
	return Command{Type: result.command, Data: result.data}, result.err
}
