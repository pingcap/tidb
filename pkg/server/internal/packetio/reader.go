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
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/parser/mysql"
)

const (
	ownerReader int32 = iota
	ownerHandler
	ownerDecoding
)

const idlePrefetchGrace = 10 * time.Millisecond

// Command is a decoded command packet. Data excludes the command byte; it is
// owned by the consumer and remains valid across subsequent reads.
type Command struct {
	Data []byte
	Type byte
}

type packetReadKind uint8

const (
	readPacketPayload packetReadKind = iota
	readCommandPacket
)

type packetReadResult struct {
	err         error
	data        []byte
	commandType byte
}

// packetReadLoop separates transport read-ahead from protocol decoding.
// A request selects command parsing or a raw upload/authentication payload and
// hands packet-state ownership to the reader until it delivers the result.
// Reads and writes share sequence counters, so decoding must wait for the
// handler's preceding writes, counter resets, and configuration changes. A
// results-only channel, even unbuffered, would block delivery but not the
// decoding that precedes it.
//
// Between requests the reader only prefetches transport bytes. Eagerly decoding
// another packet and blocking on its result would also stop further reads that
// could observe EOF or TLS close_notify while the handler executes a statement.
type packetReadLoop struct {
	requests chan packetReadKind
	results  chan packetReadResult
	// Unlike bufReadConn.Done, decoderDone closes only after the decoder exits and
	// can no longer touch packet state.
	decoderDone chan struct{}
	// Orders the idle-read wakeup before decoding starts. It is never held
	// across a network read or a result delivery.
	wakeMu sync.Mutex
	owner  atomic.Int32
	cmdSeq atomic.Uint64
}

// StartReadLoop moves packet decoding to a single background reader after TLS
// and compression negotiation. The connection owner must finish startup before
// publishing the connection or allowing concurrent Close calls.
// The caller must serialize ReadCommand/ReadPacket
// with writes and configuration changes, just as before startup. Request and
// result delivery transfer ownership of the bidirectional sequence counters.
// Between requests only bounded byte read-ahead runs, without touching packet
// state, so EOF (including TLS close_notify) can interrupt a running statement.
func (p *PacketIO) StartReadLoop() {
	if p.readLoop != nil {
		return
	}
	loop := &packetReadLoop{
		requests:    make(chan packetReadKind, 1),
		results:     make(chan packetReadResult),
		decoderDone: make(chan struct{}),
	}
	loop.owner.Store(ownerReader)
	p.readLoop = loop
	if !p.bufReadConn.StartReadLoop(func() { p.runReadLoop(loop) }) {
		close(loop.decoderDone)
	}
}

func (p *PacketIO) runReadLoop(loop *packetReadLoop) {
	defer close(loop.decoderDone)
	// Handshake deadlines must not apply while the handler executes SQL.
	_ = p.bufReadConn.SetReadDeadline(time.Time{})
	p.deadlineArmed = false
	p.armedTimeout = 0
	p.lastDeadlineNano = 0
	idleTimer := time.NewTimer(idlePrefetchGrace)
	idleTimer.Stop()
	defer idleTimer.Stop()
	for {
		kind, ok := p.waitForReadRequest(loop)
		if !ok {
			return
		}
		result := p.handleReadRequest(loop, kind)
		if result.err == nil && kind == readCommandPacket && p.compressionAlgorithm == mysql.CompressionNone {
			loop.cmdSeq.Add(1)
			loop.owner.Store(ownerHandler)
			select {
			case loop.results <- result:
			case <-p.bufReadConn.Done():
				return
			}
			if !p.waitForHandlerIdle(loop, idleTimer) {
				return
			}
			continue
		}
		select {
		case loop.results <- result:
		case <-p.bufReadConn.Done():
			return
		}
	}
}

func (p *PacketIO) waitForHandlerIdle(loop *packetReadLoop, idleTimer *time.Timer) bool {
	seenSeq := loop.cmdSeq.Load()
	for {
		idleTimer.Reset(idlePrefetchGrace)
		select {
		case <-p.bufReadConn.Done():
			return false
		case kind := <-loop.requests:
			loop.owner.Store(ownerReader)
			result := p.handleReadRequest(loop, kind)
			if result.err == nil && kind == readCommandPacket && p.compressionAlgorithm == mysql.CompressionNone {
				loop.cmdSeq.Add(1)
				loop.owner.Store(ownerHandler)
				select {
				case loop.results <- result:
				case <-p.bufReadConn.Done():
					return false
				}
				seenSeq = loop.cmdSeq.Load()
				continue
			}
			select {
			case loop.results <- result:
			case <-p.bufReadConn.Done():
				return false
			}
			return true
		case <-idleTimer.C:
			curSeq := loop.cmdSeq.Load()
			if curSeq != seenSeq {
				seenSeq = curSeq
				continue
			}
			if loop.owner.CompareAndSwap(ownerHandler, ownerReader) {
				if p.deadlineArmed {
					_ = p.bufReadConn.SetReadDeadline(time.Time{})
					p.deadlineArmed = false
					p.armedTimeout = 0
					p.lastDeadlineNano = 0
				}
				return true
			}
		}
	}
}

func (p *PacketIO) waitForReadRequest(loop *packetReadLoop) (packetReadKind, bool) {
	prefetchStopped := false
	for {
		// Prioritize queued requests over idle prefetch and transport shutdown.
		select {
		case kind := <-loop.requests:
			return kind, true
		default:
		}
		if !prefetchStopped && p.bufReadConn.Buffered() < p.bufReadConn.Size() {
			// bufio.Reader.Peek may read from the transport while retaining bytes
			// for the decoder. Buffered()+1 requires more input (or an error),
			// instead of repeatedly inspecting the same bytes. The transport
			// read can fill the remaining buffer; it is not a one-byte read.
			// Repeating this lets us observe EOF/TLS close_notify after pending
			// input, while retaining that input for the decoder. A full buffer
			// delays further EOF detection until decoding consumes some bytes.
			// requestRead wakes a blocked Peek with an immediate deadline.
			_, err := p.bufReadConn.Peek(p.bufReadConn.Buffered() + 1)
			prefetchStopped = err != nil
			continue
		}
		select {
		case kind := <-loop.requests:
			return kind, true
		case <-p.bufReadConn.Done():
			return 0, false
		}
	}
}

func (p *PacketIO) handleReadRequest(loop *packetReadLoop, kind packetReadKind) packetReadResult {
	// The requester may have woken an idle Peek with an expired deadline.
	// Wait until that wakeup is installed, then remove it before parsing.
	loop.wakeMu.Lock()
	err := p.bufReadConn.SetReadDeadline(time.Time{})
	loop.wakeMu.Unlock()
	result := packetReadResult{err: err}
	if err == nil {
		result = p.decodeRead(kind)
	}
	// Never leave wait_timeout armed during query execution. A permanent
	// KILL interrupt cannot be cleared by this call.
	if err := p.bufReadConn.SetReadDeadline(time.Time{}); result.err == nil {
		result.err = err
	}
	return result
}

func (p *PacketIO) requestRead(kind packetReadKind) packetReadResult {
	loop := p.readLoop
	loop.wakeMu.Lock()
	select {
	case loop.requests <- kind:
		// net.Conn permits concurrent deadline updates. This wakes an idle
		// Peek even when a compressed envelope already holds the next packet.
		_ = p.bufReadConn.SetReadDeadline(time.Now())
	case <-loop.decoderDone:
		loop.wakeMu.Unlock()
		return packetReadResult{err: net.ErrClosed}
	}
	loop.wakeMu.Unlock()
	select {
	case result := <-loop.results:
		return result
	case <-loop.decoderDone:
		// Wait for decoder exit before returning ownership to the handler.
		return packetReadResult{err: net.ErrClosed}
	}
}

func (p *PacketIO) decodeRead(kind packetReadKind) packetReadResult {
	data, err := p.readPacket()
	result := packetReadResult{data: data, err: err}
	if kind != readCommandPacket || err != nil {
		return result
	}
	if len(data) == 0 {
		result.err = mysql.ErrMalformPacket
		return result
	}
	result.commandType, result.data = data[0], data[1:]
	return result
}

func (p *PacketIO) readLoopCall(kind packetReadKind) packetReadResult {
	loop := p.readLoop
	select {
	case <-loop.decoderDone:
		return packetReadResult{err: net.ErrClosed}
	default:
	}
	if p.compressionAlgorithm == mysql.CompressionNone && loop.owner.CompareAndSwap(ownerHandler, ownerDecoding) {
		result := p.decodeRead(kind)
		loop.cmdSeq.Add(1)
		loop.owner.Store(ownerHandler)
		return result
	}
	return p.requestRead(kind)
}

// ReadCommand reads a command rather than an upload or authentication reply.
// After StartReadLoop all framing, decompression and command extraction happen
// in the reader; the caller only receives the decoded command.
func (p *PacketIO) ReadCommand() (Command, error) {
	var result packetReadResult
	if p.readLoop == nil {
		result = p.decodeRead(readCommandPacket)
	} else {
		result = p.readLoopCall(readCommandPacket)
	}
	return Command{Type: result.commandType, Data: result.data}, result.err
}
