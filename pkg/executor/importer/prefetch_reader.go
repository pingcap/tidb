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

package importer

import (
	"io"
	"sync"
)

const (
	prefetchBlockSize = 1 << 20 // 1 MiB per prefetch block
	prefetchQueueLen  = 2       // at most 2 blocks in flight (+1 active = 3 MiB max)
)

type prefetchChunk struct {
	buf []byte
	err error
}

// prefetchReadSeekCloser wraps a remote io.ReadSeekCloser with a lazy
// double-buffered background reader so cloud-storage HTTP reads overlap with
// CSV parsing and KV encoding.
type prefetchReadSeekCloser struct {
	base io.ReadSeekCloser

	started bool
	closed  bool
	pos     int64 // logical stream position observed by caller

	dataCh chan prefetchChunk
	freeCh chan []byte
	stopCh chan struct{}
	wg     sync.WaitGroup

	cur     []byte
	curOrig []byte
	eofErr  error
}

func newPrefetchReadSeekCloser(base io.ReadSeekCloser) *prefetchReadSeekCloser {
	return &prefetchReadSeekCloser{
		base: base,
	}
}

func (p *prefetchReadSeekCloser) startPrefetch() {
	if p.started {
		return
	}
	p.started = true
	p.dataCh = make(chan prefetchChunk, prefetchQueueLen)
	p.freeCh = make(chan []byte, prefetchQueueLen+1)
	p.stopCh = make(chan struct{})
	p.wg.Add(1)
	go p.readLoop()
}

func (p *prefetchReadSeekCloser) stopPrefetch() {
	if !p.started {
		return
	}
	close(p.stopCh)
	p.wg.Wait()
	p.started = false
	p.cur = nil
	p.curOrig = nil
	p.eofErr = nil
	p.dataCh = nil
	p.freeCh = nil
	p.stopCh = nil
}

func (p *prefetchReadSeekCloser) acquireBuf() []byte {
	select {
	case b := <-p.freeCh:
		return b[:cap(b)]
	default:
		return make([]byte, prefetchBlockSize)
	}
}

func (p *prefetchReadSeekCloser) readLoop() {
	defer p.wg.Done()
	defer close(p.dataCh)
	for {
		select {
		case <-p.stopCh:
			return
		default:
		}
		buf := p.acquireBuf()
		// ReadFull fills a full 1 MiB block from S3/KS3 per handoff when available,
		// minimizing channel traffic while preserving partial reads before EOF/error.
		n, err := io.ReadFull(p.base, buf)
		if err == io.ErrUnexpectedEOF {
			err = io.EOF
		}
		var chunk prefetchChunk
		if n > 0 {
			chunk.buf = buf[:n]
		}
		if err != nil {
			chunk.err = err
		}
		select {
		case p.dataCh <- chunk:
		case <-p.stopCh:
			return
		}
		if err != nil {
			return
		}
	}
}

func (p *prefetchReadSeekCloser) Read(dst []byte) (int, error) {
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if !p.started {
		p.startPrefetch()
	}
	for len(p.cur) == 0 {
		if p.curOrig != nil {
			select {
			case p.freeCh <- p.curOrig:
			default:
			}
			p.curOrig = nil
		}
		if p.eofErr != nil {
			return 0, p.eofErr
		}
		chunk, ok := <-p.dataCh
		if !ok {
			return 0, io.EOF
		}
		p.curOrig = chunk.buf
		p.cur = chunk.buf
		p.eofErr = chunk.err
		if len(p.cur) == 0 && p.eofErr != nil {
			return 0, p.eofErr
		}
	}
	n := copy(dst, p.cur)
	p.cur = p.cur[n:]
	p.pos += int64(n)
	if len(p.cur) == 0 && p.curOrig != nil {
		select {
		case p.freeCh <- p.curOrig:
		default:
		}
		p.curOrig = nil
	}
	return n, nil
}

func (p *prefetchReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	if p.started {
		// Stop background reader before seeking underlying reader.
		p.stopPrefetch()
		if whence == io.SeekCurrent {
			// Underlying reader is ahead of p.pos due to prefetched bytes;
			// translate SeekCurrent to absolute SeekStart using logical p.pos.
			offset = p.pos + offset
			whence = io.SeekStart
		}
	}
	newPos, err := p.base.Seek(offset, whence)
	if err == nil {
		p.pos = newPos
	}
	return newPos, err
}

func (p *prefetchReadSeekCloser) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	p.stopPrefetch()
	return p.base.Close()
}
