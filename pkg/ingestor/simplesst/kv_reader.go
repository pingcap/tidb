// Copyright 2023 PingCAP, Inc.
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

package simplesst

import (
	"context"
	"encoding/binary"
	goerrors "errors"
	"io"

	"github.com/docker/go-units"
	"github.com/klauspost/compress/s2"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

var (
	// DefaultReadBufferSize default read buf size of KVReader, this buf is split
	// into 3 parts, 2 for prefetch from storage, 1 for read by user.
	DefaultReadBufferSize = 64 * units.KiB
)

// KVReader reads a file in sorted KV format.
// the format is as follows:
//   - <kv-pair-block><kv-pair-block>....
//   - each <kv-pair-block> is <key-len><value-len><key><value>
//   - <key-len> and <value-len> are uint64 in big-endian
type KVReader struct {
	byteReader *byteReader
	decompBuf  []byte
	decompPos  int
}

func (r *KVReader) getFileSize() (int64, error) {
	return r.byteReader.storageReader.GetFileSize()
}

// NewKVReader creates a KV reader.
func NewKVReader(
	ctx context.Context,
	name string,
	store storeapi.Storage,
	initFileOffset uint64,
	bufSize int,
) (*KVReader, error) {
	// some test use very random buf size, might < 3
	oneThird := max(bufSize/3, 1)
	sr, err := openStoreReaderAndSeek(ctx, store, name, initFileOffset, oneThird*2)
	if err != nil {
		return nil, err
	}
	br, err := newByteReader(ctx, sr, oneThird)
	if err != nil {
		return nil, err
	}
	return &KVReader{
		byteReader: br,
	}, nil
}

// NextKV reads the next key-value pair from the reader.
// the returned key and value will be reused in later calls, so if the caller want
// to save the KV for later use, it should copy the key and value.
func (r *KVReader) NextKV() (key, val []byte, err error) {
	if r.decompPos < len(r.decompBuf) {
		return r.nextFromDecompBuf()
	}
	lenBytes, err := r.byteReader.readNBytes(8)
	if err != nil {
		return nil, nil, err
	}
	firstWord := binary.BigEndian.Uint64(lenBytes)
	if firstWord == s2BlockMagic {
		hdr, err := r.byteReader.readNBytes(8)
		if err != nil {
			return nil, nil, noEOF(err)
		}
		compLen := int(binary.BigEndian.Uint32(hdr[0:4]))
		rawLen := int(binary.BigEndian.Uint32(hdr[4:8]))
		if compLen <= 0 || compLen > s2MaxBlockSize || rawLen <= 0 || rawLen > s2MaxBlockSize {
			return nil, nil, errors.Errorf("invalid compressed block header: compLen=%d rawLen=%d", compLen, rawLen)
		}
		compBytes, err := r.byteReader.readNBytes(compLen)
		if err != nil {
			return nil, nil, noEOF(err)
		}
		if cap(r.decompBuf) < rawLen {
			r.decompBuf = make([]byte, rawLen)
		} else {
			r.decompBuf = r.decompBuf[:rawLen]
		}
		decoded, err := s2.Decode(r.decompBuf, compBytes)
		if err != nil {
			return nil, nil, errors.Annotate(err, "s2 decode simplesst block failed")
		}
		if len(decoded) != rawLen {
			return nil, nil, errors.Errorf("s2 decoded length mismatch: got %d, want %d", len(decoded), rawLen)
		}
		r.decompBuf = decoded
		r.decompPos = 0
		return r.nextFromDecompBuf()
	}
	keyLen := int(firstWord)
	lenBytes, err = r.byteReader.readNBytes(8)
	if err != nil {
		return nil, nil, noEOF(err)
	}
	valLen := int(binary.BigEndian.Uint64(lenBytes))
	keyAndValue, err := r.byteReader.readNBytes(keyLen + valLen)
	if err != nil {
		return nil, nil, noEOF(err)
	}
	return keyAndValue[:keyLen], keyAndValue[keyLen:], nil
}

func (r *KVReader) nextFromDecompBuf() (key, val []byte, err error) {
	pos := r.decompPos
	buf := r.decompBuf
	if pos+2*LengthBytes > len(buf) {
		return nil, nil, io.ErrUnexpectedEOF
	}
	keyLen := int(binary.BigEndian.Uint64(buf[pos : pos+LengthBytes]))
	valLen := int(binary.BigEndian.Uint64(buf[pos+LengthBytes : pos+2*LengthBytes]))
	end := pos + 2*LengthBytes + keyLen + valLen
	if end > len(buf) {
		return nil, nil, io.ErrUnexpectedEOF
	}
	r.decompPos = end
	keyStart := pos + 2*LengthBytes
	return buf[keyStart : keyStart+keyLen], buf[keyStart+keyLen : end], nil
}

// EnableConcurrentRead enable concurrent read for the reader.
func (r *KVReader) EnableConcurrentRead(
	store storeapi.Storage,
	filename string,
	concurrency int,
	bufSizePerConc int,
	bufferPool *membuf.Buffer,
) {
	r.byteReader.enableConcurrentRead(store, filename, concurrency, bufSizePerConc, bufferPool)
}

// SwitchConcurrentMode switch between concurrent read and normal read.
func (r *KVReader) SwitchConcurrentMode(useConcurrent bool) error {
	return r.byteReader.switchConcurrentMode(useConcurrent)
}

// noEOF converts the EOF error to io.ErrUnexpectedEOF.
func noEOF(err error) error {
	if goerrors.Is(err, io.EOF) {
		logutil.BgLogger().Warn("unexpected EOF", zap.Error(errors.Trace(err)))
		return io.ErrUnexpectedEOF
	}
	return err
}

// Close the reader.
func (r *KVReader) Close() error {
	if p := r.byteReader.concurrentReader.largeBufferPool; p != nil {
		p.Destroy()
	}
	return r.byteReader.Close()
}
