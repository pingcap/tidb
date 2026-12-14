// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package simplesst

import (
	"context"

	"github.com/pingcap/tidb/pkg/objstore/objectio"
)

const (
	statSuffix = "_stat"
	dupSuffix  = "_dup"
	// LengthBytes we use uint64 to store the length of key and value.
	LengthBytes = 8
)

// KeyValueStore stores key-value pairs and maintains the range properties.
type KeyValueStore struct {
	dataWriter objectio.Writer
	blockWr    *s2BlockWriter

	rc     *RangePropertiesCollector
	ctx    context.Context
	offset uint64
}

// NewKeyValueStore creates a new KeyValueStore. The data will be written to the
// given dataWriter and range properties will be maintained in the given
// RangePropertiesCollector.
func NewKeyValueStore(
	ctx context.Context,
	dataWriter objectio.Writer,
	rangePropertiesCollector *RangePropertiesCollector,
) *KeyValueStore {
	kvStore := &KeyValueStore{
		dataWriter: dataWriter,
		ctx:        ctx,
		rc:         rangePropertiesCollector,
	}
	return kvStore
}

// newCompressedKeyValueStore creates a KeyValueStore that writes S2-compressed
// blocks aligned with RangePropertiesCollector boundaries.
func newCompressedKeyValueStore(
	ctx context.Context,
	dataWriter objectio.Writer,
	rangePropertiesCollector *RangePropertiesCollector,
) *KeyValueStore {
	return &KeyValueStore{
		dataWriter: dataWriter,
		blockWr:    newS2BlockWriter(dataWriter, rangePropertiesCollector),
		rc:         rangePropertiesCollector,
		ctx:        ctx,
	}
}

// addEncodedData saves encoded key-value pairs to the KeyValueStore.
// data layout: keyLen + valueLen + key + value. If the accumulated
// size or key count exceeds the given distance, a new range property will be
// appended to the RangePropertiesCollector with current status.
// `key` must be in strictly ascending order for invocations of a KeyValueStore.
func (s *KeyValueStore) addEncodedData(data []byte) error {
	if s.blockWr != nil {
		err := s.blockWr.writeEncodedKV(s.ctx, data)
		s.offset = s.blockWr.offset
		return err
	}
	_, err := s.dataWriter.Write(s.ctx, data)
	if err != nil {
		return err
	}

	s.offset += uint64(len(data))
	if s.rc != nil {
		s.rc.onNextEncodedData(data, s.offset)
	}

	return nil
}

// Offset returns the current offset of the KeyValueStore.
func (s *KeyValueStore) Offset() uint64 {
	return s.offset
}

// AddRawKV add a raw key-value pair to the KeyValueStore.
func (s *KeyValueStore) AddRawKV(key, val []byte) error {
	length := len(key) + len(val) + LengthBytes*2
	buf := make([]byte, length)
	encodeToBuf(buf, key, val)
	return s.addEncodedData(buf[:length])
}

// FinishFlush flushes any buffered compressed block and appends the final range property.
func (s *KeyValueStore) FinishFlush() error {
	if s.blockWr != nil {
		err := s.blockWr.finish(s.ctx)
		s.offset = s.blockWr.offset
		return err
	}
	if s.rc != nil {
		s.rc.onFileEnd()
	}
	return nil
}

// Finish closes the KeyValueStore and append the last range property.
func (s *KeyValueStore) Finish() {
	if s.rc != nil {
		s.rc.onFileEnd()
	}
}
