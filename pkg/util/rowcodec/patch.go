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

package rowcodec

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/types"
)

// RowPatcher parses a Row Format V2 byte slice and splices a new column into it
// without decoding or re-encoding untouched columns.
type RowPatcher struct {
	row
	valBuf []byte
}

// Parse parses a V2 row into the patcher without copying column payloads.
func (p *RowPatcher) Parse(rawRow []byte) error {
	return p.row.fromBytes(rawRow)
}

// HasCol reports whether colID is present (null or non-null) in the parsed row.
func (p *RowPatcher) HasCol(colID int64) bool {
	_, _, notFound := p.row.findColID(colID)
	return !notFound
}

// DecodeCol decodes a single column from the parsed V2 row.
// If the column is not present in the row, found is false.
// If the column is present and NULL, found is true and d.IsNull() is true.
func (p *RowPatcher) DecodeCol(col *ColInfo, loc *time.Location) (d types.Datum, found bool, err error) {
	idx, isNil, notFound := p.row.findColID(col.ID)
	if notFound {
		return d, false, nil
	}
	if isNil {
		d.SetNull()
		return d, true, nil
	}
	d, err = decodeColDatum(col, p.row.getData(idx), loc)
	return d, true, err
}

// InsertCol splices a new column (which must not already exist in the parsed row)
// into the parsed V2 row and appends the resulting V2 row bytes to dst.
//
// Untouched columns are copied verbatim without decoding or re-encoding.
// If checksum is RawChecksum, a version-2 raw handle checksum is appended.
func (p *RowPatcher) InsertCol(
	newColID int64,
	val *types.Datum,
	loc *time.Location,
	checksum Checksum,
	dst []byte,
) ([]byte, error) {
	if newColID < 0 || newColID > math.MaxUint32 {
		return nil, errors.Errorf("invalid column id %d", newColID)
	}
	if p.HasCol(newColID) {
		return nil, errors.Errorf("column id %d already exists in row", newColID)
	}

	var (
		newValBytes []byte
		encodeErr   error
	)
	isNull := val.IsNull()
	if !isNull {
		p.valBuf, encodeErr = encodeValueDatum(loc, val, p.valBuf[:0])
		newValBytes = p.valBuf
	}

	oldLarge := p.row.large()
	oldNotNull := int(p.row.numNotNullCols)
	oldNull := int(p.row.numNullCols)
	newNotNull := oldNotNull
	newNull := oldNull
	if isNull {
		newNull++
	} else {
		newNotNull++
	}
	if newNotNull > math.MaxUint16 || newNull > math.MaxUint16 {
		return nil, errors.Errorf("too many columns in row: notNull=%d null=%d", newNotNull, newNull)
	}

	newDataLen := len(p.row.data) + len(newValBytes)
	newLarge := oldLarge || newColID > math.MaxUint8 || newDataLen > math.MaxUint16

	rc, hasRawChecksum := checksum.(RawChecksum)
	var flags byte
	if newLarge {
		flags |= rowFlagLarge
	}
	if hasRawChecksum {
		flags |= rowFlagChecksum
	}

	colIDBytes := 1
	offsetBytes := 2
	if newLarge {
		colIDBytes = 4
		offsetBytes = 4
	}
	needed := 6 + (newNotNull+newNull)*colIDBytes + newNotNull*offsetBytes + newDataLen
	if hasRawChecksum {
		needed += 5
	}
	dst = slices.Grow(dst, needed)
	start := len(dst)

	// Header: ver(1) + flags(1) + numNotNull(2) + numNull(2)
	dst = append(dst,
		CodecVer,
		flags,
		byte(newNotNull), byte(newNotNull>>8),
		byte(newNull), byte(newNull>>8),
	)

	if isNull {
		pos := p.findInsertPos(oldNotNull, oldNotNull+oldNull, newColID) - oldNotNull
		// Not-null column IDs unchanged.
		dst = p.appendColIDsRange(dst, 0, oldNotNull, oldLarge, newLarge)
		// Null column IDs with newColID inserted at pos.
		dst = p.appendColIDsRange(dst, oldNotNull, oldNotNull+pos, oldLarge, newLarge)
		dst = appendSingleColID(dst, newColID, newLarge)
		dst = p.appendColIDsRange(dst, oldNotNull+pos, oldNotNull+oldNull, oldLarge, newLarge)
		// Offsets and data unchanged.
		dst = p.appendOffsetsRange(dst, 0, oldNotNull, 0, oldLarge, newLarge)
		dst = append(dst, p.row.data...)
	} else {
		pos := p.findInsertPos(0, oldNotNull, newColID)
		// Not-null column IDs with newColID inserted at pos.
		dst = p.appendColIDsRange(dst, 0, pos, oldLarge, newLarge)
		dst = appendSingleColID(dst, newColID, newLarge)
		dst = p.appendColIDsRange(dst, pos, oldNotNull, oldLarge, newLarge)
		// Null column IDs unchanged.
		dst = p.appendColIDsRange(dst, oldNotNull, oldNotNull+oldNull, oldLarge, newLarge)

		// Offsets.
		var insertDataOff uint32
		if pos > 0 {
			_, insertDataOff = p.row.getOffsets(pos - 1)
		}
		delta := uint32(len(newValBytes))
		dst = p.appendOffsetsRange(dst, 0, pos, 0, oldLarge, newLarge)
		dst = appendSingleOffset(dst, insertDataOff+delta, newLarge)
		dst = p.appendOffsetsRange(dst, pos, oldNotNull, delta, oldLarge, newLarge)

		// Column data.
		if pos == oldNotNull {
			dst = append(dst, p.row.data...)
			dst = append(dst, newValBytes...)
		} else {
			dst = append(dst, p.row.data[:insertDataOff]...)
			dst = append(dst, newValBytes...)
			dst = append(dst, p.row.data[insertDataOff:]...)
		}
	}

	if hasRawChecksum {
		dst = append(dst, checksumVersionRawHandle)
		sum := crc32.Checksum(dst[start:], crc32.IEEETable)
		sum = crc32.Update(sum, crc32.IEEETable, rc.Handle.Encoded())
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}

	return dst, encodeErr
}

// ReplaceCol replaces colID's value in-place in the parsed V2 row (or inserts
// colID if it is not present) and appends the resulting V2 row bytes to dst.
// Untouched columns are copied verbatim without decoding or re-encoding.
func (p *RowPatcher) ReplaceCol(
	colID int64,
	val *types.Datum,
	loc *time.Location,
	checksum Checksum,
	dst []byte,
) ([]byte, error) {
	if colID < 0 || colID > math.MaxUint32 {
		return nil, errors.Errorf("invalid column id %d", colID)
	}
	oldIdx, oldIsNil, notFound := p.row.findColID(colID)
	if notFound {
		return p.InsertCol(colID, val, loc, checksum, dst)
	}

	var (
		newValBytes []byte
		encodeErr   error
	)
	newIsNull := val.IsNull()
	if !newIsNull {
		p.valBuf, encodeErr = encodeValueDatum(loc, val, p.valBuf[:0])
		newValBytes = p.valBuf
	}

	oldLarge := p.row.large()
	oldNotNull := int(p.row.numNotNullCols)
	oldNull := int(p.row.numNullCols)

	var oldStart, oldEnd uint32
	if !oldIsNil {
		oldStart, oldEnd = p.row.getOffsets(oldIdx)
	}
	oldValLen := int(oldEnd - oldStart)
	newNotNull := oldNotNull
	newNull := oldNull
	switch {
	case oldIsNil && !newIsNull:
		newNull--
		newNotNull++
	case !oldIsNil && newIsNull:
		newNotNull--
		newNull++
	}
	if newNotNull > math.MaxUint16 || newNull > math.MaxUint16 {
		return nil, errors.Errorf("too many columns in row: notNull=%d null=%d", newNotNull, newNull)
	}

	newDataLen := len(p.row.data) - oldValLen + len(newValBytes)
	newLarge := oldLarge || newDataLen > math.MaxUint16

	rc, hasRawChecksum := checksum.(RawChecksum)
	var flags byte
	if newLarge {
		flags |= rowFlagLarge
	}
	if hasRawChecksum {
		flags |= rowFlagChecksum
	}

	colIDBytes := 1
	offsetBytes := 2
	if newLarge {
		colIDBytes = 4
		offsetBytes = 4
	}
	needed := 6 + (newNotNull+newNull)*colIDBytes + newNotNull*offsetBytes + newDataLen
	if hasRawChecksum {
		needed += 5
	}
	dst = slices.Grow(dst, needed)
	start := len(dst)

	// Header: ver(1) + flags(1) + numNotNull(2) + numNull(2)
	dst = append(dst,
		CodecVer,
		flags,
		byte(newNotNull), byte(newNotNull>>8),
		byte(newNull), byte(newNull>>8),
	)

	switch {
	case oldIsNil && newIsNull:
		// Both NULL: colIDs, offsets, and data are unchanged.
		dst = p.appendColIDsRange(dst, 0, oldNotNull+oldNull, oldLarge, newLarge)
		dst = p.appendOffsetsRange(dst, 0, oldNotNull, 0, oldLarge, newLarge)
		dst = append(dst, p.row.data...)

	case !oldIsNil && !newIsNull:
		// Non-NULL -> Non-NULL: colIDs unchanged, update offsets[oldIdx:] and splice payload.
		delta := int64(len(newValBytes)) - int64(oldValLen)
		dst = p.appendColIDsRange(dst, 0, oldNotNull+oldNull, oldLarge, newLarge)
		dst = p.appendOffsetsRange(dst, 0, oldIdx, 0, oldLarge, newLarge)
		dst = p.appendOffsetsRangeSigned(dst, oldIdx, oldNotNull, delta, oldLarge, newLarge)
		dst = append(dst, p.row.data[:oldStart]...)
		dst = append(dst, newValBytes...)
		dst = append(dst, p.row.data[oldEnd:]...)

	case oldIsNil && !newIsNull:
		// NULL -> Non-NULL: findColID returns index within the null section (0..oldNull-1).
		nullIdx := oldNotNull + oldIdx
		pos := p.findInsertPos(0, oldNotNull, colID)
		dst = p.appendColIDsRange(dst, 0, pos, oldLarge, newLarge)
		dst = appendSingleColID(dst, colID, newLarge)
		dst = p.appendColIDsRange(dst, pos, oldNotNull, oldLarge, newLarge)
		dst = p.appendColIDsRange(dst, oldNotNull, nullIdx, oldLarge, newLarge)
		dst = p.appendColIDsRange(dst, nullIdx+1, oldNotNull+oldNull, oldLarge, newLarge)

		var insertDataOff uint32
		if pos > 0 {
			_, insertDataOff = p.row.getOffsets(pos - 1)
		}
		delta := uint32(len(newValBytes))
		dst = p.appendOffsetsRange(dst, 0, pos, 0, oldLarge, newLarge)
		dst = appendSingleOffset(dst, insertDataOff+delta, newLarge)
		dst = p.appendOffsetsRange(dst, pos, oldNotNull, delta, oldLarge, newLarge)
		dst = append(dst, p.row.data[:insertDataOff]...)
		dst = append(dst, newValBytes...)
		dst = append(dst, p.row.data[insertDataOff:]...)

	default:
		// Non-NULL -> NULL: remove colID from not-null section (at oldIdx), insert into null section.
		nullPos := p.findInsertPos(oldNotNull, oldNotNull+oldNull, colID) - oldNotNull
		dst = p.appendColIDsRange(dst, 0, oldIdx, oldLarge, newLarge)
		dst = p.appendColIDsRange(dst, oldIdx+1, oldNotNull, oldLarge, newLarge)
		dst = p.appendColIDsRange(dst, oldNotNull, oldNotNull+nullPos, oldLarge, newLarge)
		dst = appendSingleColID(dst, colID, newLarge)
		dst = p.appendColIDsRange(dst, oldNotNull+nullPos, oldNotNull+oldNull, oldLarge, newLarge)

		delta := -int64(oldValLen)
		dst = p.appendOffsetsRange(dst, 0, oldIdx, 0, oldLarge, newLarge)
		dst = p.appendOffsetsRangeSigned(dst, oldIdx+1, oldNotNull, delta, oldLarge, newLarge)
		dst = append(dst, p.row.data[:oldStart]...)
		dst = append(dst, p.row.data[oldEnd:]...)
	}

	if hasRawChecksum {
		dst = append(dst, checksumVersionRawHandle)
		sum := crc32.Checksum(dst[start:], crc32.IEEETable)
		sum = crc32.Update(sum, crc32.IEEETable, rc.Handle.Encoded())
		dst = binary.LittleEndian.AppendUint32(dst, sum)
	}

	return dst, encodeErr
}

// findInsertPos finds the sorted insertion index for colID within [lo, hi).
func (p *RowPatcher) findInsertPos(lo, hi int, colID int64) int {
	if lo == hi {
		return hi
	}
	// Fast path: newly allocated changing column IDs are almost always larger than all existing IDs.
	var last int64
	if p.row.large() {
		last = int64(p.row.colIDs32[hi-1])
	} else {
		last = int64(p.row.colIDs[hi-1])
	}
	if colID > last {
		return hi
	}
	i, j := lo, hi
	for i < j {
		h := int(uint(i+j) >> 1)
		var v int64
		if p.row.large() {
			v = int64(p.row.colIDs32[h])
		} else {
			v = int64(p.row.colIDs[h])
		}
		if v < colID {
			i = h + 1
		} else {
			j = h
		}
	}
	return i
}

func (p *RowPatcher) appendColIDsRange(dst []byte, lo, hi int, oldLarge, newLarge bool) []byte {
	if lo >= hi {
		return dst
	}
	if oldLarge {
		return append(dst, u32SliceToBytes(p.row.colIDs32[lo:hi])...)
	}
	if !newLarge {
		return append(dst, p.row.colIDs[lo:hi]...)
	}
	// Promote 1-byte colIDs to 4-byte LE uint32s.
	for _, id := range p.row.colIDs[lo:hi] {
		dst = append(dst, id, 0, 0, 0)
	}
	return dst
}

func appendSingleColID(dst []byte, colID int64, large bool) []byte {
	if large {
		return binary.LittleEndian.AppendUint32(dst, uint32(colID))
	}
	return append(dst, byte(colID))
}

func (p *RowPatcher) appendOffsetsRange(dst []byte, lo, hi int, delta uint32, oldLarge, newLarge bool) []byte {
	if lo >= hi {
		return dst
	}
	if delta == 0 {
		if oldLarge {
			return append(dst, u32SliceToBytes(p.row.offsets32[lo:hi])...)
		}
		if !newLarge {
			return append(dst, u16SliceToBytes(p.row.offsets[lo:hi])...)
		}
		for _, off := range p.row.offsets[lo:hi] {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(off))
		}
		return dst
	}
	if oldLarge {
		for _, off := range p.row.offsets32[lo:hi] {
			dst = binary.LittleEndian.AppendUint32(dst, off+delta)
		}
		return dst
	}
	if newLarge {
		for _, off := range p.row.offsets[lo:hi] {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(off)+delta)
		}
		return dst
	}
	for _, off := range p.row.offsets[lo:hi] {
		dst = binary.LittleEndian.AppendUint16(dst, off+uint16(delta))
	}
	return dst
}

func (p *RowPatcher) appendOffsetsRangeSigned(dst []byte, lo, hi int, delta int64, oldLarge, newLarge bool) []byte {
	if lo >= hi {
		return dst
	}
	if delta == 0 {
		return p.appendOffsetsRange(dst, lo, hi, 0, oldLarge, newLarge)
	}
	if oldLarge {
		for _, off := range p.row.offsets32[lo:hi] {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(int64(off)+delta))
		}
		return dst
	}
	if newLarge {
		for _, off := range p.row.offsets[lo:hi] {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(int64(off)+delta))
		}
		return dst
	}
	for _, off := range p.row.offsets[lo:hi] {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(int64(off)+delta))
	}
	return dst
}

func appendSingleOffset(dst []byte, off uint32, large bool) []byte {
	if large {
		return binary.LittleEndian.AppendUint32(dst, off)
	}
	return binary.LittleEndian.AppendUint16(dst, uint16(off))
}
