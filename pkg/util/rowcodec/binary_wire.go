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
	"math"
	"unsafe"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
)

// DirectBinaryColMeta describes one output column for direct rowcodec-v2 to
// MySQL binary protocol row serialization.
type DirectBinaryColMeta struct {
	ID         int64
	Type       byte
	Unsigned   bool
	IsPKHandle bool
	HandleIdx  int8 // -1 when not decodable from handle
}

// DirectBinaryMeta caches immutable metadata for direct rowcodec-v2 to MySQL
// binary row packet serialization.
type DirectBinaryMeta struct {
	Eligible   bool
	Cols       []DirectBinaryColMeta
	NullBytes  int
	SchemaPtr  unsafe.Pointer
	TblInfoPtr unsafe.Pointer
}

// BuildDirectBinaryMeta inspects output columns and handle column IDs and
// builds a reusable DirectBinaryMeta when all output columns can be written
// directly into a MySQL binary result-set row packet without intermediate
// chunk decoding.
func BuildDirectBinaryMeta(
	schemaPtr, tblInfoPtr unsafe.Pointer,
	columns []ColInfo,
	handleColIDs []int64,
) *DirectBinaryMeta {
	meta := &DirectBinaryMeta{
		SchemaPtr:  schemaPtr,
		TblInfoPtr: tblInfoPtr,
	}
	if len(columns) == 0 {
		return meta
	}
	cols := make([]DirectBinaryColMeta, len(columns))
	for i := range columns {
		c := &columns[i]
		// Exclude extra pseudo-columns (negative IDs), virtual generated columns,
		// and unsupported/complex types that require timezone/rounding/transcoding.
		if c.ID <= 0 || c.VirtualGenCol || c.Ft == nil {
			return meta
		}
		tp := c.Ft.GetType()
		if !isDirectBinaryWireType(tp) {
			return meta
		}
		hIdx := int8(-1)
		isPKHandle := false
		if len(handleColIDs) > 0 {
			if c.ID == handleColIDs[0] {
				isPKHandle = true
			}
			if !types.NeedRestoredData(c.Ft) {
				for j, hid := range handleColIDs {
					if c.ID == hid && j <= 127 {
						hIdx = int8(j)
						break
					}
				}
			}
		}
		cols[i] = DirectBinaryColMeta{
			ID:         c.ID,
			Type:       tp,
			Unsigned:   mysql.HasUnsignedFlag(c.Ft.GetFlag()),
			IsPKHandle: isPKHandle,
			HandleIdx:  hIdx,
		}
	}
	meta.Eligible = true
	meta.Cols = cols
	meta.NullBytes = (len(cols) + 7 + 2) / 8
	return meta
}

func isDirectBinaryWireType(tp byte) bool {
	switch tp {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeYear,
		mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong,
		mysql.TypeFloat, mysql.TypeDouble,
		mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		return true
	default:
		return false
	}
}

func isDirectBinaryBytesType(tp byte) bool {
	switch tp {
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		return true
	default:
		return false
	}
}

func isDirectBinaryIntType(tp byte) bool {
	switch tp {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeYear,
		mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		return true
	default:
		return false
	}
}

func appendLengthEncodedBytes(dst []byte, b []byte) []byte {
	n := uint64(len(b))
	switch {
	case n <= 250:
		dst = append(dst, byte(n))
	case n <= 0xffff:
		dst = append(dst, 0xfc, byte(n), byte(n>>8))
	case n <= 0xffffff:
		dst = append(dst, 0xfd, byte(n), byte(n>>8), byte(n>>16))
	default:
		dst = append(dst, 0xfe, byte(n), byte(n>>8), byte(n>>16), byte(n>>24),
			byte(n>>32), byte(n>>40), byte(n>>48), byte(n>>56))
	}
	return append(dst, b...)
}

func appendBinaryWireInt(dst []byte, tp byte, u uint64) []byte {
	switch tp {
	case mysql.TypeTiny:
		return append(dst, byte(u))
	case mysql.TypeShort, mysql.TypeYear:
		return binary.LittleEndian.AppendUint16(dst, uint16(u))
	case mysql.TypeInt24, mysql.TypeLong:
		return binary.LittleEndian.AppendUint32(dst, uint32(u))
	default: // mysql.TypeLonglong
		return binary.LittleEndian.AppendUint64(dst, u)
	}
}

// EncodeRowToBinaryPacket encodes a rowcodec-v2 row directly into a MySQL
// binary protocol result-set row payload appended to dst.
//
// It returns (out, true, nil) on success. If the row uses old row format,
// requires a missing column's default value, or hits an unsupported handle
// encoding, it restores dst to its original length and returns (origDst, false, nil)
// so the caller can fall back to the standard ChunkDecoder path cleanly.
func EncodeRowToBinaryPacket(
	dst []byte,
	rowData []byte,
	handle kv.Handle,
	meta *DirectBinaryMeta,
	scratch *[]byte,
) ([]byte, bool, error) {
	if meta == nil || !meta.Eligible || len(rowData) < 6 || rowData[0] != CodecVer {
		return dst, false, nil
	}
	if scratch == nil {
		var local []byte
		scratch = &local
	}
	var r row
	if err := r.fromBytes(rowData); err != nil {
		return dst, false, err
	}

	origLen := len(dst)
	// Pre-grow dst to avoid repeated slice growths on typical rows, without
	// over-allocating for narrow projections of wide rows.
	var need int
	if len(r.data) <= 4096 {
		need = origLen + 1 + meta.NullBytes + len(r.data) + len(meta.Cols)*4
	} else {
		need = origLen + 1 + meta.NullBytes + len(meta.Cols)*8
	}
	if cap(dst) < need {
		grown := make([]byte, origLen, need)
		copy(grown, dst)
		dst = grown
	}

	dst = append(dst, mysql.OKHeader)
	nullBitmapOff := len(dst)
	for range meta.NullBytes {
		dst = append(dst, 0)
	}

	numNotNull := int(r.numNotNullCols)
	isLarge := r.large()
	scanHint := 0

	for i := range meta.Cols {
		col := &meta.Cols[i]

		var (
			idx      int
			isNil    bool
			notFound bool
		)
		// Fast sequential match for the common case where output columns follow
		// ascending column ID order (e.g., SELECT * or table-order projections).
		if !isLarge && scanHint < numNotNull && int64(r.colIDs[scanHint]) == col.ID {
			idx = scanHint
			scanHint++
		} else {
			idx, isNil, notFound = r.findColID(col.ID)
			if !notFound && !isNil {
				scanHint = idx + 1
			}
		}

		if !notFound && !isNil {
			colData := r.getData(idx)
			switch col.Type {
			case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
				mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
				dst = appendLengthEncodedBytes(dst, colData)
			case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
				var u uint64
				if col.Unsigned {
					u = decodeUint(colData)
				} else {
					u = uint64(decodeInt(colData))
				}
				dst = appendBinaryWireInt(dst, col.Type, u)
			case mysql.TypeYear:
				dst = binary.LittleEndian.AppendUint16(dst, uint16(decodeInt(colData)))
			case mysql.TypeFloat:
				_, fVal, err := codec.DecodeFloat(colData)
				if err != nil {
					return dst[:origLen], false, err
				}
				dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(float32(fVal)))
			case mysql.TypeDouble:
				_, fVal, err := codec.DecodeFloat(colData)
				if err != nil {
					return dst[:origLen], false, err
				}
				dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(fVal))
			default:
				return dst[:origLen], false, nil
			}
			continue
		}

		// Column absent from row value: check handle before NULL/default,
		// matching ChunkDecoder.DecodeToChunk precedence exactly.
		if handle != nil {
			if handle.IsInt() && col.IsPKHandle {
				if !isDirectBinaryIntType(col.Type) {
					return dst[:origLen], false, nil
				}
				dst = appendBinaryWireInt(dst, col.Type, uint64(handle.IntValue()))
				continue
			}
			if !handle.IsInt() && col.HandleIdx >= 0 {
				encCol := handle.EncodedCol(int(col.HandleIdx))
				if len(encCol) == 0 {
					return dst[:origLen], false, nil
				}
				flag := encCol[0]
				payload := encCol[1:]
				switch flag {
				case BytesFlag:
					if !isDirectBinaryBytesType(col.Type) {
						return dst[:origLen], false, nil
					}
					_, dec, err := codec.DecodeBytes(payload, (*scratch)[:0])
					if err != nil {
						return dst[:origLen], false, nil
					}
					*scratch = dec
					dst = appendLengthEncodedBytes(dst, dec)
					continue
				case CompactBytesFlag:
					if !isDirectBinaryBytesType(col.Type) {
						return dst[:origLen], false, nil
					}
					_, dec, err := codec.DecodeCompactBytes(payload)
					if err != nil {
						return dst[:origLen], false, nil
					}
					dst = appendLengthEncodedBytes(dst, dec)
					continue
				case IntFlag:
					if !isDirectBinaryIntType(col.Type) {
						return dst[:origLen], false, nil
					}
					_, v, err := codec.DecodeInt(payload)
					if err != nil {
						return dst[:origLen], false, nil
					}
					dst = appendBinaryWireInt(dst, col.Type, uint64(v))
					continue
				case UintFlag:
					if !isDirectBinaryIntType(col.Type) {
						return dst[:origLen], false, nil
					}
					_, v, err := codec.DecodeUint(payload)
					if err != nil {
						return dst[:origLen], false, nil
					}
					dst = appendBinaryWireInt(dst, col.Type, v)
					continue
				default:
					return dst[:origLen], false, nil
				}
			}
		}

		if isNil {
			bytePos := (i + 2) / 8
			bitPos := byte((i + 2) % 8)
			dst[nullBitmapOff+bytePos] |= 1 << bitPos
			continue
		}

		// Column is missing from row and not a handle column (e.g., added column
		// needing its origin default value). Fall back to standard ChunkDecoder.
		return dst[:origLen], false, nil
	}

	return dst, true, nil
}
