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

package geocodec

import (
	"bytes"
	"encoding/binary"
	"math"
)

const byteOrderBig byte = 0

// convertInput converts client WKB, or EWKB if ewkb, into the stored format, for CheckBare's
// rules to check next. Each geometry may be big-endian; Z and M may be ISO type codes or
// EWKB flags; type codes are 1 to 7; an EWKB SRID is allowed on the root only and moves
// into the prefix. POINT EMPTY's NaNs become emptyPointNaN, and every ring must be closed.
func convertInput(in []byte, ewkb bool) ([]byte, error) {
	c := inputConverter{in: in, ewkb: ewkb, out: make([]byte, 1+sridSize, 1+sridSize+len(in))}
	c.out[0] = Version1
	if err := c.geometry(1, anyType, dimsXY); err != nil {
		return nil, err
	}
	if c.pos != len(in) {
		return nil, ErrInvalid
	}
	return c.out, nil
}

type inputConverter struct {
	in   []byte
	pos  int
	ewkb bool
	out  []byte
}

func (c *inputConverter) next(n int) ([]byte, error) {
	if n > len(c.in)-c.pos {
		return nil, ErrInvalid
	}
	b := c.in[c.pos : c.pos+n]
	c.pos += n
	return b, nil
}

func (c *inputConverter) uint32(big bool) (uint32, error) {
	b, err := c.next(4)
	if err != nil {
		return 0, err
	}
	if big {
		return binary.BigEndian.Uint32(b), nil
	}
	return binary.LittleEndian.Uint32(b), nil
}

// count copies an element count whose elements, minSize bytes or more each, must fit in
// the rest of the input.
func (c *inputConverter) count(big bool, minSize int) (int, error) {
	n, err := c.uint32(big)
	if err != nil {
		return 0, err
	}
	if uint64(n)*uint64(minSize) > uint64(len(c.in)-c.pos) {
		return 0, ErrInvalid
	}
	c.out = binary.LittleEndian.AppendUint32(c.out, n)
	return int(n), nil
}

func (c *inputConverter) floats(big bool, n int) error {
	b, err := c.next(8 * n)
	if err != nil {
		return err
	}
	if !big {
		c.out = append(c.out, b...)
		return nil
	}
	for i := 0; i < len(b); i += 8 {
		c.out = binary.LittleEndian.AppendUint64(c.out, binary.BigEndian.Uint64(b[i:]))
	}
	return nil
}

// splitInputType splits a type word whose Z and M are EWKB flags or ISO codes (1000s).
func splitInputType(word uint32) (typ GeomType, d dims, hasSRID, ok bool) {
	if word&ewkbFlags != 0 || word < 1000 {
		return splitType(word)
	}
	typ = GeomType(word % 1000)
	return typ, dims(word / 1000), false, word < 4000 && typ >= TypePoint && typ <= TypeGeometryCollection
}

func (c *inputConverter) geometry(depth int, want GeomType, parentDims dims) error {
	if depth > MaxDepth {
		return ErrTooDeep
	}
	order, err := c.next(1)
	if err != nil {
		return err
	}
	if order[0] != byteOrderLittle && order[0] != byteOrderBig {
		return ErrInvalid
	}
	big := order[0] == byteOrderBig
	word, err := c.uint32(big)
	if err != nil {
		return err
	}
	typ, d, hasSRID, ok := splitInputType(word)
	// WKB refuses an EWKB SRID: EWKB on 4326 is longitude first, which ST_GeomFromWKB,
	// following the SRS axis order, would read swapped. ST_GeomFromEWKB takes it.
	if !ok || hasSRID && (depth > 1 || !c.ewkb) {
		return ErrInvalid
	}
	if depth > 1 && (d != parentDims || want != anyType && typ != want) {
		return ErrInvalid
	}
	if hasSRID {
		srid, err := c.uint32(big)
		if err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(c.out[1:], srid)
	}
	c.out = append(c.out, byteOrderLittle)
	c.out = binary.LittleEndian.AppendUint32(c.out, uint32(typ)|d.flags())
	size := d.size()
	switch typ {
	case TypePoint:
		start := len(c.out)
		if err := c.floats(big, size/8); err != nil {
			return err
		}
		canonicalEmptyPoint(c.out[start:])
		return nil
	case TypeLineString:
		_, err := c.sequence(big, size)
		return err
	case TypePolygon:
		n, err := c.count(big, 4)
		if err != nil {
			return err
		}
		for range n {
			start, err := c.sequence(big, size)
			if err != nil {
				return err
			}
			if ring := c.out[start:]; len(ring) > 0 && !bytes.Equal(ring[:16], ring[len(ring)-size:][:16]) {
				return ErrInvalid
			}
		}
		return nil
	}
	n, err := c.count(big, minGeometrySize)
	if err != nil {
		return err
	}
	for range n {
		if err := c.geometry(depth+1, memberTypeOf(typ), d); err != nil {
			return err
		}
	}
	return nil
}

// sequence copies a count of positions and returns where they start in the output.
func (c *inputConverter) sequence(big bool, size int) (int, error) {
	n, err := c.count(big, size)
	if err != nil {
		return 0, err
	}
	start := len(c.out)
	return start, c.floats(big, n*size/8)
}

// canonicalEmptyPoint rewrites all-NaN coordinates to emptyPointNaN.
func canonicalEmptyPoint(coords []byte) {
	for i := 0; i < len(coords); i += 8 {
		if !math.IsNaN(math.Float64frombits(binary.LittleEndian.Uint64(coords[i:]))) {
			return
		}
	}
	for i := 0; i < len(coords); i += 8 {
		binary.LittleEndian.PutUint64(coords[i:], emptyPointNaN)
	}
}

func (d dims) flags() uint32 {
	var f uint32
	if d&dimsXYZ != 0 {
		f |= ewkbZ
	}
	if d&dimsXYM != 0 {
		f |= ewkbM
	}
	return f
}
