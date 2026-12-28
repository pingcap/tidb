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

// convertInput converts WKB, or EWKB if allowRootSRID, to the stored format. The result must go through
// ParseColumnValue: member types, dimensions and POINT EMPTY's NaNs are left to it.
func convertInput(in []byte, allowRootSRID bool) ([]byte, error) {
	c := converter{allowRootSRID: allowRootSRID}
	return c.toStored(in)
}

// converter converts WKB or EWKB to the stored format, or a bare value to a client's WKB.
type converter struct {
	cursor
	// allowRootSRID takes an SRID in the root header, as EWKB has it.
	allowRootSRID bool
	// noEmpty refuses every empty geometry except GEOMETRYCOLLECTION EMPTY, MySQL's only one.
	noEmpty bool
	// isoOut writes Z and M as ISO type codes instead of EWKB flags.
	isoOut bool
	xyVisitor
	out []byte
}

// xyVisitor swaps X and Y if swapXY, then gives each position to check. Its first error is
// kept for the caller, so that a malformed value is ErrInvalid wherever the error is.
type xyVisitor struct {
	swapXY   bool
	check    func(x, y float64) error
	checkErr error
}

func (c *converter) toStored(in []byte) ([]byte, error) {
	out := make([]byte, 1+sridSize, 1+sridSize+len(in))
	out[0] = Version1
	return c.convert(out, in)
}

// convert appends in, converted, to out.
func (c *converter) convert(out, in []byte) ([]byte, error) {
	c.cursor, c.out = cursor{buf: in}, out
	if err := c.geometry(1); err != nil {
		return nil, err
	}
	if c.pos != len(in) {
		return nil, ErrInvalid
	}
	return c.out, nil
}

func (c *converter) uint32(big bool) (uint32, error) {
	b, err := c.next(4)
	if err != nil {
		return 0, err
	}
	if big {
		return binary.BigEndian.Uint32(b), nil
	}
	return binary.LittleEndian.Uint32(b), nil
}

// count copies a count of elements of minSize bytes or more, which must fit in the input.
func (c *converter) count(big bool, minSize int) (int, error) {
	n, err := c.uint32(big)
	if err != nil {
		return 0, err
	}
	if uint64(n)*uint64(minSize) > uint64(len(c.buf)-c.pos) {
		return 0, ErrInvalid
	}
	c.out = binary.LittleEndian.AppendUint32(c.out, n)
	return int(n), nil
}

func (c *converter) floats(big bool, n int) error {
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

// Same walk as validator.geometry, plus conversion; separate to keep column writes fast.
func (c *converter) geometry(depth int) error {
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
	// Only EWKB takes an SRID: WKB on 4326 is read in SRS axis order, EWKB longitude first.
	if !ok || hasSRID && (depth > 1 || !c.allowRootSRID) {
		return ErrInvalid
	}
	if hasSRID {
		srid, err := c.uint32(big)
		if err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(c.out[1:], srid)
	}
	outWord := uint32(typ) | d.flags()
	if c.isoOut {
		// ISO adds 1000 for Z, 2000 for M and 3000 for both, as dims counts.
		outWord = uint32(typ) + 1000*uint32(d)
	}
	c.out = append(c.out, byteOrderLittle)
	c.out = binary.LittleEndian.AppendUint32(c.out, outWord)
	size := d.size()
	switch typ {
	case TypePoint:
		start := len(c.out)
		if err := c.floats(big, size/8); err != nil {
			return err
		}
		if finite(c.out[start:]) {
			c.visit(c.out[start:], size)
		} else if c.noEmpty {
			return ErrInvalid
		}
		return nil
	case TypeLineString:
		_, err := c.sequence(big, size)
		return err
	case TypePolygon:
		n, err := c.count(big, 4)
		if err != nil {
			return err
		}
		if n == 0 && c.noEmpty {
			return ErrInvalid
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
	if n == 0 && c.noEmpty && typ != TypeGeometryCollection {
		return ErrInvalid
	}
	for range n {
		if err := c.geometry(depth + 1); err != nil {
			return err
		}
	}
	return nil
}

// sequence copies a count of positions and returns where they start in the output.
func (c *converter) sequence(big bool, size int) (int, error) {
	n, err := c.count(big, size)
	if err != nil {
		return 0, err
	}
	if n == 0 && c.noEmpty {
		return 0, ErrInvalid
	}
	start := len(c.out)
	if err := c.floats(big, n*size/8); err != nil {
		return 0, err
	}
	c.visit(c.out[start:], size)
	return start, nil
}

// visit swaps and checks the positions in p, size bytes each.
func (v *xyVisitor) visit(p []byte, size int) {
	if !v.swapXY && v.check == nil {
		return
	}
	for ; len(p) > 0; p = p[size:] {
		if v.swapXY {
			x := binary.LittleEndian.Uint64(p)
			copy(p[:8], p[8:16])
			binary.LittleEndian.PutUint64(p[8:], x)
		}
		if v.check != nil && v.checkErr == nil {
			v.checkErr = v.check(math.Float64frombits(binary.LittleEndian.Uint64(p)), math.Float64frombits(binary.LittleEndian.Uint64(p[8:])))
		}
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
