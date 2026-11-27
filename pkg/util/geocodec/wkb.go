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
	"encoding/binary"
	"math"
)

// FromWKB converts WKB, as ST_GeomFromWKB takes it, into the stored format at srid, with
// convertInput's and ParseColumnValue's rules and MySQL's: no empty geometry but a
// GEOMETRYCOLLECTION. Then swapXY swaps each position's X and Y, and check sees each
// position; its error is returned as is.
func FromWKB(wkb []byte, srid uint32, swapXY bool, check func(x, y float64) error) ([]byte, error) {
	stored, err := convertInput(wkb, false)
	if err != nil {
		return nil, err
	}
	return finishInput(stored, srid, swapXY, check)
}

// finishInput is FromWKB after the conversion; it sets stored's SRID.
func finishInput(stored []byte, srid uint32, swapXY bool, check func(x, y float64) error) ([]byte, error) {
	binary.LittleEndian.PutUint32(stored[1:], srid)
	if _, _, _, err := ParseColumnValue(stored[1:]); err != nil {
		return nil, err
	}
	w := walker{b: stored[1+sridSize:], geometry: noEmpty}
	if err := w.walk(); err != nil {
		return nil, err
	}
	if !swapXY && check == nil {
		return stored, nil
	}
	w = walker{b: stored[1+sridSize:], position: func(p []byte) error {
		if swapXY {
			swapPosition(p)
		}
		if check == nil {
			return nil
		}
		return check(math.Float64frombits(binary.LittleEndian.Uint64(p)), math.Float64frombits(binary.LittleEndian.Uint64(p[8:])))
	}}
	if err := w.walk(); err != nil {
		return nil, err
	}
	return stored, nil
}

// ToWKB writes a bare value that CheckBare accepted as ST_AsBinary returns it: no SRID, Z
// and M as ISO type codes, X and Y swapped if swapXY. An empty geometry but a
// GEOMETRYCOLLECTION is ErrInvalid.
func ToWKB(bare []byte, swapXY bool) ([]byte, error) {
	out := append([]byte(nil), bare[sridSize:]...)
	w := walker{b: out, geometry: func(word int, typ GeomType, d dims, n int) error {
		if err := noEmpty(word, typ, d, n); err != nil {
			return err
		}
		// ISO adds 1000 for Z, 2000 for M and 3000 for both, as dims counts.
		binary.LittleEndian.PutUint32(out[word:], uint32(typ)+1000*uint32(d))
		return nil
	}}
	if swapXY {
		w.position = func(p []byte) error {
			swapPosition(p)
			return nil
		}
	}
	if err := w.walk(); err != nil {
		return nil, err
	}
	return out, nil
}

func noEmpty(_ int, typ GeomType, _ dims, n int) error {
	if n == 0 && typ != TypeGeometryCollection {
		return ErrInvalid
	}
	return nil
}

func swapPosition(p []byte) {
	var x [8]byte
	copy(x[:], p[:8])
	copy(p[:8], p[8:16])
	copy(p[8:16], x[:])
}

// walker visits WKB that CheckBare accepted. geometry sees each geometry's type word
// offset, type, dims and count (a point's is 1, or 0 if empty); position sees each
// position.
type walker struct {
	b        []byte
	pos      int
	geometry func(word int, typ GeomType, d dims, n int) error
	position func(p []byte) error
}

func (w *walker) count() int {
	n := int(binary.LittleEndian.Uint32(w.b[w.pos:]))
	w.pos += 4
	return n
}

func (w *walker) walk() error {
	word := w.pos + 1
	typ, d, _, _ := splitType(binary.LittleEndian.Uint32(w.b[word:]))
	w.pos += 5
	size := d.size()
	var n int
	if typ == TypePoint {
		if finite(w.b[w.pos : w.pos+size]) {
			n = 1
		}
	} else {
		n = w.count()
	}
	if w.geometry != nil {
		if err := w.geometry(word, typ, d, n); err != nil {
			return err
		}
	}
	switch typ {
	case TypePoint:
		if n == 0 {
			w.pos += size
			return nil
		}
		return w.positions(1, size)
	case TypeLineString:
		return w.positions(n, size)
	case TypePolygon:
		for range n {
			if err := w.positions(w.count(), size); err != nil {
				return err
			}
		}
		return nil
	}
	for range n {
		if err := w.walk(); err != nil {
			return err
		}
	}
	return nil
}

func (w *walker) positions(n, size int) error {
	if w.position == nil {
		w.pos += n * size
		return nil
	}
	for range n {
		if err := w.position(w.b[w.pos : w.pos+size]); err != nil {
			return err
		}
		w.pos += size
	}
	return nil
}
