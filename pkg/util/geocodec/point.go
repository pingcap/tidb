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

// pointSize is the size of a 2D point's bare value.
const pointSize = sridSize + 5 + 16

// Point writes a 2D point in the stored format; NaN and infinities are ErrInvalid.
func Point(srid uint32, x, y float64) ([]byte, error) {
	b := make([]byte, 0, 1+pointSize)
	b = append(b, Version1)
	b = binary.LittleEndian.AppendUint32(b, srid)
	b = append(b, byteOrderLittle)
	b = binary.LittleEndian.AppendUint32(b, uint32(TypePoint))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(y))
	if !finite(b[len(b)-16:]) {
		return nil, ErrInvalid
	}
	return b, nil
}

// HasZM reads from a bare value's root header whether its positions have Z and M.
func HasZM(bare []byte) (z, m bool, err error) {
	if len(bare) < sridSize+5 {
		return false, false, ErrInvalid
	}
	word := binary.LittleEndian.Uint32(bare[sridSize+1:])
	return word&ewkbZ != 0, word&ewkbM != 0, nil
}

// PointXY reads X and Y from a bare value whose root is a point; POINT EMPTY has none.
func PointXY(bare []byte) (x, y float64, err error) {
	if _, typ, err := Header(bare); err != nil || typ != TypePoint || len(bare) < pointSize {
		return 0, 0, ErrInvalid
	}
	coords := bare[pointSize-16 : pointSize]
	if !finite(coords) {
		return 0, 0, ErrInvalid
	}
	x = math.Float64frombits(binary.LittleEndian.Uint64(coords))
	y = math.Float64frombits(binary.LittleEndian.Uint64(coords[8:]))
	return x, y, nil
}

// WithSRID writes a bare value in the stored format, with the SRID srid.
func WithSRID(bare []byte, srid uint32) []byte {
	stored := BareToStored(bare)
	binary.LittleEndian.PutUint32(stored[1:], srid)
	return stored
}

// VisitXY gives each position's X and Y to visit, in order, and returns visit's first error;
// a value CheckBare refuses is its error instead.
func VisitXY(bare []byte, visit func(x, y float64) error) error {
	if len(bare) < sridSize {
		return ErrInvalid
	}
	v := validator{c: cursor{buf: bare[sridSize:]}, visit: visit}
	if err := v.run(); err != nil {
		return err
	}
	return v.visitErr
}
