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
	"math/bits"
)

// pointSize is the size of a 2D point's bare value.
const pointSize = sridSize + 5 + 16

// Point writes a point in the stored format; zm is Z, or Z and M. NaN and infinities are
// ErrInvalid.
func Point(srid uint32, x, y float64, zm ...float64) ([]byte, error) {
	word := uint32(TypePoint)
	switch len(zm) {
	case 0:
	case 1:
		word |= ewkbZ
	case 2:
		word |= ewkbZ | ewkbM
	default:
		return nil, ErrInvalid
	}
	b := make([]byte, 0, 1+pointSize+8*len(zm))
	b = append(b, Version1)
	b = binary.LittleEndian.AppendUint32(b, srid)
	b = append(b, byteOrderLittle)
	b = binary.LittleEndian.AppendUint32(b, word)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(y))
	for _, v := range zm {
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
	}
	if !finite(b[1+pointSize-16:]) {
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

// PointXY reads X and Y from a bare value whose root is a point; POINT EMPTY is ErrInvalid.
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

// PointZ reads Z from a bare value whose root is a point; ok is false without Z, and POINT EMPTY
// is ErrInvalid.
func PointZ(bare []byte) (z float64, ok bool, err error) {
	return pointOrdinate(bare, ewkbZ)
}

// PointM reads M as PointZ reads Z.
func PointM(bare []byte) (m float64, ok bool, err error) {
	return pointOrdinate(bare, ewkbM)
}

func pointOrdinate(bare []byte, flag uint32) (float64, bool, error) {
	if _, typ, err := Header(bare); err != nil || typ != TypePoint {
		return 0, false, ErrInvalid
	}
	word := binary.LittleEndian.Uint32(bare[sridSize+1:])
	n := 2 + bits.OnesCount32(word&(ewkbZ|ewkbM))
	coords := bare[pointSize-16:]
	if len(coords) < 8*n || !finite(coords[:8*n]) {
		return 0, false, ErrInvalid
	}
	if word&flag == 0 {
		return 0, false, nil
	}
	i := 2
	if flag == ewkbM && word&ewkbZ != 0 {
		i = 3
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(coords[8*i:])), true, nil
}

// WithSRID returns bare in the stored format with its SRID replaced.
func WithSRID(bare []byte, srid uint32) []byte {
	stored := BareToStored(bare)
	binary.LittleEndian.PutUint32(stored[1:], srid)
	return stored
}

// SetPointXY writes a point from a bare one with X and Y replaced, keeping its SRID, Z and M.
// POINT EMPTY, NaN and infinities are ErrInvalid.
func SetPointXY(bare []byte, x, y float64) ([]byte, error) {
	if _, typ, err := Header(bare); err != nil || typ != TypePoint || len(bare) < pointSize || !finite(bare[pointSize-16:]) {
		return nil, ErrInvalid
	}
	stored := BareToStored(bare)
	xy := stored[1+pointSize-16:]
	binary.LittleEndian.PutUint64(xy, math.Float64bits(x))
	binary.LittleEndian.PutUint64(xy[8:], math.Float64bits(y))
	if !finite(xy[:16]) {
		return nil, ErrInvalid
	}
	return stored, nil
}

// VisitParts gives visit each point, linestring and polygon of a bare value in order, as x, y
// pairs: a point or a linestring as one sequence, a polygon as its rings. Empty parts give
// nothing. It returns visit's first error; a value CheckBare refuses is its error instead.
func VisitParts(bare []byte, visit func(typ GeomType, seqs [][]float64) error) error {
	if len(bare) < sridSize {
		return ErrInvalid
	}
	v := validator{c: cursor{buf: bare[sridSize:]}, part: visit}
	if err := v.run(); err != nil {
		return err
	}
	return v.visitErr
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
