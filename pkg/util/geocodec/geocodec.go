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

// Package geocodec defines the byte forms of a geometry value.
//
//   - The bare value: a 4-byte little-endian SRID, then little-endian EWKB without the SRID
//     flag. A 2D value whose only empty geometry is a GEOMETRYCOLLECTION is thus MySQL's
//     binary format; other values extend it with EWKB's Z and M flags.
//   - The stored format: a version byte, then the bare value.
//
// Both hold the seven OGC geometry types, type codes 1 to 7.
//
// # Axis order
//
// A bare value holds each position as X, Y, then Z and M if flagged. On a geographic SRS, X
// is always the longitude and Y the latitude: TiDB and MySQL store this order, and PostGIS's
// EWKB and EWKT, and TiDB's EWKB and EWKT functions, use it.
//
// TiDB's and MySQL's WKT and WKB functions (ST_GeomFromText, ST_GeomFromWKB, ST_AsText,
// ST_AsBinary and their synonyms) and ST_X and ST_Y instead follow the standard, the axis
// order of the SRS definition, which for EPSG 4326 is latitude first. The WKT and WKB
// functions take an options argument, 'axis-order=srid-defined' (the default), 'lat-long' or
// 'long-lat', that overrides it. A position's first and second coordinate, or what the first
// and the second function get or set, are:
//
//	                               SRID 0          SRID 4326
//	                               first   second  first         second
//	bare value, EWKB, EWKT         X       Y       longitude     latitude
//	WKT, WKB under srid-defined    X       Y       latitude      longitude
//	WKT, WKB under lat-long        X       Y       latitude      longitude
//	WKT, WKB under long-lat        X       Y       longitude     latitude
//	ST_X, ST_Y                     X       Y       ST_X=latitude ST_Y=longitude
//	ST_Latitude, ST_Longitude      ERROR 3726      latitude      longitude
//
// On a non-geographic SRS, such as SRID 0, the axis-order option is accepted and has no effect.
package geocodec

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
)

const (
	// Version1 is the first stored-format version.
	Version1 byte = 1
	// MaxDepth bounds nesting, counted in geometry headers from the root (a POINT is 1), so
	// hostile input fails instead of overflowing the goroutine stack.
	MaxDepth = 1024
)

var (
	// ErrInvalid means the bytes are not a well-formed geometry in the expected format.
	ErrInvalid = errors.New("invalid geometry data")
	// ErrTooDeep means the geometry nests deeper than MaxDepth.
	ErrTooDeep = fmt.Errorf("geometry nested deeper than %d levels", MaxDepth)
	// ErrUnsupportedVersion means a stored value starts with an unknown version byte.
	ErrUnsupportedVersion = errors.New("unsupported geometry storage format version")
)

const (
	ewkbZ     uint32 = 0x80000000
	ewkbM     uint32 = 0x40000000
	ewkbSRID  uint32 = 0x20000000
	ewkbFlags        = ewkbZ | ewkbM | ewkbSRID

	byteOrderLittle byte = 1

	sridSize = 4
	// minGeometrySize is the smallest possible WKB geometry: a byte-order byte, a type
	// word and a zero count.
	minGeometrySize = 9

	// anyType lets a GEOMETRYCOLLECTION member be of any type.
	anyType GeomType = 0

	// nonFinite is the exponent of a NaN or an infinity, which has every bit set.
	nonFinite uint64 = 0x7FF0000000000000
	// emptyPointNaN is the NaN PostGIS and GEOS write for POINT EMPTY; math.NaN() differs.
	emptyPointNaN uint64 = 0x7FF8000000000000
)

// GeomType is a geometry type, numbered by its WKB type code, as the parser numbers a geometry
// column's subtype, where 0 is any type.
type GeomType uint32

// The geometry types.
const (
	TypePoint              GeomType = 1
	TypeLineString         GeomType = 2
	TypePolygon            GeomType = 3
	TypeMultiPoint         GeomType = 4
	TypeMultiLineString    GeomType = 5
	TypeMultiPolygon       GeomType = 6
	TypeGeometryCollection GeomType = 7
)

// dims says which coordinates a position has: Z adds 1 and M adds 2.
type dims byte

const (
	dimsXY   dims = 0b00
	dimsXYZ  dims = 0b01
	dimsXYM  dims = 0b10
	dimsXYZM dims = 0b11
)

func (d dims) size() int {
	switch d {
	case dimsXY:
		return 16
	case dimsXYZM:
		return 32
	}
	return 24
}

// CheckBare checks a bare value from a client against every rule of the format, without
// allocating. MySQL's structure rules, such as a linestring's 2+ points, are not checked.
func CheckBare(b []byte) error {
	if len(b) < sridSize {
		return ErrInvalid
	}
	return validate(b[sridSize:])
}

// BareToStored prepends the version byte; bare must have passed CheckBare.
func BareToStored(bare []byte) []byte {
	return slices.Concat([]byte{Version1}, bare)
}

// StoredToBare checks and strips the version byte, without copying.
func StoredToBare(stored []byte) ([]byte, error) {
	if len(stored) == 0 {
		return nil, ErrInvalid
	}
	if stored[0] != Version1 {
		return nil, ErrUnsupportedVersion
	}
	return stored[1:], nil
}

// Force2D drops Z and M from every position of a bare value and keeps every geometry, empty
// ones included, with POINT EMPTY's NaNs as they are. A 2D value is returned as it is.
func Force2D(bare []byte) ([]byte, error) {
	if err := CheckBare(bare); err != nil {
		return nil, err
	}
	_, d, _, _ := splitType(binary.LittleEndian.Uint32(bare[sridSize+1:]))
	if d == dimsXY {
		return bare, nil
	}
	f := flattener{c: cursor{buf: bare[sridSize:]}, size: d.size(), out: make([]byte, sridSize, len(bare))}
	copy(f.out, bare)
	f.geometry()
	return f.out, nil
}

// flattener copies WKB that CheckBare accepted to out, each position cut to X and Y, so it
// ignores the cursor's errors. Every member has the root's position size, as CheckBare
// requires.
type flattener struct {
	c    cursor
	size int
	out  []byte
}

func (f *flattener) geometry() {
	_ = f.c.littleEndian()
	word, _ := f.c.uint32()
	typ := GeomType(word &^ ewkbFlags)
	f.out = binary.LittleEndian.AppendUint32(append(f.out, byteOrderLittle), uint32(typ))
	switch typ {
	case TypePoint:
		f.positions(1)
	case TypeLineString:
		f.positions(f.count())
	case TypePolygon:
		for range f.count() {
			f.positions(f.count())
		}
	default:
		for range f.count() {
			f.geometry()
		}
	}
}

func (f *flattener) count() int {
	n, _ := f.c.count(1)
	f.out = binary.LittleEndian.AppendUint32(f.out, uint32(n))
	return n
}

func (f *flattener) positions(n int) {
	coords, _ := f.c.next(n * f.size)
	for i := 0; i < len(coords); i += f.size {
		f.out = append(f.out, coords[i:i+dimsXY.size()]...)
	}
}

// Header reads only the root header of a bare value.
func Header(bare []byte) (srid uint32, typ GeomType, err error) {
	c := cursor{buf: bare}
	if srid, err = c.uint32(); err != nil {
		return 0, 0, err
	}
	if err = c.littleEndian(); err != nil {
		return 0, 0, err
	}
	word, err := c.uint32()
	if err != nil {
		return 0, 0, err
	}
	typ, _, hasSRID, ok := splitType(word)
	if hasSRID || !ok {
		return 0, 0, ErrInvalid
	}
	return srid, typ, nil
}

// Envelope bounds the X and Y of every position.
type Envelope struct {
	MinX, MinY, MaxX, MaxY float64
	NotEmpty               bool
}

// Summary is what ParseColumnValue learns about a value while checking it.
type Summary struct {
	Type     GeomType
	Envelope Envelope
}

// ParseColumnValue checks a bare value given for a geometry column: CheckBare's rules plus
// MySQL's (a non-empty linestring has 2+ points, a ring 4+). POINT EMPTY's NaNs become
// emptyPointNaN, in a copy.
func ParseColumnValue(b []byte) (bare []byte, srid uint32, sum Summary, err error) {
	if len(b) < sridSize {
		return nil, 0, Summary{}, ErrInvalid
	}
	v := validator{c: cursor{buf: b[sridSize:]}, bare: true}
	if err = v.run(); err != nil {
		return nil, 0, Summary{}, err
	}
	bare = b
	if v.rewrite {
		bare = append([]byte(nil), b...)
		fix := validator{c: cursor{buf: bare[sridSize:]}, fix: bare[sridSize:]}
		// Cannot fail: v.run() accepted the same bytes under more rules.
		_ = fix.run()
	}
	return bare, binary.LittleEndian.Uint32(b), v.sum, nil
}

type cursor struct {
	buf []byte
	pos int
}

func (c *cursor) next(n int) ([]byte, error) {
	if n > len(c.buf)-c.pos {
		return nil, ErrInvalid
	}
	b := c.buf[c.pos : c.pos+n]
	c.pos += n
	return b, nil
}

func (c *cursor) littleEndian() error {
	b, err := c.next(1)
	if err != nil {
		return err
	}
	if b[0] != byteOrderLittle {
		return ErrInvalid
	}
	return nil
}

func (c *cursor) uint32() (uint32, error) {
	b, err := c.next(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

// count reads an element count whose elements, minSize bytes or more each, must fit in the
// rest of the input.
func (c *cursor) count(minSize int) (int, error) {
	n, err := c.uint32()
	if err != nil {
		return 0, err
	}
	if uint64(n)*uint64(minSize) > uint64(len(c.buf)-c.pos) {
		return 0, ErrInvalid
	}
	return int(n), nil
}

// splitType splits an EWKB type word; ok is false for a type code other than 1 to 7.
func splitType(word uint32) (typ GeomType, d dims, hasSRID, ok bool) {
	typ = GeomType(word &^ ewkbFlags)
	if word&ewkbZ != 0 {
		d |= dimsXYZ
	}
	if word&ewkbM != 0 {
		d |= dimsXYM
	}
	return typ, d, word&ewkbSRID != 0, typ >= TypePoint && typ <= TypeGeometryCollection
}

func memberTypeOf(typ GeomType) GeomType {
	switch typ {
	case TypeMultiPoint:
		return TypePoint
	case TypeMultiLineString:
		return TypeLineString
	case TypeMultiPolygon:
		return TypePolygon
	}
	return anyType
}

func validate(b []byte) error {
	v := validator{c: cursor{buf: b}}
	return v.run()
}

type validator struct {
	c cursor
	// bare adds MySQL's bare-path rules and fills sum.
	bare bool
	// fix, if set, gets each POINT EMPTY as emptyPointNaN, at c.buf's offsets; it may be c.buf.
	fix []byte

	// visit, if set, gets each position until it returns an error, kept in visitErr.
	visit func(x, y float64) error
	// part, if set, gets each point, linestring and polygon until it returns an error, kept in
	// visitErr.
	part     func(typ GeomType, seqs [][]float64) error
	visitErr error

	// broken is reported only after the whole value is read, so ErrTooDeep comes first.
	broken  bool
	rewrite bool
	sum     Summary
}

func (v *validator) run() error {
	if err := v.geometry(1, anyType, dimsXY); err != nil {
		return err
	}
	if v.c.pos != len(v.c.buf) || v.broken {
		return ErrInvalid
	}
	return nil
}

// geometry checks one geometry; want and parentDims are what its parent requires.
func (v *validator) geometry(depth int, want GeomType, parentDims dims) error {
	if depth > MaxDepth {
		return ErrTooDeep
	}
	if err := v.c.littleEndian(); err != nil {
		return err
	}
	word, err := v.c.uint32()
	if err != nil {
		return err
	}
	typ, d, hasSRID, ok := splitType(word)
	if !ok || hasSRID {
		return ErrInvalid
	}
	if depth > 1 && (d != parentDims || want != anyType && typ != want) {
		return ErrInvalid
	}
	if depth == 1 {
		v.sum.Type = typ
	}
	size := d.size()
	switch typ {
	case TypePoint:
		return v.point(size)
	case TypeLineString:
		coords, n, err := v.sequence(size)
		if n == 1 && v.bare {
			v.broken = true
		}
		if err == nil {
			v.visitPart(TypeLineString, coords, size)
		}
		return err
	case TypePolygon:
		return v.polygon(size)
	}
	n, err := v.c.count(minGeometrySize)
	if err != nil {
		return err
	}
	for range n {
		if err := v.geometry(depth+1, memberTypeOf(typ), d); err != nil {
			return err
		}
	}
	return nil
}

// point accepts all-NaN coordinates: EWKB writes POINT EMPTY that way, as PostGIS and GEOS
// do.
func (v *validator) point(size int) error {
	coords, err := v.c.next(size)
	if err != nil {
		return err
	}
	if finite(coords) {
		v.positions(coords, size)
		v.visitPart(TypePoint, coords, size)
		return nil
	}
	for i := 0; i < len(coords); i += 8 {
		bits := binary.LittleEndian.Uint64(coords[i:])
		if !math.IsNaN(math.Float64frombits(bits)) {
			return ErrInvalid
		}
		v.rewrite = v.rewrite || bits != emptyPointNaN
	}
	if v.fix != nil {
		for i := v.c.pos - size; i < v.c.pos; i += 8 {
			binary.LittleEndian.PutUint64(v.fix[i:], emptyPointNaN)
		}
	}
	return nil
}

// positions gives the positions just read to visit, and widens the envelope over them if bare.
func (v *validator) positions(coords []byte, size int) {
	if v.visit != nil {
		for i := 0; i < len(coords) && v.visitErr == nil; i += size {
			x := math.Float64frombits(binary.LittleEndian.Uint64(coords[i:]))
			y := math.Float64frombits(binary.LittleEndian.Uint64(coords[i+8:]))
			v.visitErr = v.visit(x, y)
		}
	}
	if !v.bare {
		return
	}
	env := v.sum.Envelope
	for i := 0; i < len(coords); i += size {
		x := math.Float64frombits(binary.LittleEndian.Uint64(coords[i:]))
		y := math.Float64frombits(binary.LittleEndian.Uint64(coords[i+8:]))
		if !env.NotEmpty {
			env = Envelope{MinX: x, MinY: y, MaxX: x, MaxY: y, NotEmpty: true}
			continue
		}
		env.MinX, env.MinY = min(env.MinX, x), min(env.MinY, y)
		env.MaxX, env.MaxY = max(env.MaxX, x), max(env.MaxY, y)
	}
	v.sum.Envelope = env
}

func (v *validator) sequence(size int) ([]byte, int, error) {
	n, err := v.c.count(size)
	if err != nil {
		return nil, 0, err
	}
	// count checked that n*size bytes remain.
	coords, _ := v.c.next(n * size)
	if !finite(coords) {
		return nil, 0, ErrInvalid
	}
	v.positions(coords, size)
	return coords, n, nil
}

// visitPart gives part a point or a non-empty linestring as one sequence of x, y pairs.
func (v *validator) visitPart(typ GeomType, coords []byte, size int) {
	if v.part != nil && v.visitErr == nil && len(coords) > 0 {
		v.visitErr = v.part(typ, [][]float64{xyPairs(coords, size)})
	}
}

// xyPairs is the x, y pairs of positions of size bytes each.
func xyPairs(coords []byte, size int) []float64 {
	xy := make([]float64, 0, 2*len(coords)/size)
	for i := 0; i < len(coords); i += size {
		xy = append(xy, math.Float64frombits(binary.LittleEndian.Uint64(coords[i:])),
			math.Float64frombits(binary.LittleEndian.Uint64(coords[i+8:])))
	}
	return xy
}

// polygon requires a point in each ring; no rings is POLYGON EMPTY.
func (v *validator) polygon(size int) error {
	n, err := v.c.count(4)
	if err != nil {
		return err
	}
	var rings [][]float64
	for range n {
		coords, points, err := v.sequence(size)
		if err != nil {
			return err
		}
		if points == 0 {
			return ErrInvalid
		}
		if points < 4 && v.bare {
			v.broken = true
		}
		if v.part != nil {
			rings = append(rings, xyPairs(coords, size))
		}
	}
	if v.part != nil && v.visitErr == nil && n > 0 {
		v.visitErr = v.part(TypePolygon, rings)
	}
	return nil
}

func finite(coords []byte) bool {
	for i := 0; i+8 <= len(coords); i += 8 {
		if binary.LittleEndian.Uint64(coords[i:])&nonFinite == nonFinite {
			return false
		}
	}
	return true
}
