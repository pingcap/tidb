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
	"strconv"
	"strings"
)

// FromWKT converts WKT, as ST_GeomFromText takes it, into the stored format at srid, with
// swapXY and check as in FromWKB. It reads MySQL's WKT plus PostGIS's Z, M and ZM: keywords in
// any case, no empty geometry except GEOMETRYCOLLECTION EMPTY, a MULTIPOINT's points all in
// parentheses or none.
func FromWKT(wkt string, srid uint32, swapXY bool, check func(x, y float64) error) ([]byte, error) {
	p := newWKTParser(wkt)
	p.xyVisitor = xyVisitor{swapXY: swapXY, check: check}
	if err := p.parse(); err != nil {
		return nil, err
	}
	return finishInput(p.out, srid, p.checkErr)
}

// FromEWKT converts EWKT, as ST_GeomFromEWKT takes it, into the stored format by FromEWKB's
// rules. It reads FromWKT's WKT plus PostGIS's EWKT: an SRID=n; prefix, else SRID 0, every
// empty geometry, a MULTIPOINT's points with or without parentheses.
func FromEWKT(ewkt string) (stored []byte, srid uint32, env Envelope, err error) {
	p := newWKTParser(ewkt)
	p.ewkt = true
	if srid, err = p.sridPrefix(); err == nil {
		err = p.parse()
	}
	if err != nil {
		return nil, 0, Envelope{}, err
	}
	binary.LittleEndian.PutUint32(p.out[1:], srid)
	bare, _, sum, err := ParseColumnValue(p.out[1:])
	if err != nil {
		return nil, 0, Envelope{}, err
	}
	return append(p.out[:1], bare...), srid, sum.Envelope, nil
}

func newWKTParser(s string) *wktParser {
	p := &wktParser{s: s, out: make([]byte, 1+sridSize, 1+sridSize+len(s))}
	p.out[0] = Version1
	return p
}

func (p *wktParser) parse() error {
	if _, err := p.geometry(1, wktDims{}); err != nil {
		return err
	}
	if p.peek(); p.pos < len(p.s) || p.broken {
		return ErrInvalid
	}
	return nil
}

// sridPrefix reads PostGIS's SRID=n; prefix if there is one: SRID in any case, no space around
// the equals sign, n unsigned and 32 bits.
func (p *wktParser) sridPrefix() (uint32, error) {
	p.peek()
	if len(p.s)-p.pos < 5 || !strings.EqualFold(p.s[p.pos:p.pos+5], "SRID=") {
		return 0, nil
	}
	p.pos += 5
	start := p.pos
	if p.digits() == 0 {
		return 0, ErrInvalid
	}
	srid, err := strconv.ParseUint(p.s[start:p.pos], 10, 32)
	if err != nil {
		return 0, ErrInvalid
	}
	return uint32(srid), p.expect(';')
}

// wktDims is what fixes a geometry's dimensions: a Z, M or ZM marker, else its first
// position (3 numbers are Z, 4 ZM), else its first member.
type wktDims struct {
	d      dims
	known  bool
	marked bool
}

type wktParser struct {
	s   string
	pos int
	out []byte
	// d is the dimensions of every geometry once fixed; words holds the type words written
	// before.
	d     dims
	fixed bool
	words []int
	xyVisitor
	// broken is MySQL's structure rules failing, reported after any syntax error.
	broken bool
	ewkt   bool
}

func (p *wktParser) peek() byte {
	for p.pos < len(p.s) {
		switch c := p.s[p.pos]; c {
		case ' ', '\t', '\n', '\v', '\f', '\r':
			p.pos++
		default:
			return c
		}
	}
	return 0
}

func (p *wktParser) expect(c byte) error {
	if p.peek() != c {
		return ErrInvalid
	}
	p.pos++
	return nil
}

func (p *wktParser) word() string {
	p.peek()
	start := p.pos
	for p.pos < len(p.s) && ('a' <= p.s[p.pos] && p.s[p.pos] <= 'z' || 'A' <= p.s[p.pos] && p.s[p.pos] <= 'Z') {
		p.pos++
	}
	return strings.ToUpper(p.s[start:p.pos])
}

func (p *wktParser) digits() int {
	start := p.pos
	for p.pos < len(p.s) && '0' <= p.s[p.pos] && p.s[p.pos] <= '9' {
		p.pos++
	}
	return p.pos - start
}

func (p *wktParser) sign() {
	if p.pos < len(p.s) && (p.s[p.pos] == '+' || p.s[p.pos] == '-') {
		p.pos++
	}
}

// number: too large for a double is ErrInvalid, too small is zero, as in MySQL.
func (p *wktParser) number() (float64, error) {
	p.peek()
	start := p.pos
	p.sign()
	n := p.digits()
	if p.pos < len(p.s) && p.s[p.pos] == '.' {
		p.pos++
		n += p.digits()
	}
	if n == 0 {
		return 0, ErrInvalid
	}
	if p.pos < len(p.s) && (p.s[p.pos] == 'e' || p.s[p.pos] == 'E') {
		p.pos++
		p.sign()
		if p.digits() == 0 {
			return 0, ErrInvalid
		}
	}
	f, err := strconv.ParseFloat(p.s[start:p.pos], 64)
	if err != nil {
		return 0, ErrInvalid
	}
	return f, nil
}

// position reads as many numbers as cur requires, else 2 to 4, which then fix cur. MySQL
// reads "1-2" as two numbers; with Z or M, numbers need white space between them, as in
// PostGIS.
func (p *wktParser) position(cur *wktDims) error {
	n, glued := 0, false
	for n < 4 {
		spaced := p.pos < len(p.s) && strings.IndexByte(" \t\n\v\f\r", p.s[p.pos]) >= 0
		if c := p.peek(); n >= 2 && (c == ',' || c == ')') {
			break
		}
		glued = glued || n > 0 && !spaced
		f, err := p.number()
		if err != nil {
			return err
		}
		p.out = binary.LittleEndian.AppendUint64(p.out, math.Float64bits(f))
		n++
	}
	if n > 2 && glued {
		return ErrInvalid
	}
	if !cur.known {
		cur.d, cur.known = [...]dims{dimsXY, dimsXYZ, dimsXYZM}[n-2], true
		p.fix(cur.d)
	}
	if 8*n != cur.d.size() {
		return ErrInvalid
	}
	p.visit(p.out[len(p.out)-8*n:], 8*n)
	return nil
}

func (p *wktParser) list(item func() error) error {
	if err := p.expect('('); err != nil {
		return err
	}
	for {
		if err := item(); err != nil {
			return err
		}
		if p.peek() != ',' {
			return p.expect(')')
		}
		p.pos++
	}
}

func (p *wktParser) header(typ GeomType) {
	p.out = append(p.out, byteOrderLittle)
	if !p.fixed {
		p.words = append(p.words, len(p.out))
	}
	p.out = binary.LittleEndian.AppendUint32(p.out, uint32(typ)|p.d.flags())
}

// fix takes the first dimensions known as every geometry's, since a member must match its
// parent.
func (p *wktParser) fix(d dims) {
	if p.fixed {
		return
	}
	p.d, p.fixed = d, true
	for _, word := range p.words {
		binary.LittleEndian.PutUint32(p.out[word:], binary.LittleEndian.Uint32(p.out[word:])|d.flags())
	}
}

// counted reads a list of items after a count, filled in at the end.
func (p *wktParser) counted(item func() error) (int, error) {
	at := len(p.out)
	p.out = append(p.out, 0, 0, 0, 0)
	n := 0
	err := p.list(func() error {
		n++
		return item()
	})
	binary.LittleEndian.PutUint32(p.out[at:], uint32(n))
	return n, err
}

func (p *wktParser) point(cur *wktDims) error {
	if err := p.expect('('); err != nil {
		return err
	}
	if err := p.position(cur); err != nil {
		return err
	}
	return p.expect(')')
}

// line sets broken for fewer than least points, or a ring not closed on X and Y.
func (p *wktParser) line(cur *wktDims, least int, ring bool) error {
	start := len(p.out) + 4
	n, err := p.counted(func() error { return p.position(cur) })
	if err != nil {
		return err
	}
	size := cur.d.size()
	if n < least || ring && !bytes.Equal(p.out[start:start+16], p.out[len(p.out)-size:len(p.out)-size+16]) {
		p.broken = true
	}
	return nil
}

func (p *wktParser) polygon(cur *wktDims) error {
	_, err := p.counted(func() error { return p.line(cur, 4, true) })
	return err
}

// multiPoint reads a MULTIPOINT's points: in WKT either all in parentheses or none of them.
func (p *wktParser) multiPoint(cur *wktDims) error {
	if p.peek() != '(' {
		return ErrInvalid
	}
	open := p.pos
	p.pos++
	parenthesized := p.peek() == '('
	p.pos = open
	_, err := p.counted(func() error {
		p.header(TypePoint)
		if empty, err := p.memberEmpty(TypePoint, cur); empty || err != nil {
			return err
		}
		if p.ewkt {
			parenthesized = p.peek() == '('
		}
		if parenthesized {
			return p.point(cur)
		}
		return p.position(cur)
	})
	return err
}

var wktMarkers = map[string]dims{"Z": dimsXYZ, "M": dimsXYM, "ZM": dimsXYZM}

// keyword reads a geometry keyword and its marker, written apart (POINT Z) or joined
// (POINTZ).
func (p *wktParser) keyword() (GeomType, wktDims) {
	word := p.word()
	for _, m := range []string{"ZM", "Z", "M"} {
		if base, ok := strings.CutSuffix(word, m); ok && wktTypes[base] != 0 {
			return wktTypes[base], wktDims{d: wktMarkers[m], known: true, marked: true}
		}
	}
	at := p.pos
	if d, ok := wktMarkers[p.word()]; ok {
		return wktTypes[word], wktDims{d: d, known: true, marked: true}
	}
	p.pos = at
	return wktTypes[word], wktDims{}
}

var wktTypes = map[string]GeomType{
	"POINT": TypePoint, "LINESTRING": TypeLineString, "POLYGON": TypePolygon,
	"MULTIPOINT": TypeMultiPoint, "MULTILINESTRING": TypeMultiLineString,
	"MULTIPOLYGON": TypeMultiPolygon, "GEOMETRYCOLLECTION": TypeGeometryCollection,
}

// geometry reads one geometry; parent is what its parent fixed. A member must match its
// parent, as in PostGIS; an empty one takes a marked parent's dimensions, else 2D.
func (p *wktParser) geometry(depth int, parent wktDims) (dims, error) {
	if depth > MaxDepth {
		return 0, ErrTooDeep
	}
	typ, cur := p.keyword()
	if typ == 0 || cur.known && parent.known && cur.d != parent.d {
		return 0, ErrInvalid
	}
	empty := (p.ewkt || typ == TypeGeometryCollection) && p.emptyWord()
	if !empty && typ >= TypeMultiPoint && typ <= TypeMultiPolygon && depth == MaxDepth {
		// Their members are a level deeper, and there is at least one.
		return 0, ErrTooDeep
	}
	if cur.known {
		p.fix(cur.d)
	}
	p.header(typ)
	var err error
	switch {
	case empty:
		p.empty(typ, &cur, parent)
	case typ == TypePoint:
		err = p.point(&cur)
	case typ == TypeLineString:
		err = p.line(&cur, 2, false)
	case typ == TypePolygon:
		err = p.polygon(&cur)
	case typ == TypeMultiPoint:
		err = p.multiPoint(&cur)
	case typ == TypeMultiLineString:
		_, err = p.counted(func() error {
			p.header(TypeLineString)
			if empty, err := p.memberEmpty(TypeLineString, &cur); empty || err != nil {
				return err
			}
			return p.line(&cur, 2, false)
		})
	case typ == TypeMultiPolygon:
		_, err = p.counted(func() error {
			p.header(TypePolygon)
			if empty, err := p.memberEmpty(TypePolygon, &cur); empty || err != nil {
				return err
			}
			return p.polygon(&cur)
		})
	default:
		err = p.collection(depth, parent, &cur)
	}
	if err != nil {
		return 0, err
	}
	if parent.known && cur.d != parent.d {
		return 0, ErrInvalid
	}
	return cur.d, nil
}

func (p *wktParser) emptyWord() bool {
	at := p.pos
	if p.word() == "EMPTY" {
		return true
	}
	p.pos = at
	return false
}

// empty writes an empty geometry's body. Its dimensions are its marker's, else a marked
// parent's, else 2D, as in PostGIS.
func (p *wktParser) empty(typ GeomType, cur *wktDims, parent wktDims) {
	if !cur.known {
		cur.known = true
		if parent.marked {
			cur.d = parent.d
		}
		p.fix(cur.d)
	}
	if typ != TypePoint {
		p.out = append(p.out, 0, 0, 0, 0)
		return
	}
	for range cur.d.size() / 8 {
		p.out = binary.LittleEndian.AppendUint64(p.out, emptyPointNaN)
	}
}

// memberEmpty reads a MULTI type's EMPTY member, in EWKT only; parent is the MULTI type's.
func (p *wktParser) memberEmpty(typ GeomType, parent *wktDims) (bool, error) {
	if !p.ewkt || !p.emptyWord() {
		return false, nil
	}
	var cur wktDims
	p.empty(typ, &cur, *parent)
	if parent.known && parent.d != cur.d {
		return true, ErrInvalid
	}
	parent.d, parent.known = cur.d, true
	return true, nil
}

// collection reads a GEOMETRYCOLLECTION's members, or () with only white space between, which
// MySQL reads as GEOMETRYCOLLECTION EMPTY.
func (p *wktParser) collection(depth int, parent wktDims, cur *wktDims) error {
	members := parent
	if cur.known {
		members = *cur
	}
	if p.peek() != '(' {
		return ErrInvalid
	}
	open := p.pos
	if p.pos++; p.peek() == ')' {
		p.pos++
		p.empty(TypeGeometryCollection, cur, parent)
		return nil
	}
	p.pos = open
	_, err := p.counted(func() error {
		d, err := p.geometry(depth+1, members)
		if !members.known {
			members = wktDims{d: d, known: true}
		}
		return err
	})
	if err != nil {
		return err
	}
	cur.d, cur.known = members.d, true
	return nil
}

// ToWKT writes a bare value as ST_AsText returns it: MySQL's WKT with PostGIS's Z, M and ZM
// markers, X and Y swapped if swapXY. A malformed value, or an empty geometry other than
// GEOMETRYCOLLECTION EMPTY, is ErrInvalid.
func ToWKT(bare []byte, swapXY bool) (string, error) {
	w := wktWriter{swap: swapXY}
	return w.write(bare)
}

// ToEWKT writes a bare value as ST_AsEWKT returns it: PostGIS's EWKT, SRID=n; first unless the
// SRID is 0, every empty geometry, longitude first, numbers as in ToWKT. A malformed value is
// ErrInvalid.
func ToEWKT(bare []byte) (string, error) {
	w := wktWriter{ewkt: true}
	ewkt, err := w.write(bare)
	if err == nil && w.lostZ {
		// No coordinates tell an empty geometry's Z, so every keyword gets its marker: POINTZ.
		w = wktWriter{ewkt: true, markZ: true}
		ewkt, err = w.write(bare)
	}
	return ewkt, err
}

func (w *wktWriter) write(bare []byte) (string, error) {
	if len(bare) < sridSize {
		return "", ErrInvalid
	}
	w.c = cursor{buf: bare[sridSize:]}
	w.buf = make([]byte, 0, 2*len(bare))
	if srid := binary.LittleEndian.Uint32(bare); w.ewkt && srid != 0 {
		w.buf = append(w.buf, "SRID="...)
		w.buf = strconv.AppendUint(w.buf, uint64(srid), 10)
		w.buf = append(w.buf, ';')
	}
	if err := w.geometry(1, anyType, dimsXY); err != nil {
		return "", err
	}
	if w.c.pos != len(w.c.buf) {
		return "", ErrInvalid
	}
	return string(w.buf), nil
}

// wktWriter reads with the validator's checks, so a corrupt stored value is an error.
type wktWriter struct {
	c     cursor
	swap  bool
	ewkt  bool
	markZ bool
	lostZ bool
	buf   []byte
}

// float writes the shortest decimal that reads back, in exponent notation from 1e15 and below
// 1e-15 in magnitude, or where the fixed form would pass 25 characters.
func (w *wktWriter) float(f float64) {
	start := len(w.buf)
	if a := math.Abs(f); a < 1e15 && (a == 0 || a >= 1e-15) {
		if w.buf = strconv.AppendFloat(w.buf, f, 'f', -1, 64); len(w.buf)-start <= 25 {
			return
		}
	}
	w.buf = strconv.AppendFloat(w.buf[:start], f, 'e', -1, 64)
	// Go writes the exponent with a sign and two digits or more, MySQL with neither.
	e := start + bytes.IndexByte(w.buf[start:], 'e') + 1
	exp, _ := strconv.Atoi(string(w.buf[e:]))
	w.buf = strconv.AppendInt(w.buf[:e], int64(exp), 10)
}

func (w *wktWriter) position(p []byte) {
	at := func(i int) float64 { return math.Float64frombits(binary.LittleEndian.Uint64(p[8*i:])) }
	x, y := at(0), at(1)
	if w.swap {
		x, y = y, x
	}
	w.float(x)
	w.buf = append(w.buf, ' ')
	w.float(y)
	for i := 2; i < len(p)/8; i++ {
		w.buf = append(w.buf, ' ')
		w.float(at(i))
	}
}

// keyword writes name with PostGIS's marker for Z or M: "POINT Z (" in WKT; in EWKT M only,
// "POINTM(", unless markZ, since the number of coordinates tells Z.
func (w *wktWriter) keyword(name string, d dims) {
	w.buf = append(w.buf, name...)
	if !w.ewkt {
		w.buf = append(w.buf, [...]string{"", " Z ", " M ", " ZM "}[d]...)
	} else if d == dimsXYM || w.markZ {
		w.buf = append(w.buf, [...]string{"", "Z", "M", "ZM"}[d]...)
	}
}

// emptyIf writes EMPTY if empty, after a space if named.
func (w *wktWriter) emptyIf(empty, named bool, d dims) bool {
	if empty {
		w.lostZ = w.lostZ || d&dimsXYZ != 0
		if named && w.buf[len(w.buf)-1] != ' ' {
			w.buf = append(w.buf, ' ')
		}
		w.buf = append(w.buf, "EMPTY"...)
	}
	return empty
}

// point writes a MULTIPOINT's member without parentheses in EWKT, as PostGIS does.
func (w *wktWriter) point(d dims, named bool) error {
	p, err := w.c.next(d.size())
	if err != nil {
		return err
	}
	if !finite(p) {
		if !w.ewkt || !allNaN(p) {
			return ErrInvalid
		}
		w.emptyIf(true, named, d)
		return nil
	}
	parens := named || !w.ewkt
	if parens {
		w.buf = append(w.buf, '(')
	}
	w.position(p)
	if parens {
		w.buf = append(w.buf, ')')
	}
	return nil
}

func allNaN(coords []byte) bool {
	for i := 0; i < len(coords); i += 8 {
		if !math.IsNaN(math.Float64frombits(binary.LittleEndian.Uint64(coords[i:]))) {
			return false
		}
	}
	return true
}

// list writes n items in parentheses; none is ErrInvalid.
func (w *wktWriter) list(n int, item func() error) error {
	if n == 0 {
		return ErrInvalid
	}
	w.buf = append(w.buf, '(')
	for i := range n {
		if i > 0 {
			w.buf = append(w.buf, ',')
		}
		if err := item(); err != nil {
			return err
		}
	}
	w.buf = append(w.buf, ')')
	return nil
}

func (w *wktWriter) line(d dims, named bool) error {
	n, err := w.c.count(d.size())
	if err != nil || w.emptyIf(n == 0 && w.ewkt, named, d) {
		return err
	}
	return w.positions(n, d)
}

func (w *wktWriter) positions(n int, d dims) error {
	return w.list(n, func() error {
		p, err := w.c.next(d.size())
		if err != nil || !finite(p) {
			return ErrInvalid
		}
		w.position(p)
		return nil
	})
}

func (w *wktWriter) polygon(d dims, named bool) error {
	n, err := w.c.count(4)
	if err != nil || w.emptyIf(n == 0 && w.ewkt, named, d) {
		return err
	}
	return w.list(n, func() error {
		m, err := w.c.count(d.size())
		if err != nil {
			return err
		}
		return w.positions(m, d)
	})
}

var wktNames = [...]string{
	TypePoint: "POINT", TypeLineString: "LINESTRING", TypePolygon: "POLYGON",
	TypeMultiPoint: "MULTIPOINT", TypeMultiLineString: "MULTILINESTRING",
	TypeMultiPolygon: "MULTIPOLYGON", TypeGeometryCollection: "GEOMETRYCOLLECTION",
}

// geometry writes one geometry; want and parentDims are what its parent requires. A MULTI
// type's members are written without their keyword.
func (w *wktWriter) geometry(depth int, want GeomType, parentDims dims) error {
	if depth > MaxDepth {
		return ErrInvalid
	}
	if err := w.c.littleEndian(); err != nil {
		return err
	}
	word, err := w.c.uint32()
	if err != nil {
		return err
	}
	typ, d, hasSRID, ok := splitType(word)
	if !ok || hasSRID || depth > 1 && (d != parentDims || want != anyType && typ != want) {
		return ErrInvalid
	}
	named := want == anyType
	if named {
		w.keyword(wktNames[typ], d)
	}
	switch typ {
	case TypePoint:
		return w.point(d, named)
	case TypeLineString:
		return w.line(d, named)
	case TypePolygon:
		return w.polygon(d, named)
	}
	n, err := w.c.count(5)
	if err != nil || w.emptyIf(n == 0 && (w.ewkt || typ == TypeGeometryCollection), named, d) {
		return err
	}
	return w.list(n, func() error { return w.geometry(depth+1, memberTypeOf(typ), d) })
}
