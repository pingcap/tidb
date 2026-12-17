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
	p := wktParser{s: wkt, out: make([]byte, 1+sridSize, 1+sridSize+len(wkt)), xyVisitor: xyVisitor{swapXY: swapXY, check: check}}
	p.out[0] = Version1
	if _, err := p.geometry(1, wktDims{}); err != nil {
		return nil, err
	}
	if p.peek(); p.pos < len(p.s) || p.broken {
		return nil, ErrInvalid
	}
	return finishInput(p.out, srid, p.checkErr)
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

// multiPoint reads a MULTIPOINT's points, either all in parentheses or none of them.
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
	if typ >= TypeMultiPoint && typ <= TypeMultiPolygon && depth == MaxDepth {
		// Their members are a level deeper, and there is at least one.
		return 0, ErrTooDeep
	}
	if cur.known {
		p.fix(cur.d)
	}
	p.header(typ)
	var err error
	switch typ {
	case TypePoint:
		err = p.point(&cur)
	case TypeLineString:
		err = p.line(&cur, 2, false)
	case TypePolygon:
		err = p.polygon(&cur)
	case TypeMultiPoint:
		err = p.multiPoint(&cur)
	case TypeMultiLineString:
		_, err = p.counted(func() error {
			p.header(TypeLineString)
			return p.line(&cur, 2, false)
		})
	case TypeMultiPolygon:
		_, err = p.counted(func() error {
			p.header(TypePolygon)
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

// collection reads a GEOMETRYCOLLECTION: EMPTY, () with only white space between, or a list.
func (p *wktParser) collection(depth int, parent wktDims, cur *wktDims) error {
	members := parent
	if cur.known {
		members = *cur
	}
	empty := func() error {
		p.out = append(p.out, 0, 0, 0, 0)
		if !cur.known {
			cur.known = true
			if parent.marked {
				cur.d = parent.d
			}
			p.fix(cur.d)
		}
		return nil
	}
	if p.peek() != '(' {
		if p.word() != "EMPTY" {
			return ErrInvalid
		}
		return empty()
	}
	open := p.pos
	if p.pos++; p.peek() == ')' {
		p.pos++
		return empty()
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
