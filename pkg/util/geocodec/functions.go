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
)

// FromEWKB converts EWKB into the stored format by convertInput's and ParseColumnValue's
// rules; empty geometries are allowed.
func FromEWKB(ewkb []byte) (stored []byte, srid uint32, env Envelope, err error) {
	if stored, err = convertInput(ewkb, true); err != nil {
		return nil, 0, Envelope{}, err
	}
	bare, srid, sum, err := ParseColumnValue(stored[1:])
	if err != nil {
		return nil, 0, Envelope{}, err
	}
	return append(stored[:1], bare...), srid, sum.Envelope, nil
}

// ToEWKB moves a bare value's SRID into its root header, as EWKB holds it.
func ToEWKB(bare []byte) ([]byte, error) {
	srid, _, err := Header(bare)
	if err != nil {
		return nil, err
	}
	ewkb := make([]byte, 0, len(bare))
	ewkb = append(ewkb, bare[sridSize])
	ewkb = binary.LittleEndian.AppendUint32(ewkb, binary.LittleEndian.Uint32(bare[sridSize+1:])|ewkbSRID)
	ewkb = binary.LittleEndian.AppendUint32(ewkb, srid)
	return append(ewkb, bare[sridSize+5:]...), nil
}

// FromWKB converts WKB, as ST_GeomFromWKB takes it, into the stored format at srid, with
// convertInput's and ParseColumnValue's rules and MySQL's: no empty geometry except
// GEOMETRYCOLLECTION EMPTY. check sees each position after swapXY; its first error is
// returned only for an otherwise valid value, as is.
func FromWKB(wkb []byte, srid uint32, swapXY bool, check func(x, y float64) error) ([]byte, error) {
	c := converter{noEmpty: true, xyVisitor: xyVisitor{swapXY: swapXY, check: check}}
	stored, err := c.toStored(wkb)
	if err != nil {
		return nil, err
	}
	return finishInput(stored, srid, c.checkErr)
}

// finishInput sets stored's SRID and applies ParseColumnValue's rules; checkErr comes only
// after them.
func finishInput(stored []byte, srid uint32, checkErr error) ([]byte, error) {
	binary.LittleEndian.PutUint32(stored[1:], srid)
	bare, _, _, err := ParseColumnValue(stored[1:])
	if err != nil {
		return nil, err
	}
	if checkErr != nil {
		return nil, checkErr
	}
	return append(stored[:1], bare...), nil
}

// ToWKB writes a bare value that ParseColumnValue accepted as ST_AsBinary returns it: no
// SRID, Z and M as ISO type codes, X and Y swapped if swapXY. An empty geometry other than
// GEOMETRYCOLLECTION EMPTY is ErrInvalid.
func ToWKB(bare []byte, swapXY bool) ([]byte, error) {
	c := converter{noEmpty: true, isoOut: true, xyVisitor: xyVisitor{swapXY: swapXY}}
	return c.convert(make([]byte, 0, len(bare)-sridSize), bare[sridSize:])
}
