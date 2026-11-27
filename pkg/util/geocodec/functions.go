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

// FromEWKB converts EWKB, as ST_GeomFromEWKB takes it, into the stored format, with
// convertInput's rules and ParseColumnValue's: empty geometries are allowed, as in PostGIS.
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
