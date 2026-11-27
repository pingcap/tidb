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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEWKBPair(t *testing.T) {
	// Little-endian EWKB with the SRID flag comes back byte for byte, Z, M, empty geometries
	// and any SRID included.
	for _, b := range []string{
		"01 01000020 E6100000 0000000000000040 000000000000F03F",
		"01 010000A0 110F0000 000000000000F03F 0000000000000040 0000000000000840",
		"01 01000060 E6100000 000000000000F03F 0000000000000040 0000000000000840",
		"01 010000E0 39300000 000000000000F03F 0000000000000040 0000000000000840 0000000000001040",
		"01 02000020 00000000 00000000",
		"01 03000020 00000000 00000000",
		"01 01000020 E6100000 000000000000F87F 000000000000F87F",
		"01 04000020 00000000 01000000 01 01000000 000000000000F87F 000000000000F87F",
		"01 07000020 00000000 00000000",
		// A ring that closes in X and Y is closed, whatever its M, as in PostGIS.
		"01 03000060 00000000 01000000 04000000 0000000000000000 0000000000000000 000000000000F03F 000000000000F03F 0000000000000000 0000000000000040 000000000000F03F 000000000000F03F 0000000000000840 0000000000000000 0000000000000000 0000000000001040",
	} {
		ewkb := mustHex(t, b)
		stored, _, _, err := FromEWKB(ewkb)
		require.NoError(t, err, b)
		bare, err := StoredToBare(stored)
		require.NoError(t, err, b)
		require.Equal(t, ewkb[5:9], bare[:4], b)
		back, err := ToEWKB(bare)
		require.NoError(t, err, b)
		require.Equal(t, ewkb, back, b)
	}
	for in, want := range map[string]string{
		// PostGIS 3.6.1: ST_AsEWKB(ST_SetSRID('POINT(1 2)', 4326), 'XDR').
		"00 20000001 000010E6 3FF0000000000000 4000000000000000": "E6100000 01 01000000 000000000000F03F 0000000000000040",
		// No SRID is SRID 0.
		"01 01000080 000000000000F03F 0000000000000040 0000000000000840": "00000000 01 01000080 000000000000F03F 0000000000000040 0000000000000840",
		// POINT EMPTY gets the NaN PostGIS writes, whatever NaN it was read with.
		"01 01000020 E6100000 010000000000F87F 000000000000F8FF": "E6100000 01 01000000 000000000000F87F 000000000000F87F",
	} {
		stored, srid, _, err := FromEWKB(mustHex(t, in))
		require.NoError(t, err, in)
		require.Equal(t, BareToStored(mustHex(t, want)), stored, in)
		require.Equal(t, binary.LittleEndian.Uint32(stored[1:]), srid, in)
	}
	_, _, env, err := FromEWKB(mustHex(t, "01 02000020 E6100000 02000000 0000000000000040 000000000000F03F 00000000000008C0 0000000000001440"))
	require.NoError(t, err)
	require.Equal(t, Envelope{MinX: -3, MinY: 1, MaxX: 2, MaxY: 5, NotEmpty: true}, env)

	// PostGIS's structure rules: a linestring of 2+ points, a ring of 4+ and closed, finite
	// coordinates.
	for _, b := range []string{
		"01 02000020 00000000 01000000 0000000000000000 000000000000F03F",
		"01 03000020 00000000 01000000 03000000 0000000000000000 0000000000000000 000000000000F03F 0000000000000000 0000000000000000 0000000000000000",
		"01 03000020 00000000 01000000 04000000 0000000000000000 0000000000000000 000000000000F03F 0000000000000000 000000000000F03F 000000000000F03F 0000000000000000 0000000000000040",
		"01 01000020 E6100000 000000000000F87F 0000000000000040",
		"01 01000020 E6100000 000000000000F03F",
		"01 04000020 00000000 01000000 01 01000020 E6100000 000000000000F03F 0000000000000040",
		"",
	} {
		_, _, _, err := FromEWKB(mustHex(t, b))
		require.ErrorIs(t, err, ErrInvalid, b)
	}
	_, err = ToEWKB(nil)
	require.ErrorIs(t, err, ErrInvalid)
}
