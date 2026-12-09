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
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConvertInput(t *testing.T) {
	const p12 = "000000000000F03F 0000000000000040"
	const be12 = "3FF0000000000000 4000000000000000"
	for _, c := range []struct {
		in, want string
		ewkb     bool
	}{
		{in: "00 00000001 " + be12, want: "00000000 01 01000000 " + p12},
		{in: "01 04000000 02000000 00 00000001 " + be12 + " 01 01000000 " + p12,
			want: "00000000 01 04000000 02000000 01 01000000 " + p12 + " 01 01000000 " + p12},
		// ISO codes and EWKB flags, mixed in one value.
		{in: "01 EC030000 02000000 01 E9030000 " + p12 + " 0000000000000840 00 80000001 " + be12 + " 4008000000000000",
			want: "00000000 01 04000080 02000000 01 01000080 " + p12 + " 0000000000000840 01 01000080 " + p12 + " 0000000000000840"},
		{in: "01 D2070000 01000000 " + p12 + " 0000000000000840",
			want: "00000000 01 02000040 01000000 " + p12 + " 0000000000000840"},
		// POINT EMPTY gets emptyPointNaN, in either byte order.
		{in: "00 00000001 7FF8000000000001 FFF8000000000000", want: "00000000 01 01000000 000000000000F87F 000000000000F87F"},
		// An EWKB root SRID moves into the prefix; without one the SRID is 0.
		{in: "00 20000001 000010E6 " + be12, want: "E6100000 01 01000000 " + p12, ewkb: true},
		{in: "01 01000000 " + p12, want: "00000000 01 01000000 " + p12, ewkb: true},
	} {
		got, err := convertInput(mustHex(t, c.in), c.ewkb)
		require.NoError(t, err, c.in)
		require.Equal(t, BareToStored(mustHex(t, c.want)), got, c.in)
	}

	ring := func(last string) string {
		return "01 03000000 01000000 04000000 0000000000000000 0000000000000000 000000000000F03F 0000000000000000 000000000000F03F 000000000000F03F " + last
	}
	_, err := convertInput(mustHex(t, ring("0000000000000000 0000000000000000")), false)
	require.NoError(t, err)
	for name, in := range map[string]string{
		"unclosed ring":        ring("0000000000000000 000000000000F03F"),
		"ring closed by -0":    ring("0000000000000080 0000000000000000"),
		"CircularString":       "01 08000000 03000000 0000000000000000 0000000000000000 000000000000F03F 000000000000F03F 0000000000000040 0000000000000000",
		"ISO 4000s":            "01 A10F0000 " + p12,
		"ISO code with a flag": "01 E9030080 " + p12 + " 0000000000000840",
		"SRID in WKB":          "01 01000020 E6100000 " + p12,
		"byte order 2":         "02 01000000 " + p12,
		"count beyond input":   "01 04000000 FFFFFFFF",
		"truncated":            "01 01000000 000000000000F03F",
		"trailing byte":        "01 01000000 " + p12 + " 00",
		"empty":                "",
	} {
		_, err := convertInput(mustHex(t, in), false)
		require.ErrorIs(t, err, ErrInvalid, name)
	}
	// CheckBare refuses a member of the wrong type or dimensions.
	for name, in := range map[string]string{
		"member dims differ": "01 04000080 01000000 01 01000000 " + p12,
		"member ISO dims":    "01 EC030000 01000000 01 01000000 " + p12,
		"member type":        "01 04000000 01000000 01 02000000 00000000",
	} {
		got, err := convertInput(mustHex(t, in), false)
		require.NoError(t, err, name)
		require.ErrorIs(t, CheckBare(got[1:]), ErrInvalid, name)
	}
	_, err = convertInput(mustHex(t, "01 04000000 01000000 01 01000020 E6100000 "+p12), true)
	require.ErrorIs(t, err, ErrInvalid, "member SRID")
	_, err = convertInput(nestedCollections(MaxDepth+1), false)
	require.ErrorIs(t, err, ErrTooDeep)
	got, err := convertInput(nestedCollections(MaxDepth), false)
	require.NoError(t, err)
	require.Equal(t, BareToStored(bareOf(0, nestedCollections(MaxDepth))), got)
}

// TestConvertGenerated converts generated values with big-endian members: each that has no
// polygon, whose generated rings are not closed, gives the generator's canonical form.
func TestConvertGenerated(t *testing.T) {
	rnd := rand.New(rand.NewPCG(20261127, 3))
	accepted := 0
	for _, d := range []dims{dimsXY, dimsXYZ, dimsXYM, dimsXYZM} {
		gen := wkbGen{rnd: rnd, d: d, empty: 0.15, big: 0.4}
		for i := range 400 {
			wkb, _ := gen.geometry(allTypes[i%len(allTypes)], 1)
			got, err := convertInput(wkb, false)
			if err != nil {
				require.ErrorIs(t, err, ErrInvalid, "%X", wkb)
				continue
			}
			require.Equal(t, BareToStored(bareOf(0, gen.canon)), got, "%X", wkb)
			require.Equal(t, 1+sridSize+len(wkb), cap(got), "%X", wkb)
			accepted++
		}
	}
	require.Greater(t, accepted, 600)
}

func FuzzConvertInput(f *testing.F) {
	f.Add(mustHex(f, "00 20000001 000010E6 3FF0000000000000 4000000000000000"))
	f.Add(mustHex(f, "01 EC030000 01000000 00 80000001 3FF0000000000000 4000000000000000 4008000000000000"))
	f.Add(nestedCollections(8))
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, ewkb := range []bool{false, true} {
			got, err := convertInput(b, ewkb)
			if err != nil {
				continue
			}
			require.Equal(t, 1+sridSize+len(b), cap(got), "%X", b)
			require.LessOrEqual(t, len(got), cap(got))
			// CheckBare must not panic on any output.
			_ = CheckBare(got[1:])
		}
	})
}
