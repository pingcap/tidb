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

package geosrs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSupported(t *testing.T) {
	require.True(t, Supported(SRID0))
	require.True(t, Supported(SRID4326))
	// 3857 is in MySQL's catalog but not in TiDB's.
	for _, srid := range []uint32{1, 3857, 4269, 4325, 4327, math.MaxUint32} {
		require.False(t, Supported(srid), "SRID %d", srid)
	}
}

func TestCheckEnvelope(t *testing.T) {
	require.NoError(t, CheckEnvelope(SRID4326, -180, -90, 180, 90))
	for _, c := range []struct {
		minX, minY, maxX, maxY float64
		want                   RangeError
	}{
		{0, -91, 0, 100, RangeError{Latitude: true, Value: -91}},
		{0, 0, 0, 100, RangeError{Latitude: true, Value: 100}},
		{-181, 0, 181, 0, RangeError{Value: -181}},
		{0, 0, 181, 0, RangeError{Value: 181}},
	} {
		err := CheckEnvelope(SRID4326, c.minX, c.minY, c.maxX, c.maxY)
		var re *RangeError
		require.True(t, errors.As(err, &re), "%v: %v", c, err)
		require.Equal(t, c.want, *re)
		require.NoError(t, CheckEnvelope(SRID0, c.minX, c.minY, c.maxX, c.maxY))
	}
}

func TestGeographic(t *testing.T) {
	require.True(t, Geographic(SRID4326))
	for _, srid := range []uint32{SRID0, 3857, 4269, 12345} {
		require.False(t, Geographic(srid), "SRID %d", srid)
	}
}

func TestCheckXY(t *testing.T) {
	// On 4326, X is the longitude and Y the latitude, and the bounds are inclusive.
	for _, xy := range [][2]float64{{0, 0}, {-180, -90}, {180, 90}} {
		require.NoError(t, CheckXY(SRID4326, xy[0], xy[1]), "%v", xy)
	}
	for xy, want := range map[[2]float64]RangeError{
		{0, -90.000001}: {Latitude: true, Value: -90.000001},
		{0, 100}:        {Latitude: true, Value: 100},
		{-180.5, 0}:     {Value: -180.5},
		{200, 0}:        {Value: 200},
		// The longitude is reported first.
		{181, 91}: {Value: 181},
	} {
		var re *RangeError
		require.True(t, errors.As(CheckXY(SRID4326, xy[0], xy[1]), &re), "%v", xy)
		require.Equal(t, want, *re, "%v", xy)
	}
	require.EqualError(t, CheckXY(SRID4326, 0, 100), "latitude 100 is out of range, it must be within [-90, 90]")
	require.EqualError(t, CheckXY(SRID4326, 200, 0), "longitude 200 is out of range, it must be within [-180, 180]")
	// SRID 0 has no bounds, and the SRS class of an SRID outside the catalog is unknown.
	for _, srid := range []uint32{SRID0, 3857, 12345} {
		require.NoError(t, CheckXY(srid, -1e300, 1e300), "SRID %d", srid)
	}
}

func TestCatalog(t *testing.T) {
	// The rows MySQL 9.7.2 returns for SRID 0 and 4326, with 4326's DEFINITION checked
	// below against MySQL's LENGTH(definition) and SHA2(definition, 256).
	cat := Catalog()
	require.Len(t, cat, 2)
	require.Equal(t, []SRS{{ID: SRID0}, {
		Name:                   "WGS 84",
		ID:                     SRID4326,
		Organization:           "EPSG",
		OrganizationCoordSysID: 4326,
		Definition:             cat[1].Definition,
	}}, cat)
	require.Len(t, cat[1].Definition, 311)
	sum := sha256.Sum256([]byte(cat[1].Definition))
	require.Equal(t, "ec5c1bc4b7bba0ab81041cafca5ed87b6b048f07c48b72938fc6e7c2d594315e", hex.EncodeToString(sum[:]))

	// Supported, which DDL checks SRID n with, accepts every row.
	for _, srs := range cat {
		require.True(t, Supported(srs.ID), "SRID %d", srs.ID)
	}

	// The caller gets a copy.
	cat[0].Name = "changed"
	require.Empty(t, Catalog()[0].Name)
}

// Every supported SRID needs a case here, so a new one cannot skip CheckEnvelope or CheckXY. When
// geosrs has a function for the supported SRIDs, both should use it and this test can go.
func TestCheckEnvelopeSupported(t *testing.T) {
	// The largest envelope each SRID accepts, as minX, minY, maxX, maxY; nil for no bounds.
	bounds := map[uint32][]float64{
		SRID0:    nil,
		SRID4326: {-180, -90, 180, 90},
	}
	for srid := range uint32(1 << 24) {
		if !Supported(srid) {
			continue
		}
		b, ok := bounds[srid]
		require.True(t, ok, "SRID %d is supported but has no case here", srid)
		if b == nil {
			require.NoError(t, CheckEnvelope(srid, -math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64, math.MaxFloat64))
			require.NoError(t, CheckXY(srid, -math.MaxFloat64, -math.MaxFloat64))
			require.NoError(t, CheckXY(srid, math.MaxFloat64, math.MaxFloat64))
			continue
		}
		require.NoError(t, CheckEnvelope(srid, b[0], b[1], b[2], b[3]), "SRID %d", srid)
		require.NoError(t, CheckXY(srid, b[0], b[1]), "SRID %d", srid)
		require.NoError(t, CheckXY(srid, b[2], b[3]), "SRID %d", srid)
		for side, outward := range []float64{math.Inf(-1), math.Inf(-1), math.Inf(1), math.Inf(1)} {
			e := slices.Clone(b)
			e[side] = math.Nextafter(e[side], outward)
			require.Error(t, CheckEnvelope(srid, e[0], e[1], e[2], e[3]), "SRID %d, side %d", srid, side)
			// The corner the side belongs to: minX, minY or maxX, maxY.
			c := side / 2 * 2
			require.Error(t, CheckXY(srid, e[c], e[c+1]), "SRID %d, side %d", srid, side)
		}
	}
}
