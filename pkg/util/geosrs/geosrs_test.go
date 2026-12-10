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
	"math"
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
