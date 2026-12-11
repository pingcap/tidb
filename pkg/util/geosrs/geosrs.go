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

// Package geosrs describes the spatial reference systems (SRSs) TiDB supports: SRID 0,
// the unitless Cartesian plane, and SRID 4326, WGS 84 geographic.
package geosrs

import "slices"

const (
	// SRID0 is the abstract Cartesian plane, with unitless X and Y and no bounds.
	SRID0 uint32 = 0
	// SRID4326 is WGS 84, the geographic SRS GPS coordinates are expressed in.
	SRID4326 uint32 = 4326
)

// SRS is a spatial reference system: one row of the catalog, which
// information_schema.st_spatial_reference_systems shows, with that table's columns.
type SRS struct {
	// Name is SRS_NAME.
	Name string
	// ID is SRS_ID, the SRID.
	ID uint32
	// Organization is ORGANIZATION, the authority that defines the SRS, and
	// OrganizationCoordSysID is ORGANIZATION_COORDSYS_ID, the SRS's code there. An empty
	// Organization makes both NULL.
	Organization           string
	OrganizationCoordSysID uint32
	// Definition is DEFINITION, the SRS in OGC well-known text.
	Definition string
	// Description is DESCRIPTION. Empty is NULL.
	Description string
}

// catalog holds the rows MySQL 9.7.2 returns for SRID 0 and 4326, column for column, in
// SRID order.
var catalog = []SRS{
	{ID: SRID0},
	{
		Name:                   "WGS 84",
		ID:                     SRID4326,
		Organization:           "EPSG",
		OrganizationCoordSysID: 4326,
		Definition: `GEOGCS["WGS 84",DATUM["World Geodetic System 1984",SPHEROID["WGS 84",6378137,298.257223563,` +
			`AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],` +
			`UNIT["degree",0.017453292519943278,AUTHORITY["EPSG","9122"]],AXIS["Lat",NORTH],AXIS["Lon",EAST],` +
			`AUTHORITY["EPSG","4326"]]`,
	},
}

// Catalog returns the catalog's rows in SRID order.
func Catalog() []SRS {
	return slices.Clone(catalog)
}

// Supported reports whether srid is in the catalog.
func Supported(srid uint32) bool {
	return slices.ContainsFunc(catalog, func(s SRS) bool { return s.ID == srid })
}
