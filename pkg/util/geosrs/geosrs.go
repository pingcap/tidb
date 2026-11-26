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
//
// It is a stub for now that knows only the two SRIDs. It will hold the SRS catalog, such
// as the rows information_schema.st_spatial_reference_systems shows.
package geosrs

import (
	"fmt"
)

const (
	// SRID0 is the abstract Cartesian plane, with unitless X and Y and no bounds.
	SRID0 uint32 = 0
	// SRID4326 is WGS 84, the geographic SRS GPS coordinates are expressed in.
	SRID4326 uint32 = 4326
)

// Supported reports whether srid is a spatial reference system TiDB supports.
func Supported(srid uint32) bool {
	switch srid {
	case SRID0, SRID4326:
		return true
	}
	return false
}

// The bounds of a geographic SRS, in degrees.
const (
	maxLatitude  = 90.0
	maxLongitude = 180.0
)

// RangeError reports a coordinate outside the bounds of a geographic SRS.
type RangeError struct {
	// Latitude says which coordinate is out of range: the latitude if true, else the
	// longitude.
	Latitude bool
	// Value is the coordinate, in degrees.
	Value float64
}

func (e *RangeError) Error() string {
	if e.Latitude {
		return fmt.Sprintf("latitude %g is out of range, it must be within [%g, %g]", e.Value, -maxLatitude, maxLatitude)
	}
	return fmt.Sprintf("longitude %g is out of range, it must be within [%g, %g]", e.Value, -maxLongitude, maxLongitude)
}

// CheckEnvelope checks a geometry of SRID srid in stored axis order, whose positions the
// X and Y bounds given enclose, against the bounds of its SRS, and returns a *RangeError
// for a bound outside them, a latitude before a longitude. SRID 4326 is geographic and
// stored longitude first, so X is a longitude within [-180, 180] and Y a latitude within
// [-90, 90]. SRID 0 has no bounds, and an SRID outside the catalog is not checked, since
// its SRS class is unknown. A geometry without positions has no bounds to check.
func CheckEnvelope(srid uint32, minX, minY, maxX, maxY float64) error {
	if srid != SRID4326 {
		return nil
	}
	switch {
	case minY < -maxLatitude:
		return &RangeError{Latitude: true, Value: minY}
	case maxY > maxLatitude:
		return &RangeError{Latitude: true, Value: maxY}
	case minX < -maxLongitude:
		return &RangeError{Value: minX}
	case maxX > maxLongitude:
		return &RangeError{Value: maxX}
	}
	return nil
}
