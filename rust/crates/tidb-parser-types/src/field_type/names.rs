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

use super::FieldTypeCode;

/// Returns the source type label for one code.
pub fn type_str(code: FieldTypeCode) -> &'static str {
    type_to_str(code, "")
}

/// Returns the source type label, applying binary text/blob aliases.
pub fn type_to_str(code: FieldTypeCode, charset: &str) -> &'static str {
    let binary = charset == "binary";
    match code {
        FieldTypeCode::Bit => "bit",
        FieldTypeCode::Blob => {
            if binary {
                "blob"
            } else {
                "text"
            }
        }
        FieldTypeCode::Date => "date",
        FieldTypeCode::Datetime => "datetime",
        FieldTypeCode::Unspecified => "unspecified",
        FieldTypeCode::NewDecimal => "decimal",
        FieldTypeCode::Double => "double",
        FieldTypeCode::Enum => "enum",
        FieldTypeCode::Float => "float",
        FieldTypeCode::Geometry => "geometry",
        FieldTypeCode::VectorFloat32 => "vector",
        FieldTypeCode::Int24 => "mediumint",
        FieldTypeCode::Json => "json",
        FieldTypeCode::Long => "int",
        FieldTypeCode::LongLong => "bigint",
        FieldTypeCode::LongBlob => {
            if binary {
                "longblob"
            } else {
                "longtext"
            }
        }
        FieldTypeCode::MediumBlob => {
            if binary {
                "mediumblob"
            } else {
                "mediumtext"
            }
        }
        FieldTypeCode::Null => {
            if binary {
                "binary"
            } else {
                "null"
            }
        }
        FieldTypeCode::Set => "set",
        FieldTypeCode::Short => "smallint",
        FieldTypeCode::String => {
            if binary {
                "binary"
            } else {
                "char"
            }
        }
        FieldTypeCode::Duration => "time",
        FieldTypeCode::Timestamp => "timestamp",
        FieldTypeCode::Tiny => "tinyint",
        FieldTypeCode::TinyBlob => {
            if binary {
                "tinyblob"
            } else {
                "tinytext"
            }
        }
        FieldTypeCode::Varchar => {
            if binary {
                "varbinary"
            } else {
                "varchar"
            }
        }
        FieldTypeCode::VarString => "var_string",
        FieldTypeCode::Year => "year",
        FieldTypeCode::NewDate | FieldTypeCode::Unknown(_) => "",
    }
}

/// Converts a source type label to its code, including blob/binary aliases.
pub fn str_to_type(label: &str) -> FieldTypeCode {
    match label {
        "bit" => FieldTypeCode::Bit,
        "text" | "blob" => FieldTypeCode::Blob,
        "date" => FieldTypeCode::Date,
        "datetime" => FieldTypeCode::Datetime,
        "unspecified" => FieldTypeCode::Unspecified,
        "decimal" => FieldTypeCode::NewDecimal,
        "double" => FieldTypeCode::Double,
        "enum" => FieldTypeCode::Enum,
        "float" => FieldTypeCode::Float,
        "geometry" => FieldTypeCode::Geometry,
        "vector" => FieldTypeCode::VectorFloat32,
        "mediumint" => FieldTypeCode::Int24,
        "json" => FieldTypeCode::Json,
        "int" => FieldTypeCode::Long,
        "bigint" => FieldTypeCode::LongLong,
        "longtext" | "longblob" => FieldTypeCode::LongBlob,
        "mediumtext" | "mediumblob" => FieldTypeCode::MediumBlob,
        "null" => FieldTypeCode::Null,
        "set" => FieldTypeCode::Set,
        "smallint" => FieldTypeCode::Short,
        "char" | "binary" => FieldTypeCode::String,
        "time" => FieldTypeCode::Duration,
        "timestamp" => FieldTypeCode::Timestamp,
        "tinyint" => FieldTypeCode::Tiny,
        "tinytext" | "tinyblob" => FieldTypeCode::TinyBlob,
        "varchar" | "varbinary" => FieldTypeCode::Varchar,
        "var_string" => FieldTypeCode::VarString,
        "year" => FieldTypeCode::Year,
        _ => FieldTypeCode::Unspecified,
    }
}

/// Go `GeometryType`: the subtype of a `TypeGeometry` field, the kind of
/// geometry a column accepts. The values are the OGC WKB geometry type codes.
/// They are persisted in the table schema, so they must not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum GeometryType {
    /// GEOMETRY, which accepts any subtype.
    Geometry = 0,
    /// POINT.
    Point = 1,
    /// LINESTRING.
    LineString = 2,
    /// POLYGON.
    Polygon = 3,
    /// MULTIPOINT.
    MultiPoint = 4,
    /// MULTILINESTRING.
    MultiLineString = 5,
    /// MULTIPOLYGON.
    MultiPolygon = 6,
    /// GEOMETRYCOLLECTION, also spelled GEOMCOLLECTION.
    GeometryCollection = 7,
}

impl GeometryType {
    /// Every subtype, at the index of its code.
    const ALL: [Self; 8] = [
        Self::Geometry,
        Self::Point,
        Self::LineString,
        Self::Polygon,
        Self::MultiPoint,
        Self::MultiLineString,
        Self::MultiPolygon,
        Self::GeometryCollection,
    ];

    pub(super) fn from_wkb_code(code: u8) -> Self {
        Self::ALL.get(usize::from(code)).copied().unwrap_or(Self::Geometry)
    }

    /// The type name as MySQL prints it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Geometry => "geometry",
            Self::Point => "point",
            Self::LineString => "linestring",
            Self::Polygon => "polygon",
            Self::MultiPoint => "multipoint",
            Self::MultiLineString => "multilinestring",
            Self::MultiPolygon => "multipolygon",
            Self::GeometryCollection => "geomcollection",
        }
    }

    /// The subtype that [`Self::name`] prints as `name`, in any case.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|geometry| geometry.name().eq_ignore_ascii_case(name))
    }
}
