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

//! Go `pkg/types/geometry.go`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::LazyLock;

use crate::{type_to_str, FieldTypeCode, GeometryType};

/// Go `GeometryEnabled`: gates geometry columns; true only in test builds, a
/// variable so tests can turn it off.
static GEOMETRY_ENABLED: LazyLock<AtomicBool> = LazyLock::new(|| AtomicBool::new(tidb_intest::in_test()));

/// Whether geometry columns are allowed.
#[must_use]
pub fn geometry_enabled() -> bool {
    GEOMETRY_ENABLED.load(Ordering::Relaxed)
}

/// Sets what [`geometry_enabled`] answers, for a test of the closed gate.
pub fn set_geometry_enabled(enabled: bool) {
    GEOMETRY_ENABLED.store(enabled, Ordering::Relaxed);
}

/// Go `TypeToStrWithSubtype`: [`type_to_str`], except that it names a
/// geometry type by its subtype `geo`, such as point, as MySQL does in
/// information_schema.COLUMNS.DATA_TYPE.
#[must_use]
pub fn type_to_str_with_subtype(code: FieldTypeCode, charset: &str, geo: GeometryType) -> &'static str {
    if code == FieldTypeCode::Geometry {
        return geo.name();
    }
    type_to_str(code, charset)
}
