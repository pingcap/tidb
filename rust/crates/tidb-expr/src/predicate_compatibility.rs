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

//! Go `pkg/expression/predicate_compatibility.go`: whether a column change
//! that rewrites no row keeps the result of a stored predicate.

use crate::expression::{ConstLevel, Expression};
use crate::scalar_function::ScalarFunction;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_proto::tipb::ScalarFuncSig;

/// Go `IsPredicateCompatible`: checks the same deterministic single-table
/// predicate built before and after a metadata-only column change. Both trees
/// must use the same definition context and preserve column dependencies. The
/// caller checks generated columns separately.
#[must_use]
pub fn is_predicate_compatible(before: &Expression, after: &Expression) -> bool {
    // A bare column still needs an implicit conversion to a truth value.
    let change = predicate_change(before, after);
    change == 0 || change == NULLABLE_BOOL
}

/// Go `predicateTypeChange`. A nonzero compatible change describes what the
/// parent can observe even though evaluating the subtree on existing rows
/// produces the same value.
type PredicateTypeChange = u8;

const WIDENS_INTEGER: PredicateTypeChange = 1;
const EXTENDS_VARCHAR: PredicateTypeChange = 1 << 1;
const DROPS_NOT_NULL: PredicateTypeChange = 1 << 2;
/// A comparison or logical result can now be NULL.
const NULLABLE_BOOL: PredicateTypeChange = 1 << 3;
const INCOMPATIBLE: PredicateTypeChange = 1 << 4;

/// Go `predicateChange`.
fn predicate_change(before: &Expression, after: &Expression) -> PredicateTypeChange {
    match (before, after) {
        // `unique_id` belongs to one build. `id` identifies the underlying
        // column.
        (Expression::Column(old), Expression::Column(new)) if old.id != 0 && old.id == new.id => {
            match (old.ret_type.as_deref(), new.ret_type.as_deref()) {
                (Some(old), Some(new)) => classify_predicate_type_change(old, new),
                _ => INCOMPATIBLE,
            }
        }
        // Comparison refinement can change a literal even with folding
        // disabled.
        (Expression::Constant(old), Expression::Constant(new))
            if old.const_level() == ConstLevel::STRICT && old.equals(new) =>
        {
            0
        }
        (Expression::ScalarFunction(old), Expression::ScalarFunction(new)) => scalar_function_change(old, new),
        _ => INCOMPATIBLE,
    }
}

/// Go `predicateChange`'s `*ScalarFunction` arm.
fn scalar_function_change(old: &ScalarFunction, new: &ScalarFunction) -> PredicateTypeChange {
    if old.func_name.lowercase() != new.func_name.lowercase()
        || old.pb_code() != new.pb_code()
        || old.collation.charset_and_collation() != new.collation.charset_and_collation()
        || old.args.len() != new.args.len()
    {
        return INCOMPATIBLE;
    }
    let mut inputs = 0;
    for (old, new) in old.args.iter().zip(&new.args) {
        let change = predicate_change(old, new);
        if change == INCOMPATIBLE {
            return INCOMPATIBLE;
        }
        inputs |= change;
    }
    let (Some(old_type), Some(new_type)) = (old.ret_type.as_deref(), new.ret_type.as_deref()) else {
        return INCOMPATIBLE;
    };
    // The same function built with identical inputs needs no special rule. In
    // particular, widening a in ABS(a + b) stops at integer addition.
    if inputs == 0 {
        return if old_type == new_type { 0 } else { INCOMPATIBLE };
    }
    if inputs & !allowed_predicate_changes(old.pb_code()) != 0 {
        return INCOMPATIBLE;
    }
    let change = classify_predicate_type_change(old_type, new_type);
    if change == DROPS_NOT_NULL && old_type.has_flag(FieldTypeFlags::IS_BOOLEAN) {
        return NULLABLE_BOOL;
    }
    change
}

/// Go `allowedPredicateChanges`: each signature admits only the listed changes
/// to its arguments. A combined change (e.g. widening and dropping NOT NULL)
/// must satisfy both rules.
fn allowed_predicate_changes(signature: ScalarFuncSig) -> PredicateTypeChange {
    use ScalarFuncSig as Sig;
    match signature {
        // These use 64-bit operands. Signedness and SQL mode must stay fixed.
        Sig::PlusInt | Sig::MinusInt | Sig::MultiplyInt | Sig::MultiplyIntUnsigned => WIDENS_INTEGER,
        Sig::EqInt | Sig::NeInt | Sig::NullEqInt | Sig::LtInt | Sig::LeInt | Sig::GtInt | Sig::GeInt => {
            WIDENS_INTEGER | DROPS_NOT_NULL
        }
        Sig::EqString
        | Sig::NeString
        | Sig::NullEqString
        | Sig::LtString
        | Sig::LeString
        | Sig::GtString
        | Sig::GeString => EXTENDS_VARCHAR | DROPS_NOT_NULL,
        Sig::IntIsNull => WIDENS_INTEGER,
        Sig::StringIsNull => EXTENDS_VARCHAR,
        Sig::LogicalAnd | Sig::LogicalOr | Sig::UnaryNotInt => NULLABLE_BOOL,
        _ => 0,
    }
}

/// Go `classifyPredicateTypeChange`.
fn classify_predicate_type_change(before: &FieldType, after: &FieldType) -> PredicateTypeChange {
    if before == after {
        return 0;
    }
    // Normalize only the attributes covered by a rule. The comparison below
    // checks all remaining attributes, including signedness, charset and
    // collation.
    let (mut old, mut new) = (before.clone(), after.clone());
    old.del_flag(FieldTypeFlags::NO_DEFAULT_VALUE);
    new.del_flag(FieldTypeFlags::NO_DEFAULT_VALUE);
    let mut change = 0;
    let (old_code, new_code) = (old.code(), new.code());
    if old_code.is_integer_type() && new_code.is_integer_type() {
        if default_length_of_integer(new_code) > default_length_of_integer(old_code) {
            change |= WIDENS_INTEGER;
            old.set_code(new_code);
            old.set_flen(new.flen());
        }
    } else if old_code == FieldTypeCode::Varchar && new_code == FieldTypeCode::Varchar {
        if new.flen() > old.flen() {
            change |= EXTENDS_VARCHAR;
            old.set_flen(new.flen());
        }
    } else if old != new {
        return INCOMPATIBLE;
    }
    if old.has_flag(FieldTypeFlags::NOT_NULL) && !new.has_flag(FieldTypeFlags::NOT_NULL) {
        change |= DROPS_NOT_NULL;
        old.del_flag(FieldTypeFlags::NOT_NULL);
    }
    if old != new {
        return INCOMPATIBLE;
    }
    change
}

/// Go `mysql.DefaultLengthOfMysqlTypes` of an integer type.
fn default_length_of_integer(code: FieldTypeCode) -> u8 {
    match code {
        FieldTypeCode::Tiny => 1,
        FieldTypeCode::Short => 2,
        FieldTypeCode::Int24 => 3,
        FieldTypeCode::Long => 4,
        _ => 8,
    }
}
