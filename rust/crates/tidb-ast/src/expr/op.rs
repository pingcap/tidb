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
// See the License for the specific language governing permissions and
// limitations under the License.

//! The small operand-selector enums of expressions; the operators themselves
//! are [`crate::Op`], Go `opcode.Op`.

/// [`Expr::WeightString`]'s own `AS` clause type — `CHARACTER` is a real
/// synonym for `CHAR`, collapsed to [`WeightStringType::Char`] at parse
/// time (see [`Expr::WeightString`]'s own doc).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WeightStringType {
    /// `CHAR` (or its `CHARACTER` synonym).
    Char,
    /// `BINARY`.
    Binary,
}

/// [`Expr::Trim`]'s own direction keyword.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimDirection {
    /// `BOTH`.
    Both,
    /// `LEADING`.
    Leading,
    /// `TRAILING`.
    Trailing,
}

/// The right-hand side of an `IS` predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsTarget {
    /// `IS NULL`.
    Null,
    /// `IS TRUE`.
    True,
    /// `IS FALSE`.
    False,
    /// `IS UNKNOWN`.
    Unknown,
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(leaf WeightStringType);
crate::visitable!(leaf TrimDirection);
crate::visitable!(leaf IsTarget);
// END GENERATED AST VISITOR IMPLEMENTATIONS
