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

//! Unary/binary operators and the small operand-selector enums they read,
//! mirroring Go's operator handling in `pkg/parser/ast/expressions.go` over
//! `pkg/parser/opcode`.

use super::*;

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

/// A prefix unary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /// Unary plus `+`.
    Plus,
    /// Unary minus `-`.
    Minus,
    /// Bitwise NOT `~`.
    BitNeg,
    /// Logical NOT via `!`.
    Not,
    /// Logical NOT via the `NOT` keyword.
    NotKeyword,
}

impl UnaryOp {
    /// Returns the single source opcode authority for this typed AST subset.
    pub const fn opcode(self) -> Op {
        match self {
            UnaryOp::Plus => Op::Plus,
            UnaryOp::Minus => Op::Minus,
            UnaryOp::BitNeg => Op::BitNeg,
            UnaryOp::Not => Op::NotSymbol,
            UnaryOp::NotKeyword => Op::NotKeyword,
        }
    }

    /// Returns the canonical AST restore spelling for this unary adapter.
    pub fn canonical_literal(self) -> &'static str {
        self.opcode().literal()
    }

    pub(crate) fn restore(self) -> &'static str {
        self.canonical_literal()
    }
}

/// An infix binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    /// `+`.
    Plus,
    /// `-`.
    Minus,
    /// `*`.
    Mul,
    /// `/`.
    Div,
    /// `%` / `MOD`.
    Mod,
    /// `DIV` (integer division).
    IntDiv,
    /// `|`.
    BitOr,
    /// `&`.
    BitAnd,
    /// `^`.
    BitXor,
    /// `<<`.
    LeftShift,
    /// `>>`.
    RightShift,
    /// `=`.
    Eq,
    /// `<=>`.
    NullEq,
    /// `>=`.
    Ge,
    /// `>`.
    Gt,
    /// `<=`.
    Le,
    /// `<`.
    Lt,
    /// `!=` / `<>`.
    Ne,
    /// `AND` / `&&`.
    LogicAnd,
    /// `OR` / `||`.
    LogicOr,
    /// `XOR`.
    LogicXor,
}

impl BinaryOp {
    /// Returns the single source opcode authority for this typed AST subset.
    pub const fn opcode(self) -> Op {
        match self {
            BinaryOp::Plus => Op::Plus,
            BinaryOp::Minus => Op::Minus,
            BinaryOp::Mul => Op::Mul,
            BinaryOp::Div => Op::Div,
            BinaryOp::Mod => Op::Mod,
            BinaryOp::IntDiv => Op::IntDiv,
            BinaryOp::BitOr => Op::BitOr,
            BinaryOp::BitAnd => Op::BitAnd,
            BinaryOp::BitXor => Op::BitXor,
            BinaryOp::LeftShift => Op::LeftShift,
            BinaryOp::RightShift => Op::RightShift,
            BinaryOp::Eq => Op::Eq,
            BinaryOp::NullEq => Op::NullEq,
            BinaryOp::Ge => Op::Ge,
            BinaryOp::Gt => Op::Gt,
            BinaryOp::Le => Op::Le,
            BinaryOp::Lt => Op::Lt,
            BinaryOp::Ne => Op::Ne,
            BinaryOp::LogicAnd => Op::LogicAnd,
            BinaryOp::LogicOr => Op::LogicOr,
            BinaryOp::LogicXor => Op::LogicXor,
        }
    }

    /// The restore text, including surrounding spaces for keyword operators.
    pub(crate) fn restore(self) -> &'static str {
        match self.opcode() {
            Op::IntDiv => " DIV ",
            Op::LogicAnd => " AND ",
            Op::LogicOr => " OR ",
            Op::LogicXor => " XOR ",
            op => op.literal(),
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(leaf WeightStringType);
crate::visitable!(leaf TrimDirection);
crate::visitable!(leaf IsTarget);
crate::visitable!(leaf UnaryOp);
crate::visitable!(leaf BinaryOp);
// END GENERATED AST VISITOR IMPLEMENTATIONS
