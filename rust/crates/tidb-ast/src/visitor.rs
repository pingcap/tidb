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

//! Package-wide mutable AST traversal transcreated from Go's `Node.Accept`.

use std::any::Any;

/// Receives every AST node in pre-order and post-order.
///
/// `enter` may mutate or replace the concrete value through [`Any`]. Returning
/// `true` skips its children but still calls `leave`, matching Go's visitor
/// contract. Returning `false` from `leave` stops the complete traversal.
pub trait Visitor {
    /// Called before a node's children. Return `true` to skip the children.
    fn enter(&mut self, node: &mut dyn Any) -> bool;

    /// Called after the children, or immediately after a skipped `enter`.
    /// Return `false` to stop traversal.
    fn leave(&mut self, node: &mut dyn Any) -> bool;
}

/// [`Visitor`] over a shared tree: Go's read-only `ast.Visitor` uses, which
/// inspect a statement without copying it.
pub trait VisitorRef {
    /// Called before a node's children. Return `true` to skip the children.
    fn enter(&mut self, node: &dyn Any) -> bool;

    /// Called after the children, or immediately after a skipped `enter`.
    /// Return `false` to stop traversal.
    fn leave(&mut self, node: &dyn Any) -> bool;
}

/// Whether `found` holds for an expression anywhere in `node`; the walk ends
/// at the first one.
pub fn any_expr(node: &impl Visitable, mut found: impl FnMut(&crate::Expr) -> bool) -> bool {
    any_node(node, |node| node.downcast_ref().is_some_and(&mut found))
}

/// Whether `found` holds for `node` or a node anywhere under it; the walk ends
/// at the first one.
pub fn any_node(node: &impl Visitable, found: impl FnMut(&dyn Any) -> bool) -> bool {
    struct Finder<F> {
        matches: F,
        found: bool,
    }
    impl<F: FnMut(&dyn Any) -> bool> VisitorRef for Finder<F> {
        fn enter(&mut self, node: &dyn Any) -> bool {
            self.found = self.found || (self.matches)(node);
            self.found
        }
        fn leave(&mut self, _node: &dyn Any) -> bool {
            !self.found
        }
    }
    let mut finder = Finder { matches: found, found: false };
    node.accept_ref(&mut finder);
    finder.found
}

/// A node whose complete mutable child graph can accept a [`Visitor`].
pub trait Visitable: Any {
    /// Traverses this node and returns `false` when the visitor stops early.
    fn accept<V: Visitor>(&mut self, visitor: &mut V) -> bool;

    /// [`Self::accept`] for a [`VisitorRef`], over the tree in place.
    fn accept_ref<V: VisitorRef>(&self, visitor: &mut V) -> bool;
}

/// Writes a node's two walks from what the node holds: `name: _` (`_` in a
/// tuple) holds no node, everything else is a child, visited in the order
/// given. Every field is named, so that a new one is not forgotten.
///
/// `struct` and `enum` are nodes of Go's, `leaf` one without children. A
/// `part` is no node itself: its children are its owner's.
macro_rules! visitable {
    (leaf $($node:ty),+) => {
        $($crate::visitor::visitable!(@impl node $node, leaf);)+
    };
    (part $node:ident $fields:tt) => {
        $crate::visitor::visitable!(@impl part $node, struct $fields);
    };
    ($shape:ident $node:ident $held:tt) => {
        $crate::visitor::visitable!(@impl node $node, $shape $held);
    };
    (@impl $role:ident $node:ty, $($shape:tt)+) => {
        impl $crate::Visitable for $node {
            fn accept<V: $crate::Visitor>(&mut self, visitor: &mut V) -> bool {
                $crate::visitor::visitable!(@$role self visitor {
                    $crate::visitor::visitable!(@children accept self visitor $($shape)+);
                })
            }

            fn accept_ref<V: $crate::VisitorRef>(&self, visitor: &mut V) -> bool {
                $crate::visitor::visitable!(@$role self visitor {
                    $crate::visitor::visitable!(@children accept_ref self visitor $($shape)+);
                })
            }
        }
    };
    (@node $self:tt $visitor:ident $children:block) => {{
        if $visitor.enter($self) {
            return $visitor.leave($self);
        }
        $children
        $visitor.leave($self)
    }};
    (@part $self:tt $visitor:ident $children:block) => {{
        $children
        true
    }};
    (@children $accept:ident $self:tt $visitor:ident leaf) => {};
    (@children $accept:ident $self:tt $visitor:ident struct $fields:tt) => {
        let Self $fields = $self;
        $crate::visitor::visitable!(@fields $accept $visitor $fields);
    };
    (@children $accept:ident $self:tt $visitor:ident enum {
        $($variant:ident $(($($tuple:tt)*))? $({$($named:tt)*})?),* $(,)?
    }) => {
        match $self {$(
            Self::$variant $(($($tuple)*))? $({$($named)*})? => {
                $($crate::visitor::visitable!(@fields $accept $visitor ($($tuple)*));)?
                $($crate::visitor::visitable!(@fields $accept $visitor ($($named)*));)?
            }
        )*}
    };
    (@fields $accept:ident $visitor:ident {$($fields:tt)*}) => {
        $crate::visitor::visitable!(@fields $accept $visitor ($($fields)*));
    };
    (@fields $accept:ident $visitor:ident ($(..)?)) => {};
    (@fields $accept:ident $visitor:ident ($($name:ident:)? _ $(, $($rest:tt)*)?)) => {
        $crate::visitor::visitable!(@fields $accept $visitor ($($($rest)*)?));
    };
    (@fields $accept:ident $visitor:ident ($child:ident $(, $($rest:tt)*)?)) => {
        if !$crate::Visitable::$accept($child, $visitor) {
            return false;
        }
        $crate::visitor::visitable!(@fields $accept $visitor ($($($rest)*)?));
    };
}
pub(crate) use visitable;

impl<T: Visitable> Visitable for Box<T> {
    fn accept<V: Visitor>(&mut self, visitor: &mut V) -> bool {
        self.as_mut().accept(visitor)
    }

    fn accept_ref<V: VisitorRef>(&self, visitor: &mut V) -> bool {
        self.as_ref().accept_ref(visitor)
    }
}

macro_rules! lists_of_nodes {
    ($([$($of:tt)*] $list:ty),+) => {$(
        impl<$($of)*> Visitable for $list {
            fn accept<V: Visitor>(&mut self, visitor: &mut V) -> bool {
                self.iter_mut().all(|node| node.accept(visitor))
            }

            fn accept_ref<V: VisitorRef>(&self, visitor: &mut V) -> bool {
                self.iter().all(|node| node.accept_ref(visitor))
            }
        }
    )+};
}
lists_of_nodes!(
    [T: Visitable] Option<T>,
    [T: Visitable] Vec<T>,
    [T: Visitable + Clone] crate::HintList<T>,
    [] crate::SelectFieldList
);

impl<A: Visitable, B: Visitable> Visitable for (A, B) {
    fn accept<V: Visitor>(&mut self, visitor: &mut V) -> bool {
        self.0.accept(visitor) && self.1.accept(visitor)
    }

    fn accept_ref<V: VisitorRef>(&self, visitor: &mut V) -> bool {
        self.0.accept_ref(visitor) && self.1.accept_ref(visitor)
    }
}

/// What a pair holds beside a node: the name of a window, a length.
macro_rules! no_node {
    ($($held:ty),+) => {$(
        impl Visitable for $held {
            fn accept<V: Visitor>(&mut self, _: &mut V) -> bool {
                true
            }

            fn accept_ref<V: VisitorRef>(&self, _: &mut V) -> bool {
                true
            }
        }
    )+};
}
no_node!(String, u64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Expr, ProcedureStatement};

    #[derive(Default)]
    struct ExprCounter {
        entered: usize,
        left: usize,
    }

    impl Visitor for ExprCounter {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if node.is::<Expr>() {
                self.entered += 1;
            }
            false
        }

        fn leave(&mut self, node: &mut dyn Any) -> bool {
            if node.is::<Expr>() {
                self.left += 1;
            }
            true
        }
    }

    fn expression_tree() -> Expr {
        Expr::Case {
            value: Some(Box::new(Expr::Int("0".into()))),
            when_clauses: vec![(
                Expr::Int("1".into()),
                Expr::Binary(
                    crate::BinaryOp::Plus,
                    Box::new(Expr::Int("2".into())),
                    Box::new(Expr::Int("3".into())),
                ),
            )],
            else_clause: Some(Box::new(Expr::Int("4".into()))),
        }
    }

    /// Transcreates the expression/function visitor coverage assertions from
    /// `expressions_test.go` and `functions_test.go`.
    #[test]
    fn expression_children_receive_balanced_enter_and_leave_calls() {
        let mut expression = expression_tree();
        let mut visitor = ExprCounter::default();
        assert!(expression.accept(&mut visitor));
        assert_eq!(visitor.entered, 7);
        assert_eq!(visitor.left, 7);
    }

    struct SkipCase {
        entered: usize,
        left: usize,
    }

    impl Visitor for SkipCase {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if let Some(expression) = node.downcast_mut::<Expr>() {
                self.entered += 1;
                return matches!(expression, Expr::Case { .. });
            }
            false
        }

        fn leave(&mut self, node: &mut dyn Any) -> bool {
            if node.is::<Expr>() {
                self.left += 1;
            }
            true
        }
    }

    /// Go calls `Leave` even when `Enter` skips a node's children.
    #[test]
    fn skip_children_still_leaves_the_node() {
        let mut expression = expression_tree();
        let mut visitor = SkipCase {
            entered: 0,
            left: 0,
        };
        assert!(expression.accept(&mut visitor));
        assert_eq!((visitor.entered, visitor.left), (1, 1));
    }

    struct ReplaceInteger;

    impl Visitor for ReplaceInteger {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if let Some(expression @ Expr::Int(_)) = node.downcast_mut::<Expr>() {
                *expression = Expr::String("replaced".to_string());
            }
            false
        }

        fn leave(&mut self, _node: &mut dyn Any) -> bool {
            true
        }
    }

    /// Rust replaces expression variants in place, preserving Go's allowance
    /// for `Leave`/`Enter` to return a different concrete expression type.
    #[test]
    fn visitor_can_replace_expression_variants() {
        let mut expression = Expr::Row(vec![Expr::Int("1".into())]);
        assert!(expression.accept(&mut ReplaceInteger));
        assert_eq!(expression.restore(), "ROW(_UTF8MB4'replaced')");
    }

    /// Transcreates the stored-procedure visitor coverage: expressions nested
    /// below procedure control-flow nodes participate in the same traversal.
    #[test]
    fn procedure_control_flow_reaches_nested_expressions() {
        let mut statement = ProcedureStatement::While {
            condition: Expr::Binary(
                crate::BinaryOp::Lt,
                Box::new(Expr::Column(crate::name_path(["id"]))),
                Box::new(Expr::Int("10".into())),
            ),
            body: Vec::new(),
        };
        let mut visitor = ExprCounter::default();
        assert!(statement.accept(&mut visitor));
        assert_eq!((visitor.entered, visitor.left), (3, 3));
    }

    struct StopAtFirstInteger {
        left_expressions: usize,
    }

    impl Visitor for StopAtFirstInteger {
        fn enter(&mut self, _node: &mut dyn Any) -> bool {
            false
        }

        fn leave(&mut self, node: &mut dyn Any) -> bool {
            if let Some(Expr::Int(_)) = node.downcast_mut::<Expr>() {
                return false;
            }
            if node.is::<Expr>() {
                self.left_expressions += 1;
            }
            true
        }
    }

    /// A false `Leave` result stops siblings and suppresses parent `Leave`,
    /// matching Go's `ok == false` propagation.
    #[test]
    fn false_leave_stops_the_complete_traversal() {
        let mut expression =
            Expr::Row(vec![Expr::Int("1".into()), Expr::Int("2".into())]);
        let mut visitor = StopAtFirstInteger {
            left_expressions: 0,
        };
        assert!(!expression.accept(&mut visitor));
        assert_eq!(visitor.left_expressions, 0);
    }
}

visitable!(leaf tidb_parser_opcode::Op);
