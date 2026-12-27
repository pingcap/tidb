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

//! Walks over a plan tree that must not recurse: a plan's depth is the
//! user's, and Go's goroutine stacks grow where a Rust stack overflows.

/// A plan that owns its children (`LogicalPlan`, `PhysicalPlan`).
pub trait PlanTree: Sized {
    /// Go `Plan.Children()`.
    fn children(&self) -> &[Self];

    /// Takes the children out of this node.
    fn take_children(&mut self) -> Vec<Self>;

    /// Go `Plan.SetChildren()`.
    fn set_children(&mut self, children: Vec<Self>);

    /// This node without its children.
    #[must_use]
    fn clone_shallow(&self) -> Self;

    /// A deep copy of this subtree, built without recursion.
    ///
    /// The DERIVED [`Clone`] recurses through the child vector and overflows
    /// at the same order of depth as `Drop` — measurably around 2,000 levels
    /// in an unoptimised build. Use this whenever the depth is not known to
    /// be small.
    #[must_use]
    fn deep_clone(&self) -> Self {
        enum Step<'a, T> {
            Enter(&'a T),
            Exit(&'a T),
        }
        let mut work = vec![Step::Enter(self)];
        let mut done: Vec<Self> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                Step::Enter(node) => {
                    work.push(Step::Exit(node));
                    for child in node.children().iter().rev() {
                        work.push(Step::Enter(child));
                    }
                }
                Step::Exit(node) => {
                    let cloned_children = done.split_off(done.len() - node.children().len());
                    let mut copy = node.clone_shallow();
                    copy.set_children(cloned_children);
                    done.push(copy);
                }
            }
        }
        done.pop().unwrap_or_else(|| self.clone_shallow())
    }

    /// Visits every node in pre-order using an explicit stack.
    fn walk_preorder(&self, visitor: &mut impl FnMut(&Self)) {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            visitor(node);
            for child in node.children().iter().rev() {
                stack.push(child);
            }
        }
    }

    /// The number of nodes in this subtree, counted without recursion.
    #[must_use]
    fn plan_count(&self) -> usize {
        let mut count = 0;
        self.walk_preorder(&mut |_| count += 1);
        count
    }

    /// The longest root-to-leaf path length, counted without recursion.
    #[must_use]
    fn max_depth(&self) -> usize {
        let mut stack = vec![(self, 1_usize)];
        let mut deepest = 0;
        while let Some((node, depth)) = stack.pop() {
            deepest = deepest.max(depth);
            for child in node.children() {
                stack.push((child, depth + 1));
            }
        }
        deepest
    }

    /// Tears the subtree down iteratively.
    ///
    /// Rust's derived `Drop` glue recurses, and a chain deeper than roughly
    /// 20,000 overflows a 2 MiB stack. Callers holding a tree of untrusted
    /// depth should end its life here rather than by letting it fall out of
    /// scope. A manual `Drop` impl would fix this globally but would forbid
    /// moving a base out of a variant, which the by-value rule signatures
    /// depend on.
    fn dismantle(mut self) {
        let mut stack = Vec::new();
        loop {
            stack.append(&mut self.take_children());
            match stack.pop() {
                Some(next) => self = next,
                None => break,
            }
        }
    }
}
