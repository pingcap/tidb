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

//! Go `pkg/expression/scalar_function.go`'s `SubstituteSources`: the
//! arguments a function was built from, before constant refinement and
//! implicit casts adapted them to their types, and how to build it again from
//! arguments of other types. `ColumnSubstituteAllFromSource` builds a function
//! with a source again from it, so a masking policy that returns another type
//! than its column gets the type inference, casts and refinement of that type.
//!
//! Go's function holds `substituteSourceRef{owner, idx}`, copied to its
//! clones, and `Release` empties the owner so a finished plan keeps no
//! source. Here the function holds a weak reference to the owner: dropping
//! the owner, as the planner does when the statement is built, releases every
//! source, those of the clones included.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use tidb_goruntime::sync::Mutex;

use crate::expr_util::FunctionBuilder;
use crate::expression::Expression;
use crate::scalar_function::ScalarFunction;
use crate::EvalError;

/// Go `substituteSource.build`: builds the function again from `args`, with
/// only the context it is given.
pub type SourceBuild =
    Arc<dyn Fn(&dyn FunctionBuilder, Vec<Expression>) -> Result<Expression, EvalError> + Send + Sync>;

/// Go `deferredError`: an error of building a function for its original
/// arguments, which does not apply once it is built again from others.
#[derive(Debug)]
pub struct DeferredError {
    err: EvalError,
    rebuilt: AtomicBool,
}

/// Go `substituteSource`.
#[derive(Clone)]
pub struct SubstituteSource {
    /// Go `args`: copies of the arguments, constants cloned.
    pub args: Vec<Expression>,
    /// Go `build`.
    pub build: SourceBuild,
    deferred: Option<Arc<DeferredError>>,
}

impl SubstituteSource {
    /// Marks the deferred error, if any, as not applying: the function was
    /// built again for other arguments.
    pub fn mark_rebuilt(&self) {
        if let Some(deferred) = &self.deferred {
            deferred.rebuilt.store(true, Ordering::Release);
        }
    }

    /// Go `substituteSource.matches`: the source still describes `sf` when
    /// both depend on the same columns. They differ when the arguments of
    /// `sf` were replaced in place without its source, or when folding
    /// removed a column from `sf`.
    #[must_use]
    pub fn matches(&self, sf: &ScalarFunction) -> bool {
        let built: std::collections::HashSet<i64> = crate::simple_expr::extract_columns(
            &Expression::ScalarFunction(sf.clone().into()),
        )
        .iter()
        .map(|col| col.unique_id)
        .collect();
        let mut recorded = std::collections::HashSet::with_capacity(built.len());
        for col in self.args.iter().flat_map(crate::simple_expr::extract_columns) {
            if !built.contains(&col.unique_id) {
                return false;
            }
            recorded.insert(col.unique_id);
        }
        recorded.len() == built.len()
    }
}

impl std::fmt::Debug for SubstituteSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubstituteSource")
            .field("args", &self.args)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Owner {
    entries: Mutex<Vec<SubstituteSource>>,
    /// Go `deferred`: the errors recorded by `Defer`, by their key.
    deferred: Mutex<HashMap<u64, Arc<DeferredError>>>,
}

/// Go `SubstituteSources`: owns the sources recorded for the functions of one
/// statement while it is planned.
#[derive(Clone, Default)]
pub struct SubstituteSources(Arc<Owner>);

impl std::fmt::Debug for SubstituteSources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubstituteSources").finish_non_exhaustive()
    }
}

/// Go `substituteSourceRef`: the source of a function in its owner, copied to
/// the clones of the function.
#[derive(Clone)]
pub struct SubstituteSourceRef {
    owner: Weak<Owner>,
    idx: usize,
}

impl std::fmt::Debug for SubstituteSourceRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubstituteSourceRef").field("idx", &self.idx).finish_non_exhaustive()
    }
}

impl SubstituteSourceRef {
    /// Go `substituteSourceRef.get`: `None` once the owner is released.
    #[must_use]
    pub fn get(&self) -> Option<SubstituteSource> {
        let owner = self.owner.upgrade()?;
        let entries = owner.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.get(self.idx).cloned()
    }

    fn owned_by(&self, sources: &SubstituteSources) -> bool {
        std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(&sources.0))
    }
}

impl SubstituteSources {
    fn set_entry(&self, sf: &mut ScalarFunction, source: SubstituteSource) {
        let mut entries = self.0.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.push(source);
        sf.set_substitute_source(Some(SubstituteSourceRef {
            owner: Arc::downgrade(&self.0),
            idx: entries.len() - 1,
        }));
    }

    /// Go `SubstituteSources.Set`: makes `ColumnSubstituteAllFromSource` build
    /// `sf` again from `args` instead of substituting into its current
    /// arguments. `args` must hold copies taken with [`clone_constants`]
    /// before `sf` was built.
    pub fn set(&self, sf: &mut ScalarFunction, args: Vec<Expression>, build: SourceBuild) {
        self.set_entry(
            sf,
            SubstituteSource {
                args,
                build,
                deferred: None,
            },
        );
    }

    /// Go `SubstituteSources.Defer`: records `err`, which the arguments `sf`
    /// was built from raise, instead of returning it at once. The functions
    /// built from one part of a statement share `key`. It reports whether `sf`
    /// has a source, without which the error cannot be deferred.
    pub fn defer_error(&self, sf: &mut ScalarFunction, key: u64, err: EvalError) -> bool {
        let Some(source_ref) = sf.substitute_source_ref().filter(|r| r.owned_by(self)) else {
            return false;
        };
        let deferred = Arc::clone(
            self.0
                .deferred
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(key)
                .or_insert_with(|| {
                    Arc::new(DeferredError {
                        err,
                        rebuilt: AtomicBool::new(false),
                    })
                }),
        );
        let mut entries = self.0.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match entries.get_mut(source_ref.idx) {
            Some(entry) => {
                entry.deferred = Some(deferred);
                true
            }
            None => false,
        }
    }

    /// Go `SubstituteSources.PendingError`: the first deferred error of a
    /// function that was not built again from its source.
    #[must_use]
    pub fn pending_error(&self) -> Option<EvalError> {
        let entries = self.0.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.iter().find_map(|entry| {
            entry
                .deferred
                .as_ref()
                .filter(|deferred| !deferred.rebuilt.load(Ordering::Acquire))
                .map(|deferred| deferred.err.clone())
        })
    }

    /// Go `SubstituteSources.Wrap`: the function built from the source of `sf`
    /// goes through `wrap`, which returns the expression to use instead. It
    /// reports whether `sf` has a source.
    pub fn wrap(
        &self,
        sf: &mut ScalarFunction,
        wrap: Arc<dyn Fn(&dyn FunctionBuilder, Expression) -> Result<Expression, EvalError> + Send + Sync>,
    ) -> bool {
        let Some(source) = sf
            .substitute_source_ref()
            .filter(|r| r.owned_by(self))
            .and_then(|r| r.get())
        else {
            return false;
        };
        let build = source.build;
        self.set_entry(
            sf,
            SubstituteSource {
                args: source.args,
                deferred: source.deferred,
                build: Arc::new(move |ctx: &dyn FunctionBuilder, args| {
                    let built = build(ctx, args)?;
                    wrap(ctx, built)
                }),
            },
        );
        true
    }
}

impl ScalarFunction {
    /// Go `ScalarFunction.transformSubstituteSource`: applies `transform` to
    /// the arguments recorded as the source of this function. The recorded
    /// source is shared with the clones, so the function gets a new one when
    /// an argument changes. Replacing sub-expressions of a built expression in
    /// place (WITH ROLLUP's grouping columns) keeps its source in step.
    pub fn transform_substitute_source(&mut self, mut transform: impl FnMut(Expression) -> Expression) {
        let Some(source_ref) = self.substitute_source_ref() else {
            return;
        };
        let (Some(owner), Some(source)) = (source_ref.owner.upgrade(), source_ref.get()) else {
            return;
        };
        let mut changed = false;
        let args = source
            .args
            .iter()
            .map(|arg| {
                let new_arg = transform(arg.clone());
                changed |= !new_arg.equal(arg);
                new_arg
            })
            .collect();
        if changed {
            SubstituteSources(owner).set_entry(
                self,
                SubstituteSource {
                    args,
                    build: source.build,
                    deferred: source.deferred,
                },
            );
        }
    }
}

/// Go `CloneConstants`: copies `args`, cloning the constants among them.
#[must_use]
pub fn clone_constants(args: &[Expression]) -> Vec<Expression> {
    args.to_vec()
}
