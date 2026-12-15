//! Host kernels: an op whose `eval` is supplied from outside corgi, over whole columns.
//!
//! The one open variant in an otherwise closed vocabulary (`NumOp::Host`). A host kernel declares
//! its input and output shapes and maps `n` rows to `n` rows; a one-to-many kernel returns a
//! `List`. Corgi types it the way it types everything, by `eval` on zero rows: the evaluator
//! answers that from the declared output without calling the kernel, and checks the declared
//! shapes at every call, so a kernel never sees a column it did not declare.
//!
//! A kernel is written against `Value`: its batch readers (`view`, `fields`, `into_prod`,
//! `as_i64`, `as_f64`) and constructors (`Value::i64`, `Value::f64`, `prod`, `list`, `sum`).
//! The evaluator moves the input out of its arena into a `Value` before the call, and the
//! result back after.

use std::sync::Arc;

use crate::shape::Shape;
use crate::Value;

/// A kernel over columns. `eval` receives a value of shape `input()` with at least one row, and
/// must return a value of shape `output()` with the same number of rows. The input `Value` is the
/// kernel's own, so it may take it apart (`into_prod`) without a clone. Whether its columns share
/// buffers with other values is not promised.
///
/// The contract, which corgi relies on but cannot check:
/// - **Deterministic, no side effects.** The optimizer rewrites host nodes like any other op:
///   common-subexpression elimination merges calls of one kernel on one input, and dead-code
///   elimination drops unused calls.
/// - **Row-local.** Output row `i` depends only on input row `i`. Batches are split and joined
///   differently with worker count and inside `MapList`, so no row may see another.
/// - **Failure on data is a value** (a sum), not a panic. The evaluator checks the declared
///   output shape and the row count, and a mismatch is a broken contract: `eval_graph` panics on
///   it.
/// - **Declared shapes hold no empty `Prod`, at any depth.** A kernel with no arguments, or a
///   field with no payload, declares `Unit`. `Value::len` of a `Prod` is its first field's, so a
///   shape whose chain of first fields ends in an empty `Prod` has no rows. And the evaluator
///   reads an empty product back as `Unit`, so a kernel that declared one elsewhere would receive
///   a value of another shape. Such an input or output shape is a type error.
pub trait HostKernel: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn input(&self) -> &Shape;
    fn output(&self) -> &Shape;
    fn eval(&self, x: Value) -> Value;
}

/// A host kernel as an op. Equal only to itself (the same `Arc`), so common-subexpression
/// elimination merges two calls of one kernel and never two different kernels.
#[derive(Clone)]
pub struct HostOp(pub Arc<dyn HostKernel>);

impl PartialEq for HostOp {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}
impl Eq for HostOp {}
impl std::fmt::Debug for HostOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Host({})", self.0.name()) }
}
impl std::hash::Hash for HostOp {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.0.name().hash(h) }
}

/// A kernel's declared shapes' own errors, which hold whatever the input: an empty `Prod` anywhere.
pub(crate) fn check_declared(k: &dyn HostKernel) -> Result<(), String> {
    for (what, s) in [("input", k.input()), ("output", k.output())] {
        if has_empty_prod(s) {
            return Err(format!("{}: {what} shape {s} contains an empty product (use Unit)", k.name()));
        }
    }
    Ok(())
}

/// Whether `s` holds an empty `Prod` at any depth: one that carries no row count, or that the
/// evaluator would deliver as `Unit`.
fn has_empty_prod(s: &Shape) -> bool {
    match s {
        Shape::Prod(fs) => fs.is_empty() || fs.iter().any(has_empty_prod),
        Shape::Sum(fs) => fs.iter().any(has_empty_prod),
        Shape::List(e) => has_empty_prod(e),
        Shape::Int | Shape::Float | Shape::Unit => false,
    }
}

#[cfg(test)]
mod tests;
