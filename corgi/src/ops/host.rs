//! Host kernels: an op whose `eval` is supplied from outside corgi, over whole columns.
//!
//! The one open variant in an otherwise closed vocabulary (`NumOp::Host`). A host kernel declares
//! its input and output shapes and maps `n` rows to `n` rows; a one-to-many kernel returns a
//! `List`. Corgi types it the way it types everything, by `eval` on zero rows: the evaluator
//! answers that from the declared output without calling the kernel, and checks the declared
//! shapes at every call, so a kernel never sees a column it did not declare.
//!
//! A kernel is written against the flat evaluator's arena (`Heap::ints`, `floats`, `field`,
//! `unpair`, `elems`, `ends`, and the builders `leaf`, `prod`, `list`, `sum`), not against
//! `Value`.

use std::sync::Arc;

use crate::flat::heap::{Heap, V};
use crate::shape::{one_field_of, shape_of_value, ONE_FIELD};
use crate::shape::Shape;
use crate::value::Value;

/// A kernel over columns. `eval` receives a value of shape `input()` with at least one row, its
/// routes resolved at every depth so that its columns read as plain slices, and must return a
/// value of shape `output()` with the same number of rows.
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
/// - **Shapes must carry their row count.** `Value::len` of a `Prod` is its first field's, so a
///   shape whose chain of first fields ends in an empty `Prod` has no rows. Such an input or
///   output shape is a type error; a kernel with no arguments declares `Unit`.
pub trait HostKernel: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn input(&self) -> &Shape;
    fn output(&self) -> &Shape;
    fn eval(&self, h: &mut Heap<'_>, x: V) -> V;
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

impl HostOp {
    pub fn eval(&self, input: Value) -> Result<Value, String> {
        let k = &self.0;
        // Checked before the zero-row return, so typing (`shape_of`) reports it.
        check_declared(&**k)?;
        let got = shape_of_value(&input);
        if &got != k.input() {
            let note = if one_field_of(&got, k.input()) { ONE_FIELD } else { "" };
            return Err(format!("{}: expected input {}, got {}{note}", k.name(), k.input(), got));
        }
        let n = input.len();
        if n == 0 {
            return Ok(Value::empty(k.output()));
        }
        // The reference evaluator holds `Value`s; the kernel runs in an arena over them.
        let mut h = Heap::new();
        let x = crate::flat::bridge::view(&mut h, &input);
        h.flat_all(&x);
        let out = k.eval(&mut h, x);
        let shape = crate::flat::bridge::corgi_shape(&h.shape(&out));
        if &shape != k.output() {
            return Err(format!("{}: declared output {}, returned {}", k.name(), k.output(), shape));
        }
        if h.rows(&out) != n {
            return Err(format!("{}: {} rows in, {} rows out", k.name(), n, h.rows(&out)));
        }
        Ok(crate::flat::bridge::to_corgi(&mut h, &out))
    }

}

/// A kernel's declared shapes' own errors, which hold whatever the input: shapes with no row count.
pub(crate) fn check_declared(k: &dyn HostKernel) -> Result<(), String> {
    for (what, s) in [("input", k.input()), ("output", k.output())] {
        if !counts_rows(s) {
            return Err(format!("{}: {what} shape {s} has no column that counts its rows (use Unit)", k.name()));
        }
    }
    Ok(())
}

/// Whether a value of shape `s` knows its row count: follow first fields (as `Value::len` does)
/// down to a column that carries its own length.
fn counts_rows(s: &Shape) -> bool {
    match s {
        Shape::Prod(fs) => fs.first().is_some_and(counts_rows),
        Shape::Int | Shape::Float | Shape::List(_) | Shape::Sum(_) | Shape::Unit | Shape::Ref(_) => true,
    }
}

#[cfg(test)]
mod tests;
