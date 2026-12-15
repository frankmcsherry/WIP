//! The flat evaluator: corgi's values held as headers in an arena, with kernels written against
//! that representation. It runs corgi's compiled graphs, and types them as corgi does, by running
//! them on zero rows. `DESIGN.md` here says what the kernels must cost and how they meet it.
//!
//! - [`col`]: columns, the only reference-counted data, including lanes borrowed from a buffer;
//!   and the macros that match a column's storage once (`with_ints`, `with_int_slice`).
//! - [`heap`]: the arena of headers: read, build, share and release, take apart; routes and gather.
//! - [`kernels`]: the ops, one file per family.
//! - [`eval`]: programs of ops, and the evaluator that runs them.
//! - `inspect` provides plain vectors and text for tests.
//! - [`bridge`]: logical shapes and graph translation.

// `with_int_slice` compiles one loop per storage, reading each element through `i64::from`; for
// the `i64` storage that conversion is the identity, which is what the loop is written to allow.
#![allow(clippy::useless_conversion)]

pub mod col;
pub mod heap;
pub mod kernels;
pub mod eval;
#[cfg(test)]
mod inspect;
pub mod bridge;

#[cfg(test)]
mod tests;

use crate::{Graph, NumOp, Shape};

/// The output shape of `g` on input of shape `input`, by running it on zero rows.
pub(crate) fn shape(g: &Graph<NumOp>, input: &Shape) -> Result<Shape, String> {
    let p = g.program();
    let out = eval::Eval::default().shape_of(p, &bridge::flat_shape(input)).map_err(|e| e.0)?;
    Ok(bridge::corgi_shape(&out))
}
