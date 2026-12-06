//! The flat evaluator: corgi's values held as headers in an arena, with kernels written against
//! that representation. It runs corgi's compiled graphs, and types them as corgi does, by running
//! them on zero rows. `DESIGN.md` here says what the kernels must cost and how they meet it.
//!
//! - [`col`]: columns, the only reference-counted data, including lanes borrowed from a buffer;
//!   and the macros that match a column's storage once (`with_ints`, `with_int_slice`).
//! - [`heap`]: the arena of headers: read, build, share and release, take apart; routes and gather.
//! - [`term`]: values outside the arena, for storage: extract and import.
//! - [`kernels`]: the ops, one file per family.
//! - [`eval`]: programs of ops, and the evaluator that runs them.
//! - [`inspect`]: values as plain vectors and text, for tests and the harness.
//! - [`bridge`]: corgi graphs and values into the flat engine, and flat values back as corgi
//!   values.

// `with_int_slice` compiles one loop per storage, reading each element through `i64::from`; for
// the `i64` storage that conversion is the identity, which is what the loop is written to allow.
#![allow(clippy::useless_conversion)]

pub mod col;
pub mod heap;
pub mod term;
pub mod kernels;
pub mod eval;
pub mod inspect;
pub mod bridge;

#[cfg(test)]
mod tests;
