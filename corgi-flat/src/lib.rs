//! A candidate flat header representation for corgi values. A design spike: `README.md` says what
//! it is and how it measures, `DESIGN.md` the bounds its ordering ops meet.
//!
//! - [`col`]: columns, the only reference-counted data, including lanes parcelled from one slab;
//!   and the macros that match a column's storage once (`with_ints`, `with_int_slice`).
//! - [`heap`]: the arena of headers: read, build, share and release, take apart; routes and gather.
//! - [`term`]: values outside the arena, for storage: extract and import.
//! - [`kernels`]: the ops, one file per family.
//! - [`eval`]: programs of ops, and the evaluator that runs them.
//! - [`inspect`]: values as plain vectors and text, for tests and the harness.
//! - [`bridge`]: corgi graphs and values into the flat engine, for the harnesses (the one module
//!   that depends on corgi), and [`shadow`], which runs the flat engine beside corgi inside a host
//!   and counts the host's resident columns ([`shadow::census`]).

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
pub mod shadow;

#[cfg(test)]
mod tests;
