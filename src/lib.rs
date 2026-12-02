//! A candidate flat header representation for corgi values. A design spike: see `REPORT` in the
//! page this accompanies.
//!
//! - [`col`]: columns, the only reference-counted data, including lanes parcelled from one slab.
//! - [`heap`]: the arena of headers: read, build, share and release, take apart; routes and gather.
//! - [`term`]: values outside the arena, for storage: extract and import.
//! - [`kernels`]: the ops, one file per family.
//! - [`eval`]: programs of ops, and the evaluator that runs them.
//! - [`inspect`]: values as plain vectors and text, for tests and the harness.

pub mod col;
pub mod heap;
pub mod term;
pub mod kernels;
pub mod eval;
pub mod inspect;

#[cfg(test)]
mod tests;
