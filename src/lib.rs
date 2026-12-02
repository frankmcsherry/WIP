//! A candidate flat header representation for corgi values. A design spike: see `REPORT` in the
//! page this accompanies.
//!
//! - [`col`]: columns, the only reference-counted data, including lanes parcelled from one slab.
//! - [`heap`]: the arena of headers: read, build, share and release, take apart; routes and gather.
//! - [`term`]: values outside the arena, for storage: extract and import.
//! - [`kernels`]: the ops, one file per family.
//! - [`eval`]: programs of ops, and the evaluator that runs them.
//! - [`inspect`]: values as plain vectors and text, for tests and the harness.
//! - [`bridge`]: corgi graphs and values into the flat engine, for the harnesses (the one module
//!   that depends on corgi), and [`shadow`], which runs the flat engine beside corgi inside a host.

pub mod col;
pub mod heap;
pub mod term;
pub mod kernels;
pub mod eval;
pub mod inspect;
pub mod bridge;
pub mod shadow;
pub mod census;

#[cfg(test)]
mod tests;
