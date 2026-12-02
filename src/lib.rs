//! A candidate flat header representation for corgi values. A design spike: see `REPORT` in the
//! page this accompanies. Two modules:
//!
//! - [`col`]: columns, the only reference-counted data, including lanes parcelled from one slab.
//! - [`heap`]: the arena of headers, with build, share/release, take-apart, gather, extract and import.

pub mod col;
pub mod eval;
pub mod heap;

#[cfg(test)]
mod tests;
