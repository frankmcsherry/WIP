//! Kernels, one file per family, grouped by what they read (see the inventory page). Each file
//! but `bodies` opens with its ops as programs name them, and the method that applies one; the
//! body ops are the evaluator's own (`eval::Op`), since they run programs.
//!
//! Kernels depend on the arena ([`crate::heap`]) and not the reverse. Across families, only `order`
//! uses another's code: `wise`'s structural comparison, for `adjacent`, and `rows`'s monoids, for
//! `scatter`.
//!
//! - [`shape`]: headers and row ends only.
//! - [`moves`]: moving rows.
//! - [`wise`]: element by element, and structural comparison.
//! - [`rows`]: per list row.
//! - [`order`]: sorting, runs, search, the content hash, keyed reductions (`scatter`).
//! - [`bodies`]: running a program body: map, match, and the round engine for fold.

pub mod shape;
pub mod moves;
pub mod wise;
pub mod rows;
pub mod order;
pub mod bodies;
