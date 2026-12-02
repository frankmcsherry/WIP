//! Kernels, one file per family, grouped by what they read (see the inventory page). Each file
//! opens with its ops as programs name them, and the method that applies one.
//!
//! - [`shape`]: headers and row ends only.
//! - [`gather`]: moving rows.
//! - [`wise`]: element by element, and structural comparison.
//! - [`rows`]: per list row.
//! - [`order`]: sorting, runs, search, the content hash.
//! - [`bodies`]: running a program body: map, match, and the round engine for fold.

pub mod shape;
pub mod gather;
pub mod wise;
pub mod rows;
pub mod order;
pub mod bodies;
mod foldhash;
