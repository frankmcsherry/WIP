//! Kernels, grouped by what they read (see the inventory page):
//! element-wise on leaves ([`wise`]); structure and movement ([`shape`]); per list row ([`rows`]).

pub mod wise;
pub mod shape;
pub mod rows;
