//! Kernels, one file per family, grouped by what they read (see the inventory page). Each file
//! but `bodies` opens with its ops as programs name them, and the method that applies one; the
//! body ops are the evaluator's own (`eval::Op`), since they run programs.
//!
//! Kernels depend on the arena ([`crate::flat::heap`]) and not the reverse. Across families, only `order`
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

// ---- choices per row without a branch (DESIGN.md, "No branch on the data") --------------------
// Each writes every candidate and advances its count only past the ones kept, so a random choice
// costs no mispredictions.

/// The values `i` in `0 .. n` for which `keep(i)`, in order.
pub(crate) fn where_kept(n: usize, keep: impl Fn(usize) -> bool) -> Vec<usize> {
    let mut out = vec![0usize; n];
    let mut k = 0;
    for i in 0..n { out[k] = i; k += keep(i) as usize; }
    out.truncate(k);
    out
}

/// The items of `xs` for which `keep`, in order.
pub(crate) fn kept<T: Copy>(xs: &[T], keep: impl Fn(&T) -> bool) -> Vec<T> {
    let mut out = xs.to_vec();
    let mut k = 0;
    for &x in xs { out[k] = x; k += keep(&x) as usize; }
    out.truncate(k);
    out
}

/// `xs` split by `go`, each part in order: those for which it holds, and the others.
pub(crate) fn parted<T: Copy>(xs: &[T], go: impl Fn(&T) -> bool) -> (Vec<T>, Vec<T>) {
    let (mut yes, mut no) = (xs.to_vec(), xs.to_vec());
    let (mut i, mut j) = (0, 0);
    for &x in xs {
        let g = go(&x);
        yes[i] = x;
        no[j] = x;
        i += g as usize;
        j += !g as usize;
    }
    yes.truncate(i);
    no.truncate(j);
    (yes, no)
}
pub mod wise;
pub mod rows;
pub mod order;
pub mod bodies;
