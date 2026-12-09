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

/// `0 .. n` grouped by `lane(i)`, in order within each lane: corgi's one way to group positions
/// by a small key (a source, a tag, a lane). A `lane(i)` of `lanes` drops `i`, so a caller that
/// keeps only some positions says so without a branch.
///
/// A counting sort: one pass counts and one places, so the cost is `n + lanes` whatever the lanes
/// hold. Each pass walks four quarters of `0 .. n` side by side, each with its own counts: a count
/// waits on the last one of its lane, so one walk would place one position per wait.
pub(crate) fn by_lane(n: usize, lanes: usize, lane: impl Fn(usize) -> usize) -> Grouped {
    const P: usize = 4;
    let (w, q) = (lanes + 1, n / P);
    // Quarter `p` is `p * q .. (p + 1) * q`, and the last one also takes the `n % P` past them.
    let mut at = vec![0usize; P * w];
    for j in 0..q { for p in 0..P { at[p * w + lane(p * q + j)] += 1; } }
    for i in P * q..n { at[(P - 1) * w + lane(i)] += 1; }
    // Each quarter's first place in each lane: lanes in order, and quarters in order within a lane.
    let mut starts = vec![0usize; w + 1];
    for l in 0..w {
        starts[l + 1] = starts[l];
        for p in 0..P { let c = at[p * w + l]; at[p * w + l] = starts[l + 1]; starts[l + 1] += c; }
    }
    let (mut order, mut rank) = (vec![0usize; n], vec![0i64; n]);
    let mut place = |p: usize, i: usize| {
        let l = lane(i);
        let s = &mut at[p * w + l];
        (order[*s], rank[i]) = (i, (*s - starts[l]) as i64);
        *s += 1;
    };
    for j in 0..q { for p in 0..P { place(p, p * q + j); } }
    for i in P * q..n { place(P - 1, i); }
    order.truncate(starts[lanes]);
    starts.truncate(lanes + 1);
    Grouped { order, starts, rank }
}

/// Positions grouped by lane, as [`by_lane`] makes them: lane `l` is `order[starts[l] .. starts[l + 1]]`,
/// and `rank[i]` is position `i`'s place within its lane (meaningless for a dropped one).
pub(crate) struct Grouped { pub order: Vec<usize>, pub starts: Vec<usize>, pub rank: Vec<i64> }

impl Grouped {
    /// The positions in lane `l`, in order.
    pub fn lane(&self, l: usize) -> &[usize] { &self.order[self.starts[l]..self.starts[l + 1]] }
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
