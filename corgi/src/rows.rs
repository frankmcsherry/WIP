//! Structural operations on rows of values.
//!
//! Each operation borrows its inputs' columns in one heap, writing only headers.
//! Only operations that return a column publish a new root.

use crate::{Heap, Lens, Run, ValidatedValue};
use crate::rest::{publish, Root};

/// Stable structural order within each segment, and the starts of equal runs in that order.
/// The permutation maps sorted positions to input rows.
/// Each nonempty segment starts a new run, even across a tie.
/// Pass nondecreasing exclusive ends finishing at `v.len()`, or an empty slice for one segment.
pub fn sort_rows(v: &ValidatedValue, ends: &[i64]) -> (Vec<usize>, Vec<bool>) {
    let mut h = Heap::new();
    let x = v.import(&mut h);
    h.sort_segments(&x, ends)
}

/// Exclusive ends of the maximal runs of equal neighbouring rows in `keys` (sorted, or grouped so
/// that equal rows are adjacent): the last is `keys.len()`, and empty for no rows.
pub fn group_bounds(keys: &ValidatedValue) -> Vec<usize> {
    let mut h = Heap::new();
    let x = keys.import(&mut h);
    h.group_bounds(&x)
}

/// How two columns, each in structural order, interleave: maximal runs of one side below the
/// other's next row, and classes of rows equal on both sides, maximal on both.
/// Each [`Run`] holds ranges in one or both inputs.
pub fn survey(a: &ValidatedValue, b: &ValidatedValue) -> Vec<Run> {
    let mut h = Heap::new();
    let x = a.import(&mut h);
    let y = b.import(&mut h);
    h.survey(&x, &y)
}

/// Rows `idx` of `v`, in order.
pub fn gather(v: &ValidatedValue, idx: &[usize]) -> Root {
    let mut h = Heap::new();
    let x = v.import(&mut h);
    let out = h.gather_rows(&x, idx);
    h.release(x);
    publish(&mut h, out).expect("publish gathered rows")
}

/// Append spans of rows in order, copying each as a range at every level.
/// Span `i` starts at `starts[i]` in `srcs[tags[i]]` and must fit in that source.
/// Supply at least one source, all of one shape, and either one length for all spans
/// or a length per span.
pub fn gather_spans(srcs: &[Root], tags: &[usize], starts: &[usize], lengths: &[usize]) -> Root {
    let lens = match lengths {
        [len] => Lens::All(*len),
        _ => Lens::Each(lengths),
    };
    assert!(!srcs.is_empty(), "gather_spans: no source");
    let mut h = Heap::new();
    let out = if let [src] = srcs {
        let x = src.import(&mut h);
        let out = h.gather_spans(&[&x], tags, starts, lens);
        h.release(x);
        out
    } else {
        let xs: Vec<_> = srcs.iter().map(|v| v.import(&mut h)).collect();
        let refs: Vec<_> = xs.iter().collect();
        let out = h.gather_spans(&refs, tags, starts, lens);
        for x in xs { h.release(x); }
        out
    };
    publish(&mut h, out).expect("publish gathered spans")
}

/// Row `i` of the result is row `offs[i]` of `srcs[tags[i]]`, all sources one shape.
/// At least one source must be present, and no tag may name a missing source.
pub fn gather_lanes(srcs: &[Option<&Root>], tags: &[usize], offs: &[usize]) -> Root {
    let witness = srcs.iter().flatten().next().copied().expect("gather_lanes: no source present");
    let mut h = Heap::new();
    let w = witness.import(&mut h);
    let xs: Vec<_> = srcs.iter().map(|s| match s { Some(s) => s.import(&mut h), None => h.share(&w) }).collect();
    let refs: Vec<_> = xs.iter().collect();
    let out = h.gather(&refs, tags, offs);
    for x in xs { h.release(x); }
    h.release(w);
    publish(&mut h, out).expect("publish gathered lanes")
}

/// For each `k`, zero when row `ia[k]` of `a` equals row `ib[k]` of `b` (same shape), and nonzero
/// otherwise.
pub fn equal_idx(a: &ValidatedValue, b: &ValidatedValue, ia: &[usize], ib: &[usize]) -> Vec<i8> {
    let mut h = Heap::new();
    let x = a.import(&mut h);
    let y = b.import(&mut h);
    h.equal_idx(&x, &y, ia, ib)
}

/// One hash per row of `v`.
/// Equal rows have equal hashes.
pub fn hash(v: &ValidatedValue) -> Vec<u64> {
    let mut h = Heap::new();
    let x = v.import(&mut h);
    h.row_hashes(&x)
}
