//! Structural operations on rows of values.
//!
//! Each operation borrows its inputs' columns in one heap, writing only headers.
//! Any resulting value comes back through the bridge once, at the end.

use crate::flat::{bridge, col::Affine, heap::{Ends, Heap, Lens, V}};
use crate::{Run, Value};

/// Stable structural order within each segment, and the starts of equal runs in that order.
/// The permutation maps sorted positions to input rows.
/// Each nonempty segment starts a new run, even across a tie.
/// Pass nondecreasing exclusive ends finishing at `v.len()`, or an empty slice for one segment.
pub fn sort_rows(v: &Value, ends: &[i64]) -> (Vec<usize>, Vec<bool>) {
    let segments = if ends.is_empty() {
        Ends::Affine(Affine::stride(v.len(), 1))
    } else {
        assert!(ends[0] >= 0 && ends.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(ends.last().copied(), Some(v.len() as i64));
        Ends::Col(ends)
    };
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    h.sort_rows(&x, segments)
}

/// Exclusive ends of the maximal runs of equal neighbouring rows in `keys` (sorted, or grouped so
/// that equal rows are adjacent): the last is `keys.len()`, and empty for no rows.
pub fn group_bounds(keys: &Value) -> Vec<usize> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, keys);
    h.group_bounds(&x)
}

/// How two columns, each in structural order, interleave: maximal runs of one side below the
/// other's next row, and classes of rows equal on both sides, maximal on both.
/// Each [`Run`] holds ranges in one or both inputs.
pub fn survey(a: &Value, b: &Value) -> Vec<Run> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.survey(&x, &y)
}

/// Rows `idx` of `v`, in order.
pub fn gather(v: &Value, idx: &[usize]) -> Value {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let out = h.gather_rows(&x, idx);
    h.release(x);
    bridge::into_corgi(h, v, out)
}

/// Append spans of rows in order, copying each as a range at every level.
/// Span `i` starts at `starts[i]` in `srcs[tags[i]]` and must fit in that source.
/// Supply at least one source, all of one shape, and either one length for all spans
/// or a length per span.
pub fn gather_spans(srcs: &[Value], tags: &[usize], starts: &[usize], lengths: &[usize]) -> Value {
    let lens = match lengths {
        [len] => Lens::All(*len),
        _ => Lens::Each(lengths),
    };
    let witness = srcs.first().expect("gather_spans: no source");
    for (i, (&tag, &start)) in tags.iter().zip(starts).enumerate() {
        let end = start.checked_add(lens.at(i)).expect("span end overflow");
        assert!(end <= srcs[tag].len(), "span exceeds source");
    }
    let mut h = Heap::new();
    let out = if let [src] = srcs {
        let x = bridge::view(&mut h, src);
        let out = h.gather_spans(&[&x], tags, starts, lens);
        h.release(x);
        out
    } else {
        let xs: Vec<_> = srcs.iter().map(|v| bridge::view(&mut h, v)).collect();
        let refs: Vec<_> = xs.iter().collect();
        let out = h.gather_spans(&refs, tags, starts, lens);
        for x in xs { h.release(x); }
        out
    };
    bridge::into_corgi(h, witness, out)
}

/// Row `i` of the result is row `offs[i]` of `srcs[tags[i]]`, all sources one shape.
/// At least one source must be present, and no tag may name a missing source.
pub fn gather_lanes(srcs: &[Option<&Value>], tags: &[usize], offs: &[usize]) -> Value {
    let witness = srcs.iter().flatten().next().copied().expect("gather_lanes: no source present");
    let mut h = Heap::new();
    let w = bridge::view(&mut h, witness);
    let xs: Vec<V> = srcs.iter().map(|s| match s { Some(s) => bridge::view(&mut h, s), None => h.share(&w) }).collect();
    let refs: Vec<&V> = xs.iter().collect();
    let out = h.gather(&refs, tags, offs);
    for x in xs { h.release(x); }
    h.release(w);
    // The result's columns are new, so the input given for sharing unchanged columns is moot.
    bridge::into_corgi(h, witness, out)
}

/// For each `k`, zero when row `ia[k]` of `a` equals row `ib[k]` of `b` (same shape), and nonzero
/// otherwise.
pub fn equal_idx(a: &Value, b: &Value, ia: &[usize], ib: &[usize]) -> Vec<i8> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, a);
    let y = bridge::view(&mut h, b);
    h.equal_idx(&x, &y, ia, ib)
}

/// One hash per row of `v`.
/// Equal rows have equal hashes.
pub fn hash(v: &Value) -> Vec<u64> {
    let mut h = Heap::new();
    let x = bridge::view(&mut h, v);
    let out = h.hash_rows(x);
    h.ints(&out).iter().map(|&w| w as u64).collect()
}
