//! Shared fixture builders for tests and benchmarks. Publish through the public frame API.
use corgi::{Handle, Heap, Limits, Shape, ValidatedValue, Run, publish};
pub use corgi::Root;

pub const LIMITS: Limits = Limits {
    input_bytes: usize::MAX, nodes: usize::MAX, rows: usize::MAX, loaded_bytes: usize::MAX, depth: 128,
};

pub fn finish(h: &mut Heap, v: Handle) -> Root {
    publish(h, v).unwrap()
}

fn build(f: impl FnOnce(&mut Heap) -> Handle) -> Root {
    let mut h = Heap::new();
    let v = f(&mut h);
    finish(&mut h, v)
}

pub fn ints(xs: Vec<i64>) -> Root { build(|h| h.i64(xs)) }
pub fn bytes(xs: Vec<u8>) -> Root { build(|h| h.u8(xs)) }
pub fn floats(xs: Vec<f64>) -> Root { build(|h| h.f64(xs)) }
pub fn unit(rows: usize) -> Root { build(|h| h.unit(rows)) }
pub fn empty(shape: &Shape) -> Root { build(|h| h.empty_for(shape)) }

pub fn prod(fields: Vec<Root>) -> Root {
    let mut h = Heap::new();
    let vs: Vec<_> = fields.iter().map(|x| x.import(&mut h)).collect();
    let v = h.prod(vs);
    finish(&mut h, v)
}

pub fn list(ends: Vec<usize>, elems: Root) -> Root {
    let mut h = Heap::new();
    let v = elems.import(&mut h);
    let list = h.list_from_ends(ends, v).unwrap();
    finish(&mut h, list)
}

pub fn stride(width: usize, rows: usize, elems: Root) -> Root {
    let mut h = Heap::new();
    let v = elems.import(&mut h);
    let list = h.list_stride(width, rows, v).unwrap();
    finish(&mut h, list)
}

pub fn sum(tags: Vec<usize>, lanes: Vec<Root>) -> Root {
    let mut h = Heap::new();
    let vs = lanes.iter().map(|x| x.import(&mut h)).collect();
    let v = h.sum_from_tags(tags, vs).unwrap();
    finish(&mut h, v)
}

pub fn child(value: &Root, i: usize) -> Root {
    let mut h = Heap::new();
    let v = value.root().child(i).unwrap().import(&mut h);
    finish(&mut h, v)
}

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
