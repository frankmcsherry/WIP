//! corgi — a minimal columnar, **single-input** term-graph IR.
//!
//! Every semantic op is a unary `T0 -> T1`, evaluated as `eval(Value) -> Value` —
//! the "1:1 map" taken literally. There is no `arity()`: a node's shape requirement
//! lives in its input's type, which the typer needs anyway.
//!
//! A leaf holds integers (`Int`) or floats (`Float`, an `f64`). An integer's storage is the
//! engine's choice — bytes for text, masks and tags, `i64` otherwise — and never its value.
//! Booleans use the idiom `0 = false, nonzero = true` (a mask is an integer leaf, stored as
//! bytes) — no `Bool` leaf.
//!
//! Structural nodes (the only arity != 1 nodes):
//!   * `Input` — arity 0, the stratum root (reads the parameter)
//!   * `Tuple` — arity N, the sole fan-in (collect edges into a product)
//!
//! Everything else is a unary op via [`op::Op::eval`], including `Lit` (a constant
//! element filled to its input's length — anchored to a stratum) and the two
//! closed-body ops `MapList` / `MapSum` (they recurse into [`graph::eval_graph`]).
//!
//! [`eval_graph`] and [`shape_of`] run and type a graph with the flat evaluator ([`flat`]). The
//! per-op `eval` described above, and the layers below, are corgi's own evaluator, kept as
//! [`reference`](mod@reference) (and used by the optimizer's passes) until it is removed.
//!
//! Layers: [`value`] (the data) → [`engine`] (`gather`/`concat` + index gen) →
//! [`ops`] (the vocabulary; `ops::cmp` carries its own `compare_idx`/structural-order
//! and discrimination-sort engine) → [`graph`] (the IR + evaluator).

#![forbid(unsafe_code)]

pub mod bytes;
pub(crate) mod demand;
pub(crate) mod engine;
pub mod explain;
pub mod flat;
pub(crate) mod frontend;
pub(crate) mod graph;
pub(crate) mod hash;
pub(crate) mod ops;
pub(crate) mod optimize;
pub(crate) mod shape;
pub(crate) mod value;

pub use demand::{analyze_demand, analyze_demands, Demand, DemandAnalysis};
pub use frontend::{parse_ml, parse_ml_in, Program, Scope};
pub use graph::{eval_graph, shape_of, Builder, Graph, NodeRef, OpLike};

/// Corgi's own evaluator and typer, which [`eval_graph`] and [`shape_of`] no longer use: kept as
/// the reference the flat evaluator is checked against, until it is removed.
pub mod reference {
    pub use crate::graph::{reference_eval_graph as eval_graph, reference_shape_of as shape_of};
}
pub use hash::hash;
pub use ops::host::{HostKernel, HostOp};
pub use ops::{ArithOp, BinOp, BitOp, CmpOp, NumOp, Op, Pattern, Pred, Red, ShiftOp, TextOp};
pub use optimize::{cancel_isos, compile, Compiled, cse, dce, fuse_maps, immediates, narrow, optimize, peephole, Narrowed};
pub use shape::{shape_of_value, Shape};
pub use value::{show, Bounds, Scalar, Tags, Value};

/// Arrangement-substrate support: row-level primitives for using corgi columns directly as a
/// differential-dataflow batch (merge/sort/gather/compare over flat columns), without decoding
/// to rows. Thin public wrappers over the internal `engine`/`ops::cmp::order` machinery. Added
/// for the dd-corgi backend spike (Route B: cursor-less corgi arrangement).
pub mod arrange {
    use crate::value::{Bounds, Prim, Value};
    use std::cmp::Ordering;

    /// Borrow a leaf held as native `i64`s. Returns `None` for narrow storage and every
    /// other shape, including products. This storage probe never allocates or widens values.
    pub fn borrowed_i64(v: &Value) -> Option<&[i64]> {
        match v {
            Value::Prim(Prim::I64(xs)) => Some(xs.as_slice()),
            _ => None,
        }
    }

    /// A leaf's elements as they are stored, borrowed: `i64`s, bytes, or floats as their order
    /// keys (corgi holds a float as the word that sorts as it does).
    pub enum Leaf<'a> { I64(&'a [i64]), U8(&'a [u8]), F64Keys(&'a [u64]) }

    /// Borrow a leaf at its storage, for a caller that builds its own view of corgi's columns
    /// without copying them. `None` for every other shape.
    pub fn borrowed_leaf(v: &Value) -> Option<Leaf<'_>> {
        match v {
            Value::Prim(Prim::I64(xs)) => Some(Leaf::I64(xs.as_slice())),
            Value::Prim(Prim::U8(xs)) => Some(Leaf::U8(xs.as_slice())),
            Value::Prim(Prim::F64(xs)) => Some(Leaf::F64Keys(xs.as_slice())),
            _ => None,
        }
    }

    /// The float a [`Leaf::F64Keys`] word holds: corgi's own decoding, for a caller that reads
    /// the keys without copying them.
    pub fn f64_of_key(k: u64) -> f64 {
        crate::value::f64_of_key(k)
    }

    /// A sum's tags (a byte per row) and within-lane offsets, borrowed, when they are columns;
    /// `None` for a constant tag.
    pub fn sum_columns(tags: &crate::Tags) -> Option<(&[u8], &[usize])> {
        match tags {
            crate::Tags::Column(Prim::U8(t), offs) => Some((t.as_slice(), offs.as_slice())),
            _ => None,
        }
    }

    /// A column's integers as `i64`s, if it is an integer leaf — peeling single-field products,
    /// which order identically to the field they wrap. `None` for any other shape: whether a
    /// column is a bare integer is a question about its shape, never its storage.
    ///
    /// Borrowed where the integers are held as `i64`s, widened where they are held narrower.
    /// Without it every leaf inspection from outside corgi has to `gather(..).into_i64(..)` or
    /// clone, because a shared column's `Arc` cannot be unwrapped: callers pay a full column copy
    /// to look at values they only read.
    pub fn leaf_slice(v: &Value) -> Option<std::borrow::Cow<'_, [i64]>> {
        match v {
            Value::Prim(p) if p.is_int() => v.as_i64("leaf_slice").ok(),
            Value::Prod(fs) if fs.len() == 1 => leaf_slice(&fs[0]),
            _ => None,
        }
    }

    /// Select/reorder rows of a single columnar `Value` by index.
    pub fn gather(v: &Value, idx: &[usize]) -> Value { crate::engine::gather(v, idx) }
    /// Multi-source gather: output row `i` = row `off[i]` of source `srcs[tags[i]]` (all same shape).
    /// Builds a merged batch's columns by interleaving two sorted inputs without a concat.
    pub fn gather_lanes(srcs: &[Option<&Value>], tags: &[usize], off: &[usize]) -> Value {
        crate::engine::gather_lanes(srcs, tags, off)
    }
    /// Structural comparison of one isolated row pair (same shape). For batches, prefer
    /// [`compare_idx`], [`equal_idx`], [`sort_blocks`] or [`survey_groups`] to calls per row.
    pub fn compare_at(a: &Value, i: usize, b: &Value, j: usize) -> Ordering {
        crate::ops::cmp::order::compare_at(a, i, b, j)
    }

    /// Structural order of indexed row pairs from columns of the same shape. Result `k` is
    /// -1, 0 or 1 for row `ia[k]` of `a` versus row `ib[k]` of `b`. Index counts must agree.
    pub fn compare_idx(a: &Value, b: &Value, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        assert_eq!(ia.len(), ib.len(), "compare_idx: pair count");
        crate::ops::cmp::order::compare_idx(a, b, ia, ib)
    }

    /// Indexed equality with the same inputs as [`compare_idx`]. Zero means equal; nonzero
    /// signs are unspecified. Lists of different lengths need no element comparisons.
    pub fn equal_idx(a: &Value, b: &Value, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        crate::ops::cmp::order::equal_idx(a, b, ia, ib)
    }

    /// Multi-record argsort: the permutation that sorts *all* of `v`'s rows by structural order, in
    /// one columnar discrimination pass — the batched replacement for driving `sort_by(compare_at)`
    /// per pair.
    pub fn sort_perm(v: &Value) -> Vec<usize> {
        crate::ops::cmp::sort::sort_blocks(&[], v).0
    }

    /// Segmented (discrimination) argsort: the multi-block generalization of [`sort_perm`]. Given
    /// per-row `labels` marking segments (non-decreasing — segment `s` is the maximal run of rows
    /// sharing a label; empty for one segment), return `(perm, refined_labels)` where `perm` sorts `v`'s rows WITHIN each
    /// label block by corgi structural order (stable, so ties keep input order), and `refined_labels`
    /// further splits each block by equal value (two rows share a refined label iff they shared a
    /// `labels` value AND are structurally equal). `sort_perm(v)` is exactly the single-block case
    /// `sort_blocks(&[0; n], v).0`.
    ///
    /// This is the load-bearing segmented primitive for the dd backend: within a segment `[lo, hi)`
    /// (a run of one input label), `perm[lo]` is the segment's structural
    /// ARGMIN (its minimum row's original position) and `perm[lo..hi]` is the segment's sorted order —
    /// so argmin/argmax/first-per-segment and per-segment sorted order fall out while keeping the row
    /// positions the caller indexed by.
    pub fn sort_blocks(labels: &[u64], v: &Value) -> (Vec<usize>, Vec<u64>) {
        crate::ops::cmp::sort::sort_blocks(labels, v)
    }

    /// Per-element segment labels from a `List`'s row `Bounds`: element of row `r` gets label `r`.
    /// This is the seed for a segmented [`sort_blocks`] that sorts within each list row while keeping
    /// the rows contiguous and in outer-row order. `Offsets` and the equivalent `Stride` produce the
    /// same labels (labels depend only on the partition, not its encoding).
    pub fn segment_labels(bounds: &Bounds) -> Vec<u64> {
        crate::ops::cmp::order::segment_labels(bounds)
    }

    pub use crate::ops::cmp::survey::GroupRun;

    /// Survey the mutual interleaving of two structurally-sorted columns `a` and `b`, a class at a
    /// time: a match is the maximal equal class on
    /// BOTH sides ([`GroupRun::Both`]), so a caller carrying per-row payloads (times, diffs)
    /// consolidates the whole class in one place; the leading leaf decides the interleaving with
    /// one gallop and every level below refines all the classes it left equal at once.
    pub fn survey_groups(a: &Value, b: &Value) -> Vec<GroupRun> {
        crate::ops::cmp::survey::survey_groups(a, b)
    }

    /// Segment ends of the maximal equal-value runs in a structurally-sorted column `keys`:
    /// `out[g]` is the exclusive end of group `g` (group `g` is `out[g-1]..out[g]`, implicit
    /// `out[-1] = 0`), and `out.last() == keys.len()`. The single-column equal-key boundaries that
    /// complement [`survey_groups`].
    pub fn group_bounds(keys: &Value) -> Vec<usize> {
        crate::ops::cmp::order::group_bounds(keys)
    }

    #[cfg(test)]
    mod hash_tests;

    #[cfg(test)]
    mod order_tests;

    #[cfg(test)]
    mod uniform_tests;
}
