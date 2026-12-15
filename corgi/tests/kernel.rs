//! Kernel-op tests: ops valid in the core but deliberately absent from the surface vocabulary.
//! `Weave` is Unweave's formal inverse, kept kernel-only because its inputs (a tag stream whose
//! per-row counts match a set of lane lengths) arise ONLY from Unweave — see the resolve-table note.
//! The round-trip law `weave(unweave x) = x` was corpus program 33; it moves here now that `weave`
//! is off the surface and can no longer be written as a `.col`.

#[path = "../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use corgi::Op::*;
use corgi::{eval_graph, Builder, NumOp};

#[test]
fn weave_unweaves_round_trip() {
    // a heterogeneous sum column in one list row: tags [0,1,0,1], lane 0 and lane 1 each Int.
    let inner =
        col::sum(vec![0, 1, 0, 1], vec![col::ints(vec![10, 30]), col::ints(vec![20, 40])]);
    let x = col::list(vec![4], inner);

    // Input -> Unweave -> Weave reconstructs the input exactly (the List⊗Sum iso, kernel side).
    let mut b = Builder::<NumOp>::default();
    let i = b.input();
    let u = b.add(Unweave, vec![i]);
    let w = b.add(Weave, vec![u]);
    let g = b.finish(w);

    assert_eq!(eval_graph(&g, x.clone()), x);
}

/// `Weave` reads its tags by value: tags held as `i64`s (as `iota` writes them) weave as the same
/// tags held as bytes do.
#[test]
fn weave_reads_tags_at_any_storage() {
    let weave = |tags: col::Root| {
        let lane = |xs: Vec<i64>| col::list(vec![2], col::ints(xs));
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let w = b.add(Weave, vec![i]);
        let g = b.finish(w);
        eval_graph(&g, col::prod(vec![col::list(vec![4], tags), lane(vec![10, 30]), lane(vec![20, 40])]))
    };
    let expect = col::list(vec![4], col::sum(vec![0, 1, 0, 1], vec![col::ints(vec![10, 30]), col::ints(vec![20, 40])]));
    assert_eq!(weave(col::bytes(vec![0, 1, 0, 1])), expect);
    assert_eq!(weave(col::ints(vec![0, 1, 0, 1])), expect);
}

/// The stride fast path in the indexed sort's `List` arm must produce the SAME sort as the general structural
/// path. Build `n` equal-width byte records two ways — the inner list as a `Stride` (which diverts to
/// the packed-u64 leaf radix) vs the equivalent `Offsets` (the position-by-position structural sort) —
/// sort each, and require identical results. A silent wrong-order regression fails here.
#[test]
fn stride_sort_matches_offsets() {
    let (n, k) = (500usize, 8usize);
    let bytes: Vec<u8> = (0..n * k).map(|i| i.wrapping_mul(37).wrapping_add(11) as u8).collect();
    // one outer row of `n` width-`k` records; only the inner bounds representation differs.
    let values = col::bytes(bytes);
    let strided = col::list(vec![n], col::stride(k, n, values.clone()));
    let offsets = col::list(vec![n], col::list((1..=n).map(|r| r * k).collect(), values));

    let g = corgi::parse_ml("input sort").unwrap();

    assert_eq!(
        eval_graph(&g, strided),
        eval_graph(&g, offsets),
        "stride sort fast path diverged from the structural sort"
    );
}

/// the raw `Zip` and `Chunk` are total but lossy: rows whose columns disagree in length keep the
/// shortest, and a row that doesn't divide by `k` drops its remainder. (`zip` and `chunk` on the
/// surface report those rows as errors instead.)
#[test]
fn raw_zip_and_chunk_are_total() {
    let one = |op| {
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let o = b.add(op, vec![i]);
        b.finish(o)
    };
    let a = col::list(vec![2, 5], col::ints(vec![1, 2, 3, 4, 5]));
    let b = col::list(vec![1, 4], col::ints(vec![10, 20, 30, 40]));
    let zipped = eval_graph(&one(Zip), col::prod(vec![a, b]));
    let expect = col::list(vec![1, 4], col::prod(vec![col::ints(vec![1, 3, 4, 5]), col::ints(vec![10, 20, 30, 40])]));
    assert_eq!(zipped, expect);
    let rows = col::list(vec![5, 9], col::ints((0..9).collect()));
    let chunked = eval_graph(&one(Chunk(2)), rows);
    let expect = col::list(vec![2, 4], col::stride(2, 4, col::ints(vec![0, 1, 2, 3, 5, 6, 7, 8])));
    assert_eq!(chunked, expect);
}
