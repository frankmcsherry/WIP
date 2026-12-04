//! Family 5: order. Sorting, top-k, runs of equal elements, search, the content hash, and keyed
//! reductions.
//!
//! Sorting goes a column at a time (see [`sort`]): each kind of node sorts its own rows within
//! runs that the columns before it left, and hands its parts the same task. Comparing two sorted
//! values (survey, find) also goes a column at a time, narrowing ranges of one side in the other,
//! and reads both where they are.
//!
//! This file holds the ops and the host entry points, which compose the parts, each a module:
//! - [`sort`] orders a node's rows;
//! - [`differ`] tells whether pairs of rows are equal, for group bounds;
//! - [`survey`] merges two sorted values, and finds rows in sorted rows;
//! - [`hash`] is the content hash, through [`foldhash`];
//! - [`scatter`] is the keyed reductions, on the hash and `differ`.

use crate::col::{key, ColData, Kind};
use crate::heap::path::Path;
use crate::heap::{Ends, Heap, NodeKind, MISS, V};
use sort::{Prune, Ties};

/// The sign bit. An integer's order word is its bits with the sign bit flipped, so that unsigned
/// order on words is signed order on integers; a float's is its key ([`key`]).
const SIGN: u64 = 1 << 63;

/// Bind `$w` to the order word of a leaf column's element (integers at either width compare as
/// integers), and evaluate `$body`: the storage is matched once, outside any loop.
macro_rules! with_words {
    ($c:expr, |$w:ident| $body:expr) => {
        match $c {
            $crate::col::ColRef::I64(s) => { let $w = |i: usize| s[i] as u64 ^ $crate::kernels::order::SIGN; $body }
            $crate::col::ColRef::U8(s) => { let $w = |i: usize| s[i] as u64 ^ $crate::kernels::order::SIGN; $body }
            $crate::col::ColRef::F64(s) => { let $w = |i: usize| $crate::col::key(s[i]); $body }
            $crate::col::ColRef::Affine(f) => { let $w = |i: usize| f.at(i) as u64 ^ $crate::kernels::order::SIGN; $body }
        }
    };
}

/// The order word of zero in a leaf of `kind`: what a miss reads as.
fn zero_word(kind: Kind) -> u64 {
    if kind == Kind::F64 { key(0.0) } else { SIGN }
}

mod differ;
mod foldhash;
mod hash;
mod scatter;
mod sort;
mod survey;

use differ::Pairs;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum OrderOp {
    SortBy,
    SortLimit(usize),
    Adjacent,
    Find,
    /// `(keys, values)` → each row's `(key, total)` per distinct key (corgi's `scatter_<op>`).
    Scatter(crate::kernels::rows::Red),
    Hash,
}

/// A run in a survey of two sorted values (see [`Heap::survey`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
    /// Rows `lo .. hi` of the first side, all below the second side's next row.
    A(usize, usize),
    /// Rows `lo .. hi` of the second side, all below the first side's next row.
    B(usize, usize),
    /// Rows of both sides, all equal.
    Both(usize, usize, usize, usize),
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub fn apply_order(&mut self, op: &OrderOp, x: V) -> V {
        match op {
            OrderOp::SortBy => self.sort_by(x),
            OrderOp::SortLimit(k) => self.sort_limit(x, *k),
            OrderOp::Adjacent => self.adjacent(x),
            OrderOp::Find => self.find(x),
            OrderOp::Scatter(r) => self.scatter(x, *r),
            OrderOp::Hash => self.hash_rows(x),
        }
    }

    /// The rows of `v` in structural order within each segment of `ends` (stable): the
    /// permutation, and where each run of equal rows starts. A host's arrangement sort (corgi's
    /// `sort_blocks`).
    pub fn sort_rows(&mut self, v: &V, ends: Ends) -> (Vec<usize>, Vec<bool>) {
        let (perm, starts, _) = self.sort_within(v.0, &ends, false);
        (perm, starts)
    }

    /// Node `n`'s rows sorted within the segments `ends` (over its rows), stably: the permutation,
    /// where each run of equal rows starts (every segment starts one), and with `emit` the sorted
    /// rows themselves, as the sort produced them.
    pub(crate) fn sort_within(&mut self, n: usize, ends: &Ends, emit: bool) -> (Vec<usize>, Vec<bool>, Option<V>) {
        self.sort_limited(n, ends, emit, None)
    }

    /// [`Heap::sort_within`], and with `limit` only each segment's first `limit` positions in
    /// order: a run that starts at or past `limit` in its segment holds none of them, so it is
    /// dropped from the work set as soon as a column forms it, and later columns never read it.
    /// The positions past `limit` hold that segment's other rows in no particular order.
    fn sort_limited(&mut self, n: usize, ends: &Ends, emit: bool, limit: Option<usize>) -> (Vec<usize>, Vec<bool>, Option<V>) {
        // A position's label is where its run starts: each segment holding rows is a run, and
        // those of more than one row are what the sort is given.
        let m = ends.total();
        let mut ties = Vec::new();
        let mut a = 0;
        for z in ends.iter() { if z > a + 1 { ties.push((a, z)); } a = a.max(z); }
        let mut labels: Vec<u64> = (0..m as u64).collect();
        let mut index: Vec<usize> = (0..m).collect();
        // Each position's segment start, for the limit's test of where a run starts.
        let seg: Vec<usize> = if limit.is_some() {
            let (mut out, mut a) = (Vec::with_capacity(m), 0);
            for z in ends.iter() { out.extend(std::iter::repeat_n(a, z.saturating_sub(a))); a = a.max(z); }
            out
        } else { Vec::new() };
        let prune = |ties: Ties| -> Ties { let k = limit.unwrap(); ties.into_iter().filter(|&(lo, _)| lo - seg[lo] < k).collect() };
        let keep: Prune = if limit.is_some() { Some(&prune) } else { None };
        let ties = match keep { Some(f) => f(ties), None => ties };
        let (_, sorted) = self.sort_at(n, None, keep, &mut labels, &mut index, ties, emit, true);
        let starts = (0..m).map(|q| labels[q] as usize == q).collect();
        (index, starts, sorted)
    }

    /// The ends of the runs of equal neighbouring rows in `v`: the last is `v`'s row count. A
    /// host's run boundaries (corgi's `group_bounds`), on rows sorted, or grouped (as by hash),
    /// so that equal rows are next to each other.
    ///
    /// It needs equality only, not order: see [`Heap::pairs_differ`].
    pub fn group_bounds(&mut self, v: &V) -> Vec<usize> {
        let n = self.hdrs[v.0].rows;
        if n == 0 { return Vec::new(); }
        let mut differs = vec![0u8; n - 1];
        self.pairs_differ(v.0, Pairs::Adjacent, &mut differs);
        let mut ends: Vec<usize> = (0..n - 1).filter(|&k| differs[k] != 0).map(|k| k + 1).collect();
        ends.push(n);
        ends
    }

    /// How two sorted values interleave, as maximal runs (corgi's `survey_groups`): rows of one
    /// side all below the other side's next row, or a class of rows equal on both sides.
    ///
    /// A column at a time, in place, with galloping merges: the work follows the runs reported,
    /// not the rows (see [`survey`]).
    pub fn survey(&mut self, a: &V, b: &V) -> Vec<Run> {
        self.survey_nodes(a.0, b.0)
    }

    /// A stable order of each row's elements by key, rows kept in place, and the sorted keys.
    fn sort_by_key(&mut self, list: usize, k: usize) -> (Vec<usize>, Vec<bool>, V) {
        let ends: Vec<i64> = self.ends(list).iter().map(|z| z as i64).collect();
        let (perm, starts, sorted) = self.sort_within(k, &Ends::Col(&ends), true);
        (perm, starts, sorted.unwrap())
    }

    /// `List<(K, V)>` → `List<(K, V, Int)>`: each row sorted by `K` (stable), `V` carried, and
    /// each element's run of equal keys, numbered densely over the whole column.
    pub fn sort_by(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (k, v) = self.unpair(pair);
        // The sort hands back the sorted keys; the values follow the permutation (a route, unless
        // they are a leaf).
        let (perm, starts, sk) = self.sort_by_key(x.0, k.0);
        let mut run = -1i64;
        let runs: Vec<i64> = starts.iter().map(|&s| { if s { run += 1; } run }).collect();
        let sv = self.gather(&[&v], &vec![0; perm.len()], &perm);
        self.release(k);
        self.release(v);
        let r = self.leaf(ColData::i64(runs));
        let p = self.prod([sk, sv, r]);
        let out = self.list_like(x.0, p);
        self.release(x);
        out
    }

    /// Each row's first `k` elements in sorted order.
    pub fn sort_limit(&mut self, x: V, k: usize) -> V {
        let e = self.elems_of(x.0);
        // Each row's elements sorted in place, only as far as its first k need: runs past them
        // are dropped as the sort forms them (see `sort_limited`). The sort keeps each row's
        // elements in the row's place, so a row's first k sorted elements are the first k
        // positions of its span, and only those are gathered.
        let ends: Vec<i64> = self.ends(x.0).iter().map(|z| z as i64).collect();
        let (perm, _, _) = self.sort_limited(e, &Ends::Col(&ends), false, Some(k));
        let (mut keep, mut out) = (Vec::new(), Vec::with_capacity(ends.len()));
        let mut a = 0;
        for &z in &ends {
            let z = z as usize;
            keep.extend(perm[a..(a + k).min(z)].iter().copied());
            out.push(keep.len());
            a = z;
        }
        let h = self.handle(e);
        let g = self.gather(&[&h], &vec![0; keep.len()], &keep);
        self.release(h);
        self.release(x);
        self.list_with(out, g)
    }

    /// `List<X>` → a mask: 1 at each row's first element and wherever an element differs from
    /// the one before it.
    pub fn adjacent(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let n = self.ends(x.0).total();
        let (prev, cur): (Vec<usize>, Vec<usize>) = (1..n).map(|i| (i - 1, i)).unzip();
        let s = self.signs(e, e, &prev, &cur);
        let mut mask = vec![1u8; n];
        for (i, s) in s.into_iter().enumerate() { mask[i + 1] = (s != 0) as u8; }
        for z in self.ends(x.0).iter() { if z < n { mask[z] = 1; } }
        let col = self.leaf(ColData::u8(mask));
        let out = self.list_like(x.0, col);
        self.release(x);
        out
    }

    /// `(needles, haystack)`, both lists: each needle's equal range `(lo, hi)` in its row of the
    /// sorted haystack, as positions in that row.
    ///
    /// The needles are sorted within their rows, and each row's needles surveyed against its row of
    /// the haystack, a column at a time (see [`survey`]).
    pub fn find(&mut self, x: V) -> V {
        let (nd, hs) = self.unpair(x);
        let nel = self.elems_of(nd.0);
        // The needles sorted within their rows, then each row's needles surveyed against its row
        // of the haystack: a needle's range is the haystack rows equal to it, or the point where
        // it would go.
        let ends: Vec<i64> = self.ends(nd.0).iter().map(|z| z as i64).collect();
        let (perm, _, sorted) = self.sort_within(nel, &Ends::Col(&ends), true);
        let sorted = sorted.unwrap();
        let mut found = vec![(0, 0); perm.len()];
        let starts = {
            // The haystack read in place: a routed haystack through its positions, each row's
            // elements a range of the base list's (a miss, the empty row).
            let (hl, hp) = self.through(hs.0, &Path::top());
            let NodeKind::List { elems: hel, .. } = self.hdrs[hl].kind else { panic!("find: a list expected") };
            let (ne, he) = (self.ends(nd.0), self.ends(hl));
            let row = |r: usize| { let b = hp.at(r); if b == MISS { (0, 0) } else { (he.start(b), he.end(b)) } };
            let (mut classes, mut starts, mut a) = (Vec::new(), Vec::with_capacity(ne.total()), 0);
            for (r, z) in ne.iter().enumerate() {
                let (s, e) = row(r);
                classes.push(((a, z), (s, e)));
                starts.extend(std::iter::repeat_n(s, z - a));
                a = z;
            }
            self.ranges_in(sorted.0, hel, &classes, &mut found);
            starts
        };
        self.release(sorted);
        // Back to the needles' own order; a needle keeps its row, so its row's start is its own.
        let (mut lo, mut hi) = (vec![0i64; perm.len()], vec![0i64; perm.len()]);
        for (q, &n) in perm.iter().enumerate() {
            lo[n] = (found[q].0 - starts[q]) as i64;
            hi[n] = (found[q].1 - starts[q]) as i64;
        }
        self.release(hs);
        let (l, h) = (self.leaf(ColData::i64(lo)), self.leaf(ColData::i64(hi)));
        let p = self.prod([l, h]);
        let out = self.list_like(nd.0, p);
        self.release(nd);
        out
    }

    /// The content hash of each row, identical to corgi's: leaves by their words, products field
    /// by field, sums tag then payload, lists by length and elements (lists of leaves as bytes
    /// or words, through foldhash).
    pub fn hash_rows(&mut self, x: V) -> V {
        let h = self.hash_node(x.0);
        self.release(x);
        self.leaf(ColData::i64(h.into_iter().map(|w| w as i64).collect()))
    }
}
