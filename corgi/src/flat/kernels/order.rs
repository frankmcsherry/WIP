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

use crate::flat::col::{key, with_ints, ColData, ColRef, Kind};
use crate::flat::heap::Interleave;
use crate::flat::heap::path::Path;
use crate::flat::kernels::rows::Red;
use crate::flat::heap::{Ends, Heap, NodeKind, MISS, V};
use sort::{Prune, Ties};

/// The sign bit. An integer's order word is its bits with the sign bit flipped, so that unsigned
/// order on words is signed order on integers; a float's is its key ([`key`]).
const SIGN: u64 = 1 << 63;

/// Bind `$w` to the order word of a leaf column's element (integers at either width compare as
/// integers), and evaluate `$body`: the storage is matched once, outside any loop.
macro_rules! with_words {
    ($c:expr, |$w:ident| $body:expr) => {
        match $c {
            $crate::flat::col::ColRef::I64(s) => { let $w = |i: usize| s[i] as u64 ^ $crate::flat::kernels::order::SIGN; $body }
            $crate::flat::col::ColRef::U8(s) => { let $w = |i: usize| s[i] as u64 ^ $crate::flat::kernels::order::SIGN; $body }
            $crate::flat::col::ColRef::F64(s) => { let $w = |i: usize| $crate::flat::col::key(s[i]); $body }
            $crate::flat::col::ColRef::Affine(f) => { let $w = |i: usize| f.at(i) as u64 ^ $crate::flat::kernels::order::SIGN; $body }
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
pub use survey::{Item, Items};

use differ::Pairs;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum OrderOp {
    SortBy,
    SortLimit(usize),
    Adjacent,
    Find,
    /// `(keys, values)` → each row's `(key, total)` per distinct key (corgi's `scatter_<op>`).
    Scatter(Red),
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
    /// The shape rule of each op, read from the operand's headers (see `check_wise`).
    pub fn check_order(&self, op: &OrderOp, x: &V) -> Result<(), crate::flat::heap::TypeError> {
        use crate::flat::heap::TypeError as E;
        let s = self.sh(x);
        let ok = |c: bool, who: &str, what: &str| if c { Ok(()) } else { E::expected(who, what, s) };
        match op {
            OrderOp::SortBy => ok(s.elem().is_some_and(|e| e.is_prod_of(2)), "sort_by", "a list of (key, value)"),
            OrderOp::SortLimit(_) | OrderOp::Adjacent => ok(s.elem().is_some(), "sort or adjacent", "a list"),
            OrderOp::Find => ok(s.is_prod_of(2) && s.field(0).elem().is_some() && s.field(0).same_type(s.field(1)), "find", "(List<X> needles, List<X> haystack)"),
            OrderOp::Scatter(_) | OrderOp::Hash => Ok(()),
        }
    }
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

    /// The rows of `v` sorted within each segment of `ends`, each run of equal rows made one, as a
    /// host consolidates updates: for each run whose `diffs` sum (wrapping) is not zero, the
    /// position of its first row and the sum, in sorted order, as two integer leaves. The
    /// positions route `v`, or rows that `v` orders, to the survivors ([`Heap::route_to`]).
    pub fn consolidate(&mut self, v: &V, diffs: &V, ends: Ends) -> (V, V) {
        assert_eq!(self.rows(v), self.rows(diffs), "consolidate: diff length");
        let (perm, starts) = self.sort_rows(v, ends);
        let (mut at, mut sums) = (Vec::new(), Vec::new());
        with_ints!(self.int_col(diffs), |d| {
            let mut q = 0;
            while q < perm.len() {
                let (first, mut sum) = (perm[q], d(perm[q]));
                q += 1;
                while q < perm.len() && !starts[q] { sum = sum.wrapping_add(d(perm[q])); q += 1; }
                if sum != 0 { at.push(first as i64); sums.push(sum); }
            }
        });
        (self.leaf(ColData::i64(at)), self.leaf(ColData::i64(sums)))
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
        let prune = |ties: Ties| -> Ties { let k = limit.unwrap(); crate::flat::kernels::kept(&ties, |&(lo, _)| lo - seg[lo] < k) };
        let keep: Prune = if limit.is_some() { Some(&prune) } else { None };
        let ties = sort::prune(keep, ties);
        sort::label_runs(&mut labels, &ties);
        let (_, sorted) = self.sort_at(n, None, &mut sort::Order { labels: &mut labels, index: &mut index }, ties, sort::Ask { keep, emit, last: true });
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
        // The positions after each difference, without a branch on the data.
        let mut ends = vec![0usize; n];
        let mut e = 0;
        for (k, &d) in differs.iter().enumerate() { ends[e] = k + 1; e += (d != 0) as usize; }
        ends[e] = n;
        ends.truncate(e + 1);
        ends
    }

    /// How two sorted values interleave, as maximal runs (corgi's `survey_groups`): rows of one
    /// side all below the other side's next row, or a class of rows equal on both sides.
    ///
    /// A column at a time, in place, with galloping merges: the work follows the runs reported,
    /// not the rows (see [`survey`]).
    pub fn survey(&mut self, a: &V, b: &V) -> Vec<Run> {
        self.survey_items(a, b).runs().collect()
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
        let sv = self.gather_rows(&v, &perm);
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
        let mut a = 0usize;
        for &z in &ends {
            let z = z as usize;
            keep.extend(perm[a..a.saturating_add(k).min(z)].iter().copied());
            out.push(keep.len());
            a = z;
        }
        let h = self.handle(e);
        let g = self.gather_rows(&h, &keep);
        self.release(h);
        self.release(x);
        self.list_with(out, g)
    }

    /// `List<X>` → a mask: 1 at each row's first element and wherever an element differs from
    /// the one before it.
    pub fn adjacent(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let n = self.ends(x.0).total();
        // Each element against the one before it, for equality only (as group bounds does).
        let mut mask = vec![1u8; n];
        if n > 1 {
            let mut differs = vec![0u8; n - 1];
            self.pairs_differ(e, Pairs::Adjacent, &mut differs);
            mask[1..].copy_from_slice(&differs);
        }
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
        // Lists of leaves (integers, bytes or floats): batches of independent searches, the needles as they are.
        if let Some((lo, hi)) = self.find_leaves(&nd, &hs) {
            self.release(hs);
            let (l, h) = (self.leaf(ColData::i64(lo)), self.leaf(ColData::i64(hi)));
            let p = self.prod([l, h]);
            let out = self.list_like(nd.0, p);
            self.release(nd);
            return out;
        }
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

    /// `find` when both sides are lists of leaves at one storage (`i64`, bytes or floats), neither
    /// routed: each row's needles, unsorted, searched in its haystack row by batches of independent
    /// binary searches, so that a batch's loads are in flight together. `None` for anything else.
    fn find_leaves(&self, nd: &V, hs: &V) -> Option<(Vec<i64>, Vec<i64>)> {
        let NodeKind::List { elems: ne, .. } = self.hdrs[nd.0].kind else { return None };
        let NodeKind::List { elems: he, .. } = self.hdrs[hs.0].kind else { return None };
        let col = |n: usize| match self.hdrs[n].kind {
            NodeKind::Leaf { col, .. } if col != crate::flat::heap::NONE => Some(self.col(col)),
            _ => None,
        };
        let (nends, hends) = (self.ends(nd.0), self.ends(hs.0));
        match (col(ne)?, col(he)?) {
            (ColRef::I64(nv), ColRef::I64(hv)) => Some(find_rows(&nends, &hends, nv, hv)),
            (ColRef::U8(nv), ColRef::U8(hv)) => Some(find_rows(&nends, &hends, nv, hv)),
            (ColRef::F64(nv), ColRef::F64(hv)) => Some(find_rows(&nends, &hends, nv, hv)),
            _ => None,
        }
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

impl Heap<'_> {
    /// Merge two sorted, consolidated (row, integer diff) inputs. Equal rows add with
    /// wrapping i64 arithmetic. Pieces contain at most `size` survivors, including the
    /// final one-sided suffix. Sortedness and consolidation are preconditions. Debug builds
    /// check that each row is strictly less than its successor on both inputs. All builds reject
    /// non-singleton matches and zero input diffs.
    pub fn merge(&mut self, a: &V, da: &V, b: &V, db: &V, size: Option<std::num::NonZeroUsize>) -> Vec<(V, V)> {
        self.merge_ranges([(a, da), (b, db)], size, false).0
    }

    /// Merge the body and return the last one-sided run as a range in the original input.
    /// No rows from that run are written. A final match (including a cancellation) has no suffix.
    pub fn merge_prefix(&mut self, a: &V, da: &V, b: &V, db: &V, size: Option<std::num::NonZeroUsize>) -> (Vec<(V, V)>, Option<Run>) {
        self.merge_ranges([(a, da), (b, db)], size, true)
    }

    fn merge_ranges(&mut self, sides: [(&V, &V); 2], size: Option<std::num::NonZeroUsize>,
                    withhold: bool) -> (Vec<(V, V)>, Option<Run>) {
        let [(a, da), (b, db)] = sides;
        for (rows, diffs) in sides {
            assert_eq!(self.rows(rows), self.rows(diffs), "merge: diff length");
            assert!(self.sh(diffs).is_int(), "merge: expected integer diffs");
            #[cfg(debug_assertions)]
            if self.rows(rows) > 1 {
                let ix: Vec<_> = (0..self.rows(rows)).collect();
                let order = self.signs(rows.0, rows.0, &ix[..ix.len() - 1], &ix[1..]);
                assert!(order.iter().all(|&s| s < 0), "merge: rows must be strictly increasing");
            }
            let ds = self.int_col(diffs);
            let zero = match ds {
                ColRef::I64(s) => s.contains(&0),
                ColRef::U8(s) => s.contains(&0),
                ColRef::Affine(f) => (0..f.len).any(|i| f.at(i) == 0),
                ColRef::F64(_) => unreachable!("checked integer diffs"),
            };
            assert!(!zero, "merge: zero input diff");
        }
        assert!(self.sh(a).same_type(self.sh(b)), "merge: source types");
        let mut items = self.survey_items(a, b);
        let suffix = if withhold { items.pop_suffix(self.rows(a), self.rows(b)) } else { None };
        let mut plan = items.interleave();
        let sums = if items.has_matches() {
            consolidate(&mut plan, self.int_col(da), self.int_col(db))
        } else { Vec::new() };
        drop(items);
        let (chunks, consumed) = plan.pieces(size);
        let expected = match suffix {
            Some(Run::A(start, _)) => [start, self.rows(b)],
            Some(Run::B(start, _)) => [self.rows(a), start],
            _ => [self.rows(a), self.rows(b)],
        };
        assert_eq!(consumed, expected, "merge: plan consumed the wrong input ranges");
        let (mut start, mut patches) = (0, sums.into_iter().peekable());
        let pieces = chunks.iter().map(|piece| {
            let rows = self.interleave_piece([a.0, b.0], piece);
            let mut ds = self.interleave_piece([da.0, db.0], piece);
            let end = start + self.rows(&rows);
            if patches.peek().is_some_and(|&(i, _)| i < end) {
                if self.leaf_i64s_mut(&ds).is_none() {
                    let wide = self.ints(&ds).into_owned();
                    self.release(ds);
                    ds = self.leaf(ColData::i64(wide));
                }
                let dst = self.leaf_i64s_mut(&ds).unwrap();
                while let Some((i, sum)) = patches.next_if(|&(i, _)| i < end) { dst[i - start] = sum; }
            }
            start = end;
            (rows, ds)
        }).collect();
        (pieces, suffix)
    }
}

/// Mark zero-sum matches in the plan and return the surviving diff patches in output order.
fn consolidate(plan: &mut Interleave, a: ColRef, b: ColRef) -> Vec<(usize, i64)> {
    fn mark(words: &mut [(u64, u64)], a: impl Fn(usize) -> i64, b: impl Fn(usize) -> i64) -> Vec<(usize, i64)> {
        let (mut i, mut j, mut dropped) = (0, 0, 0);
        let mut sums = Vec::new();
        for (word, (left, right)) in words.iter_mut().enumerate() {
            let (l, r) = (*left, *right);
            let mut hits = l & r;
            while hits != 0 {
                let bit = hits & hits.wrapping_neg();
                let pos = word * 64 + bit.trailing_zeros() as usize;
                let lower = bit - 1;
                let sum = a(i + (l & lower).count_ones() as usize)
                    .wrapping_add(b(j + (r & lower).count_ones() as usize));
                if sum == 0 {
                    *left &= !bit;
                    *right &= !bit;
                    dropped += 1;
                } else {
                    sums.push((pos - dropped, sum));
                }
                hits -= bit;
            }
            i += l.count_ones() as usize;
            j += r.count_ones() as usize;
        }
        sums
    }
    with_ints!(a, |left| with_ints!(b, |right| mark(plan.words_mut(), left, right)))
}

/// Every needle's `(lo, hi)` in its row of the haystack, relative to the row: whole groups of a
/// row's needles share its span; the rest wait in a batch that takes needles from many rows.
fn find_rows<T: Word>(nends: &Ends, hends: &Ends, nv: &[T], hv: &[T]) -> (Vec<i64>, Vec<i64>) {
    let (mut lo, mut hi) = (vec![0i64; nv.len()], vec![0i64; nv.len()]);
    let mut batch = Batch { len: 0, k: [0; 16], x: [0; 16], start: [0; 16], span: [0; 16] };
    let mut a = 0;
    for (r, z) in nends.iter().enumerate() {
        let (s, e) = (hends.start(r), hends.end(r));
        if s < e {
            let row = &hv[s..e];
            let mut k = a;
            while k + 16 <= z {
                group(row, &nv[k..k + 16], &mut lo[k..k + 16], &mut hi[k..k + 16]);
                k += 16;
            }
            for (j, &x) in nv[k..z].iter().enumerate() {
                batch.push(k + j, x.word(), s, e - s);
                if batch.len == 16 { batch.flush(hv, &mut lo, &mut hi); }
            }
        }
        a = z;
    }
    batch.flush(hv, &mut lo, &mut hi);
    (lo, hi)
}

/// An element find searches by its order word: integers and bytes as they order, floats by the key
/// that orders them (as sort does: -0.0 before 0.0, NaNs at the ends).
trait Word: Copy { fn word(self) -> u64; }
impl Word for i64 { #[inline] fn word(self) -> u64 { self as u64 ^ SIGN } }
impl Word for u8 { #[inline] fn word(self) -> u64 { self as u64 } }
impl Word for f64 { #[inline] fn word(self) -> u64 { key(self) } }

/// Sixteen needles of one row searched together in its haystack `row` (not empty): the same
/// halvings for every lane, each a select.
fn group<T: Word>(row: &[T], xs: &[T], lo: &mut [i64], hi: &mut [i64]) {
    let x: [u64; 16] = std::array::from_fn(|l| xs[l].word());
    let mut b = [0usize; 16];
    let mut size = row.len();
    while size > 1 {
        let half = size / 2;
        for l in 0..16 { b[l] = std::hint::select_unpredictable(row[b[l] + half].word() < x[l], b[l] + half, b[l]); }
        size -= half;
    }
    for l in 0..16 {
        let a = b[l] + (row[b[l]].word() < x[l]) as usize;
        let mut z = a;
        survey::gallop(&mut z, row.len(), |j| row[j].word() <= x[l]);
        lo[l] = a as i64;
        hi[l] = z as i64;
    }
}

/// Up to sixteen needles, each with its row's span of the haystack (never empty), searched
/// together: every step of the sixteen searches is independent of the others and a select rather
/// than a branch, and the group takes as many halvings as its longest span needs. The end of a
/// needle's run is found by galloping from its start, one probe when the needle occurs at most once.
struct Batch { len: usize, k: [usize; 16], x: [u64; 16], start: [usize; 16], span: [usize; 16] }

impl Batch {
    fn push(&mut self, k: usize, x: u64, start: usize, span: usize) {
        let i = self.len;
        (self.k[i], self.x[i], self.start[i], self.span[i]) = (k, x, start, span);
        self.len += 1;
    }
    fn flush<T: Word>(&mut self, hay: &[T], lo: &mut [i64], hi: &mut [i64]) {
        let n = self.len;
        if n == 0 { return; }
        for l in n..16 { (self.x[l], self.start[l], self.span[l]) = (self.x[0], self.start[0], self.span[0]); }
        let mut base = self.start;
        let mut size = self.span;
        while size.iter().any(|&s| s > 1) {
            for l in 0..16 {
                let half = size[l] / 2;
                base[l] = std::hint::select_unpredictable(hay[base[l] + half].word() < self.x[l], base[l] + half, base[l]);
                size[l] -= half;
            }
        }
        for l in 0..n {
            let (s, end, x) = (self.start[l], self.start[l] + self.span[l], self.x[l]);
            let a = base[l] + (hay[base[l]].word() < x) as usize;
            let mut z = a;
            survey::gallop(&mut z, end, |j| hay[j].word() <= x);
            lo[self.k[l]] = (a - s) as i64;
            hi[self.k[l]] = (z - s) as i64;
        }
        self.len = 0;
    }
}
