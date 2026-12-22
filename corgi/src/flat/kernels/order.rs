//! Family 5: order. Sorting, top-k, runs of equal elements, search, the content hash, and keyed
//! reductions.
//!
//! Sorting goes a column at a time (see `sort`): each kind of node sorts its own rows within
//! runs that the columns before it left, and hands its parts the same task. Comparing two sorted
//! values (survey, find) also goes a column at a time, narrowing ranges of one side in the other,
//! and reads both where they are.
//!
//! This file holds the ops and the host entry points, which compose the parts, each a module:
//! - `sort` orders a node's rows;
//! - `differ` tells whether pairs of rows are equal, for group bounds;
//! - `survey` merges two sorted values, and finds rows in sorted rows;
//! - `hash` is the content hash, through `foldhash`;
//! - `scatter` is the keyed reductions, on the hash and `differ`.

use crate::flat::col::{key, ColData, ColRef, Ints, Kind, Off};
use crate::flat::heap::path::Path;
use crate::flat::heap::{Ends, Heap, NodeKind, MISS, V};
use crate::{Red, Run};
use sort::{Prune, Ties};

/// The sign bit. An integer's order word is its bits with the sign bit flipped, so that unsigned
/// order on words is signed order on integers; a float's is its key ([`key`]).
const SIGN: u64 = 1 << 63;

/// Bind `$w` to the order word of a leaf column's element (integers at any width and base compare
/// as integers), and evaluate `$body`: the storage is matched once, outside any loop.
macro_rules! with_words {
    ($c:expr, |$w:ident| $body:expr) => {
        match $c {
            $crate::flat::col::ColRef::Int(r) => { let base = r.base; $crate::flat::col::with_offs!(r.offs, |s| { let $w = |i: usize| base.wrapping_add($crate::flat::col::Off::get(s[i]) as i64) as u64 ^ $crate::flat::kernels::order::SIGN; $body }) }
            $crate::flat::col::ColRef::F64(s) => { let $w = |i: usize| $crate::flat::col::key(s[i]); $body }
        }
    };
}

/// The order word of zero in a leaf of `kind`: what a miss reads as.
fn zero_word(kind: Kind) -> u64 {
    if kind == Kind::F64 { key(0.0) } else { SIGN }
}

mod blocks;
mod differ;
mod foldhash;
mod hash;
mod scatter;
mod side;
mod sort;
mod survey;

pub(super) use differ::Pairs;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum OrderOp {
    SortBy,
    SortLimit(usize),
    Adjacent,
    Find,
    /// `(keys, values)` → each row's `(key, total)` per distinct key (corgi's `scatter_<op>`).
    // Unreachable until scatter_<op> is surfaced (follow-up to value-at-rest PR 1).
    #[allow(dead_code)]
    Scatter(Red),
    Hash,
}

impl<'a> Heap<'a> {
    /// The shape rule of each op, read from the operand's headers (see `check_wise`).
    pub(crate) fn check_order(&self, op: &OrderOp, x: &V) -> Result<(), crate::flat::heap::TypeError> {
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
    pub(crate) fn apply_order(&mut self, op: &OrderOp, x: V) -> V {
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
    /// permutation, and where each run of equal rows starts. Used for a host's segmented arrangement sort.
    pub(crate) fn sort_rows(&mut self, v: &V, ends: Ends) -> (Vec<usize>, Vec<bool>) {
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
        let m = ends.total();
        // Rows already in order move nothing: a read of the leading leaf says so, and the sorted
        // rows are the node itself.
        if let Some(starts) = self.rows_in_order(n, ends) {
            let sorted = emit.then(|| self.handle(n));
            return ((0..m).collect(), starts, sorted);
        }
        // A position's label is where its run starts: each segment holding rows is a run, and
        // those of more than one row are what the sort is given.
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

    /// Where each run of equal rows starts, if every segment of `ends` over node `n`'s rows is
    /// already in order; `None` at the first pair out of order, or for a node not read here.
    ///
    /// Order is read from the leading leaf: the node itself, or a product's first field down to a
    /// leaf. A leaf must not descend, and equal neighbours form a run. Below a product of more than
    /// one field the leading leaf must strictly ascend, since later fields could reorder equal
    /// leading values; every row is then its own run. The check is one read, stopping at the first
    /// failure; a leaf with runs is read once more to find them.
    fn rows_in_order(&self, n: usize, ends: &Ends) -> Option<Vec<bool>> {
        let (mut x, mut strict) = (n, false);
        let col = loop {
            match self.hdrs[x].kind {
                NodeKind::Prod { start, n: k } if k > 0 => { strict |= k > 1; x = self.kids[start]; }
                NodeKind::Leaf { col, .. } if col != crate::flat::heap::NONE => break col,
                _ => return None,
            }
        };
        match self.col(col) {
            // A frame's offsets order as its integers do.
            ColRef::Int(r) => crate::flat::col::with_offs!(r.offs, |w| in_order(w, ends, strict)),
            ColRef::F64(w) => in_order(w, ends, strict),
        }
    }

    /// The ends of the runs of equal neighbouring rows in `v`: the last is `v`'s row count. A
    /// host's run boundaries, on rows sorted, or grouped (as by hash),
    /// so that equal rows are next to each other.
    ///
    /// It needs equality only, not order: see `Heap::pairs_differ`.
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

    /// How two sorted values interleave, as maximal runs: rows of one
    /// side all below the other side's next row, or a class of rows equal on both sides.
    ///
    /// A column at a time, in place, with galloping merges: the work follows the runs reported,
    /// not the rows (see `survey`).
    pub fn survey(&mut self, a: &V, b: &V) -> Vec<Run> {
        self.survey_items(a, b).runs().collect()
    }

    /// [`Heap::survey`] as two columns, the rows each run takes from `a` and from `b`, in order: a
    /// run of one side's rows has zero for the other, and `(x, y)` is one value, on `x` rows of
    /// `a` and `y` of `b`. Where a run starts is the sum of those before it.
    /// Panics on a run of 2^32 rows or more.
    pub fn survey_counts(&mut self, a: &V, b: &V) -> (Vec<u32>, Vec<u32>) { self.survey_items(a, b).counts() }

    /// A stable order of each row's elements by key, rows kept in place, and the sorted keys.
    fn sort_by_key(&mut self, list: usize, k: usize) -> (Vec<usize>, Vec<bool>, V) {
        let ends: Vec<i64> = self.ends(list).iter().map(|z| z as i64).collect();
        let (perm, starts, sorted) = self.sort_within(k, &Ends::wide(&ends), true);
        (perm, starts, sorted.unwrap())
    }

    /// `List<(K, V)>` → `List<(K, V, Int)>`: each row sorted by `K` (stable), `V` carried, and
    /// each element's run of equal keys, numbered densely over the whole column.
    pub(crate) fn sort_by(&mut self, x: V) -> V {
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
    pub(crate) fn sort_limit(&mut self, x: V, k: usize) -> V {
        let e = self.elems_of(x.0);
        // Each row's elements sorted in place, only as far as its first k need: runs past them
        // are dropped as the sort forms them (see `sort_limited`). The sort keeps each row's
        // elements in the row's place, so a row's first k sorted elements are the first k
        // positions of its span, and only those are gathered.
        let ends: Vec<i64> = self.ends(x.0).iter().map(|z| z as i64).collect();
        let (perm, _, _) = self.sort_limited(e, &Ends::wide(&ends), false, Some(k));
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
    pub(crate) fn adjacent(&mut self, x: V) -> V {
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
        let col = self.leaf(ColData::mask(mask));
        let out = self.list_like(x.0, col);
        self.release(x);
        out
    }

    /// `(needles, haystack)`, both lists: each needle's equal range `(lo, hi)` in its row of the
    /// sorted haystack, as positions in that row.
    ///
    /// The needles are sorted within their rows, and each row's needles surveyed against its row of
    /// the haystack, a column at a time (see `survey`).
    pub(crate) fn find(&mut self, x: V) -> V {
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
        let (perm, _, sorted) = self.sort_within(nel, &Ends::wide(&ends), true);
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

    /// `find` when both sides are lists of integer leaves or of float leaves, neither
    /// routed: each row's needles searched in its haystack row by batches of independent binary
    /// searches, so that a batch's loads are in flight together, or merged into it when they are
    /// sorted and dense (see [`find_rows`]). `None` for anything else.
    fn find_leaves(&self, nd: &V, hs: &V) -> Option<(Vec<i64>, Vec<i64>)> {
        let NodeKind::List { elems: ne, .. } = self.hdrs[nd.0].kind else { return None };
        let NodeKind::List { elems: he, .. } = self.hdrs[hs.0].kind else { return None };
        let col = |n: usize| match self.hdrs[n].kind {
            NodeKind::Leaf { col, .. } if col != crate::flat::heap::NONE => Some(self.col(col)),
            _ => None,
        };
        let (nends, hends) = (self.ends(nd.0), self.ends(hs.0));
        match (col(ne)?, col(he)?) {
            // Integers in one frame compare by their offsets; others by their order words,
            // the haystack's made as each probe reads it and the needles' in one pass.
            (ColRef::Int(n), ColRef::Int(h)) if n.same_frame(h) => {
                let nw: Vec<u64> = crate::flat::col::with_offs!(n.offs, |s| s.iter().map(|x| x.get()).collect());
                Some(crate::flat::col::with_offs!(h.offs, |hv| find_rows(&nends, &hends, &nw, hv, |x| x.get())))
            }
            (ColRef::Int(n), ColRef::Int(h)) => {
                let nw: Vec<u64> = ColRef::Int(n).map_ints(|x| x as u64 ^ SIGN);
                let hb = h.base;
                Some(crate::flat::col::with_offs!(h.offs, |hv| find_rows(&nends, &hends, &nw, hv, |x| hb.wrapping_add(x.get() as i64) as u64 ^ SIGN)))
            }
            (ColRef::F64(nv), ColRef::F64(hv)) => {
                let nw: Vec<u64> = nv.iter().map(|&x| key(x)).collect();
                Some(find_rows(&nends, &hends, &nw, hv, key))
            }
            _ => None,
        }
    }

    /// Logical hashes in row order.
    pub fn row_hashes(&mut self, x: &V) -> Vec<u64> { self.hash_node(x.0) }

    /// The content hash of each row: leaves by their words, products field
    /// by field, sums tag then payload, lists by length and elements (lists of leaves as bytes
    /// or words, through foldhash).
    pub(crate) fn hash_rows(&mut self, x: V) -> V {
        let h = self.row_hashes(&x);
        self.release(x);
        // Hashes take every bit, so no pass for bounds.
        self.leaf(ColData::ints(Ints::wide(h.into_iter().map(|w| w as i64).collect(), i64::MIN, i64::MAX)))
    }
}

/// Every needle's `(lo, hi)` in its row of the haystack, relative to the row: whole groups of a
/// row's needles share its span; the rest wait in a batch that takes needles from many rows.
///
/// A long haystack row whose needles are in order and nearly as many distinct values as it has
/// positions (see [`merged`]) is merged into instead: one walk that gallops from each needle's
/// range to the next, so the needles read the haystack about once. Checking the order and counting
/// the distinct needles is one pass over the row's needles, made only when their count could pass.
///
/// Needles come as order words `nv`; the haystack's elements are read as order words by `hw`.
fn find_rows<H: Copy>(nends: &Ends, hends: &Ends, nv: &[u64], hv: &[H], hw: impl Fn(H) -> u64 + Copy) -> (Vec<i64>, Vec<i64>) {
    let (mut lo, mut hi) = (vec![0i64; nv.len()], vec![0i64; nv.len()]);
    let mut batch = Batch { len: 0, k: [0; 16], x: [0; 16], start: [0; 16], span: [0; 16] };
    let mut a = 0;
    for (r, z) in nends.iter().enumerate() {
        let (s, e) = (hends.start(r), hends.end(r));
        if s < e {
            let row = &hv[s..e];
            let xs = &nv[a..z];
            if merged(row.len(), xs.len()) && distinct_in_order(xs).is_some_and(|d| merged(row.len(), d)) {
                merge(row, xs, hw, &mut lo[a..z], &mut hi[a..z]);
                a = z;
                continue;
            }
            let mut k = a;
            while k + 16 <= z {
                group(row, &nv[k..k + 16], hw, &mut lo[k..k + 16], &mut hi[k..k + 16]);
                k += 16;
            }
            for (j, &x) in nv[k..z].iter().enumerate() {
                batch.push(k + j, x, s, e - s);
                if batch.len == 16 { batch.flush(hv, hw, &mut lo, &mut hi); }
            }
        }
        a = z;
    }
    batch.flush(hv, hw, &mut lo, &mut hi);
    (lo, hi)
}

/// [`Heap::rows_in_order`] on one column `w`, by order words: each segment of `ends` must not descend
/// (with `strict`, must ascend). Where each run of equal words starts, or `None` at the first failure.
/// The check reads only, so input that fails late costs one read of the column; the runs are
/// written after it passes, in a second read, needed only for a leaf with a segment of more than one
/// row (otherwise every row starts a run).
fn in_order<T: Word>(w: &[T], ends: &Ends, strict: bool) -> Option<Vec<bool>> {
    let (mut a, mut long) = (0, false);
    for z in ends.iter() {
        if z > a + 1 {
            long = true;
            let ws = &w[a..z];
            let ok = if strict { ws.windows(2).all(|p| p[0].word() < p[1].word()) } else { ws.windows(2).all(|p| p[0].word() <= p[1].word()) };
            if !ok { return None; }
        }
        a = a.max(z);
    }
    let mut starts = vec![true; ends.total()];
    if !strict && long {
        let mut a = 0;
        for z in ends.iter() {
            for q in a + 1..z.max(a + 1) { starts[q] = w[q - 1].word() != w[q].word(); }
            a = a.max(z);
        }
    }
    Some(starts)
}

/// An element find searches by its order word: integers and bytes as they order, floats by the key
/// that orders them (as sort does: -0.0 before 0.0, NaNs at the ends).
/// An element's order word: offsets of one frame order as they are, floats by their keys.
trait Word: Copy { fn word(self) -> u64; }
impl<W: crate::flat::col::Off> Word for W { #[inline] fn word(self) -> u64 { self.get() } }
impl Word for f64 { #[inline] fn word(self) -> u64 { key(self) } }
impl Word for i64 { #[inline] fn word(self) -> u64 { self as u64 ^ SIGN } }

/// Whether a haystack row of `n` positions with `k` distinct needles in order is merged rather than
/// searched: at least [`MERGE_MIN_ROWS`] positions, and distinct needles for at least nine in ten
/// of them. Repeated needles do not count: needles drawn with repeats leave more of the haystack
/// between distinct ones, the gaps the merge pays for. Applied first to the count of needles, which
/// bounds the distinct count, to skip the pass that counts them.
///
/// Tuned, not a bound. A merge costs about the same per needle at every haystack length but grows
/// as needles thin out, since each needle's gallop over the rows it skips is a chain of dependent
/// probes; the batched search costs more per needle as the haystack grows past the caches.
/// Measured on 2^22 haystack positions split into rows, unique keys with random gaps, needles a
/// random subset of the keys, under mimalloc (2026-12-14), ns per needle, search against merge:
/// with needles for every position, 3.9 against 3.9 at rows of 2^10, 5.0 against 3.9 at 2^15 and
/// 9.3 against 4.0 at 2^22; with needles for half the positions, the search won at every length up
/// to 2^18 (5.6 against 9.3 there). Below 2^15 positions the merge never won by more than 10%.
fn merged(n: usize, k: usize) -> bool { n >= MERGE_MIN_ROWS && 10 * k >= 9 * n }

/// The number of distinct needles when they are in order (equal ones adjacent), or `None` at the
/// first that descends.
fn distinct_in_order(xs: &[u64]) -> Option<usize> {
    let mut d = (!xs.is_empty()) as usize;
    for w in xs.windows(2) {
        let (a, b) = (w[0], w[1]);
        if a > b { return None; }
        d += (a != b) as usize;
    }
    Some(d)
}

/// The shortest haystack row [`merged`] merges into.
const MERGE_MIN_ROWS: usize = 1 << 15;

/// The needles `xs` of one row, in order, merged into its haystack `row`: each needle's range starts
/// where the last one's ended, its start and end found by galloping, so a needle a few positions on
/// costs a few probes. Equal needles share one range.
fn merge<H: Copy>(row: &[H], xs: &[u64], hw: impl Fn(H) -> u64, lo: &mut [i64], hi: &mut [i64]) {
    let (mut p, mut i) = (0, 0);
    while i < xs.len() {
        let x = xs[i];
        survey::gallop(&mut p, row.len(), |j| hw(row[j]) < x);
        let mut q = p;
        survey::gallop(&mut q, row.len(), |j| hw(row[j]) <= x);
        let mut j = i;
        while j < xs.len() && xs[j] == x { (lo[j], hi[j]) = (p as i64, q as i64); j += 1; }
        (p, i) = (q, j);
    }
}

/// Sixteen needles of one row searched together in its haystack `row` (not empty): the same
/// halvings for every lane, each a select.
fn group<H: Copy>(row: &[H], xs: &[u64], hw: impl Fn(H) -> u64, lo: &mut [i64], hi: &mut [i64]) {
    let x: [u64; 16] = std::array::from_fn(|l| xs[l]);
    let mut b = [0usize; 16];
    let mut size = row.len();
    while size > 1 {
        let half = size / 2;
        for l in 0..16 { b[l] = std::hint::select_unpredictable(hw(row[b[l] + half]) < x[l], b[l] + half, b[l]); }
        size -= half;
    }
    for l in 0..16 {
        let a = b[l] + (hw(row[b[l]]) < x[l]) as usize;
        let mut z = a;
        survey::gallop(&mut z, row.len(), |j| hw(row[j]) <= x[l]);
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
    fn flush<H: Copy>(&mut self, hay: &[H], hw: impl Fn(H) -> u64, lo: &mut [i64], hi: &mut [i64]) {
        let n = self.len;
        if n == 0 { return; }
        for l in n..16 { (self.x[l], self.start[l], self.span[l]) = (self.x[0], self.start[0], self.span[0]); }
        let mut base = self.start;
        let mut size = self.span;
        while size.iter().any(|&s| s > 1) {
            for l in 0..16 {
                let half = size[l] / 2;
                base[l] = std::hint::select_unpredictable(hw(hay[base[l] + half]) < self.x[l], base[l] + half, base[l]);
                size[l] -= half;
            }
        }
        for l in 0..n {
            let (s, end, x) = (self.start[l], self.start[l] + self.span[l], self.x[l]);
            let a = base[l] + (hw(hay[base[l]]) < x) as usize;
            let mut z = a;
            survey::gallop(&mut z, end, |j| hw(hay[j]) <= x);
            lo[self.k[l]] = (a - s) as i64;
            hi[self.k[l]] = (z - s) as i64;
        }
        self.len = 0;
    }
}
