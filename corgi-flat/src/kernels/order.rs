//! Family 5: order. Sorting, top-k, runs of equal elements, search, and the content hash.
//!
//! Sorting goes a column at a time (see [`sort`]): each kind of node sorts its own rows within
//! runs that the columns before it left, and hands its parts the same task. Comparing two sorted
//! values (survey, find) also goes a column at a time, narrowing ranges of one side in the other,
//! and reads both where they are.
//!
//! The file holds three parts, each a module: [`sort`] orders a node's rows, [`survey`] merges
//! two sorted values and finds rows in sorted rows, and [`hash`] is the content hash. The ops and the host entry points, at the top, compose them.

use crate::col::{ColData, ColRef};
use crate::with_ints;
use crate::heap::path::Path;
use crate::heap::{Ends, Heap, NodeKind, MISS, NONE, V};
use sort::{Prune, Ties};

/// Bind `$w` to the order word of a leaf column's element (integers at either width compare as
/// integers), and evaluate `$body`: the storage is matched once, outside any loop.
macro_rules! with_words {
    ($c:expr, |$w:ident| $body:expr) => {
        match $c {
            $crate::col::ColRef::I64(s) => { let $w = |i: usize| s[i] as u64 ^ (1 << 63); $body }
            $crate::col::ColRef::U8(s) => { let $w = |i: usize| s[i] as u64 ^ (1 << 63); $body }
            $crate::col::ColRef::F64(s) => { let $w = |i: usize| $crate::col::key(s[i]); $body }
            $crate::col::ColRef::Affine(f) => { let $w = |i: usize| f.at(i) as u64 ^ (1 << 63); $body }
        }
    };
}

mod foldhash;
mod scatter;
mod survey;

/// The pairs of rows [`Heap::pairs_differ`] compares: pair `k` is rows `(k, k + 1)` of the node
/// (neighbours, for group bounds), or `(a[k], b[k])`.
#[derive(Clone, Copy)]
pub(crate) enum Pairs<'p> {
    Adjacent,
    Explicit(&'p [usize], &'p [usize]),
}

impl Pairs<'_> {
    #[inline]
    fn a(&self, k: usize) -> usize { match self { Pairs::Adjacent => k, Pairs::Explicit(a, _) => a[k] } }
    #[inline]
    fn b(&self, k: usize) -> usize { match self { Pairs::Adjacent => k + 1, Pairs::Explicit(_, b) => b[k] } }
}

/// Marks `d[k]` where element `k + 1` of `s` differs from element `k`: one pass, no branch per row.
fn mark<T: PartialEq>(d: &mut [u8], s: &[T]) {
    for (d, w) in d.iter_mut().zip(s.windows(2)) { *d |= (w[0] != w[1]) as u8; }
}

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
    pub(crate) fn sort_limited(&mut self, n: usize, ends: &Ends, emit: bool, limit: Option<usize>) -> (Vec<usize>, Vec<bool>, Option<V>) {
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

    /// Marks `d[k]` where the two rows of pair `k` of node `n` differ, leaving it as it was where
    /// they are equal. Equality only, a column at a time: a leaf compares its pairs in one pass;
    /// a product, field by field; a sum, its tags, then each lane at the offsets of the pairs
    /// still equal and of that tag; a list, its lengths, then rows of leaves as slices, and other
    /// rows position by position over the pairs still equal, so a pair is read only up to its
    /// first difference. A route maps its pairs through its positions. A miss (a row that does
    /// not exist) reads as its type's default.
    pub(crate) fn pairs_differ(&self, n: usize, pairs: Pairs, d: &mut [u8]) {
        let (a, b) = (|k: usize| pairs.a(k), |k: usize| pairs.b(k));
        match self.hdrs[n].kind {
            NodeKind::Select { base, positions } => {
                let pos = self.positions(positions);
                let at = |r: usize| if r == MISS || r >= pos.len() { MISS } else { let x = pos.int(r); if x < 0 { MISS } else { x as usize } };
                let (na, nb): (Vec<usize>, Vec<usize>) = (0..d.len()).map(|k| (at(a(k)), at(b(k)))).unzip();
                self.pairs_differ(base, Pairs::Explicit(&na, &nb), d);
            }
            NodeKind::Leaf { col, .. } if col == NONE => {}
            NodeKind::Leaf { col, kind } => {
                let c = self.col(col);
                if let Pairs::Adjacent = pairs {
                    match c {
                        ColRef::I64(s) => mark(d, s),
                        ColRef::U8(s) => mark(d, s),
                        // Floats are equal when their order keys are (-0.0 is not 0.0, as in sort).
                        ColRef::F64(s) => for (dk, w) in d.iter_mut().zip(s.windows(2)) { *dk |= (crate::col::key(w[0]) != crate::col::key(w[1])) as u8; },
                        ColRef::Affine(f) => if f.b != 0 { d.fill(1) },
                    }
                    return;
                }
                let zero = if kind == crate::col::Kind::F64 { crate::col::key(0.0) } else { 1 << 63 };
                let len = c.len();
                with_words!(c, |w| {
                    let word = |r: usize| if r == MISS || r >= len { zero } else { w(r) };
                    for (k, dk) in d.iter_mut().enumerate() { *dk |= (word(a(k)) != word(b(k))) as u8; }
                });
            }
            NodeKind::Prod { start, n: f } => {
                for i in 0..f { self.pairs_differ(self.kids[start + i], pairs, d); }
            }
            NodeKind::Sum { start, n: lanes, tags, offs } if matches!(pairs, Pairs::Adjacent) && self.lanes_adjacent(n) => {
                // Neighbours of one tag sit next to each other in their lane (offsets rise by one
                // within each tag, and each lane holds exactly its tag's rows): a pair of
                // neighbours of tag `l` at offsets `o, o + 1` is lane `l`'s neighbour pair `o`,
                // so each lane compares its own neighbours in one pass, and the sum reads them off.
                let (t, o) = (self.col(tags), self.col(offs));
                let mut lane_d: Vec<Vec<u8>> = Vec::with_capacity(lanes);
                for l in 0..lanes {
                    let kid = self.kids[start + l];
                    let mut ld = vec![0u8; self.hdrs[kid].rows.saturating_sub(1)];
                    if !ld.is_empty() { self.pairs_differ(kid, Pairs::Adjacent, &mut ld); }
                    lane_d.push(ld);
                }
                with_ints!(t, |tf| with_ints!(o, |of| for (k, dk) in d.iter_mut().enumerate() {
                    let (x, y) = (tf(k), tf(k + 1));
                    *dk |= if x != y { 1 } else { lane_d[x as usize][of(k) as usize] };
                }));
            }
            NodeKind::Sum { start, n: lanes, tags, offs } => {
                // Each pair's two tags and offsets, read once at each storage (a miss: lane 0, at
                // its default).
                let rows = self.hdrs[n].rows;
                let read = |c: usize| { let c = self.col(c); with_ints!(c, |f| (0..d.len()).map(|k| {
                    let at = |r: usize| if r == MISS || r >= rows { None } else { Some(f(r) as usize) };
                    (at(a(k)), at(b(k)))
                }).collect::<Vec<_>>()) };
                let (tg, of) = (read(tags), read(offs));
                let tag = |x: Option<usize>| x.unwrap_or(0);
                for (dk, &(x, y)) in d.iter_mut().zip(&tg) { *dk |= (tag(x) != tag(y)) as u8; }
                for l in 0..lanes {
                    let live: Vec<usize> = (0..d.len()).filter(|&k| d[k] == 0 && tag(tg[k].0) == l).collect();
                    if live.is_empty() { continue; }
                    let (la, lb): (Vec<usize>, Vec<usize>) = live.iter().map(|&k| (of[k].0.unwrap_or(MISS), of[k].1.unwrap_or(MISS))).unzip();
                    let mut sub = vec![0u8; live.len()];
                    self.pairs_differ(self.kids[start + l], Pairs::Explicit(&la, &lb), &mut sub);
                    for (&k, s) in live.iter().zip(sub) { d[k] |= s; }
                }
            }
            NodeKind::List { elems, .. } => {
                let e = self.ends(n);
                let span = |r: usize| if r == MISS || r >= e.rows() { (0, 0) } else { (e.start(r), e.end(r)) };
                let len = |r: usize| { let (s, z) = span(r); z - s };
                if let NodeKind::Leaf { col, .. } = self.hdrs[elems].kind {
                    // Rows of leaves: compared as two slices, or word by word, which compares
                    // their lengths too; rows of a leaf with no column, by length alone.
                    if col == NONE {
                        for (k, dk) in d.iter_mut().enumerate() { *dk |= (len(a(k)) != len(b(k))) as u8; }
                        return;
                    }
                    // Neighbours: each row against the one before, with no pairs or misses to read.
                    if let Pairs::Adjacent = pairs {
                        fn neighbours<T: PartialEq>(d: &mut [u8], e: Ends, s: &[T]) {
                            for (k, dk) in d.iter_mut().enumerate() { *dk |= (s[e.start(k)..e.end(k)] != s[e.start(k + 1)..e.end(k + 1)]) as u8; }
                        }
                        match self.col(col) {
                            ColRef::I64(s) => return neighbours(d, e, s),
                            ColRef::U8(s) => return neighbours(d, e, s),
                            _ => {}
                        }
                    }
                    // The storage matched once, outside the loop over pairs.
                    fn slices<T: PartialEq>(d: &mut [u8], s: &[T], ab: impl Fn(usize) -> ((usize, usize), (usize, usize))) {
                        for (k, dk) in d.iter_mut().enumerate() {
                            if *dk == 0 { let (x, y) = ab(k); *dk = (s[x.0..x.1] != s[y.0..y.1]) as u8; }
                        }
                    }
                    let ab = |k: usize| (span(a(k)), span(b(k)));
                    match self.col(col) {
                        ColRef::I64(s) => slices(d, s, ab),
                        ColRef::U8(s) => slices(d, s, ab),
                        c => with_words!(c, |w| for (k, dk) in d.iter_mut().enumerate() {
                            if *dk == 0 { let (x, y) = ab(k); *dk = !(x.0..x.1).map(w).eq((y.0..y.1).map(w)) as u8; }
                        }),
                    }
                    return;
                }
                // Rows of anything else: lengths, then position by position over the pairs still
                // equal.
                for (k, dk) in d.iter_mut().enumerate() { *dk |= (len(a(k)) != len(b(k))) as u8; }
                let mut live: Vec<usize> = (0..d.len()).filter(|&k| d[k] == 0 && len(a(k)) > 0).collect();
                let mut p = 0;
                while !live.is_empty() {
                    let (pa, pb): (Vec<usize>, Vec<usize>) = live.iter().map(|&k| (span(a(k)).0 + p, span(b(k)).0 + p)).unzip();
                    let mut sub = vec![0u8; live.len()];
                    self.pairs_differ(elems, Pairs::Explicit(&pa, &pb), &mut sub);
                    for (&k, s) in live.iter().zip(&sub) { d[k] |= s; }
                    p += 1;
                    live.retain(|&k| d[k] == 0 && len(a(k)) > p);
                }
            }
        }
    }

    /// Whether sum `n`'s lanes hold exactly its rows of each tag, in row order: each row's
    /// offset is the number of rows before it with its tag. Gather and the other builders make
    /// sums this way; a check over the sum's rows, which group bounds reads anyway.
    fn lanes_adjacent(&self, n: usize) -> bool {
        let NodeKind::Sum { start, n: lanes, tags, offs } = self.hdrs[n].kind else { return false };
        let mut next = vec![0usize; lanes];
        let ok = with_ints!(self.col(tags), |tf| with_ints!(self.col(offs), |of| (0..self.hdrs[n].rows).all(|r| {
            let l = tf(r) as usize;
            let fits = l < lanes && of(r) as usize == next[l];
            if fits { next[l] += 1; }
            fits
        })));
        ok && (0..lanes).all(|l| self.hdrs[self.kids[start + l]].rows == next[l])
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

/// Sorting a column at a time, by the contract datatoad's column sort and corgi's `sort_indexed`
/// share: positions and their runs in, positions permuted within their runs and the runs refined
/// out. Each kind of node decides how it sorts; a product, a sum and a list hand their parts the
/// same contract, so the choices stay with the variant that makes them.
///
/// Positions are the state: `index[q]` is the entry at position `q`, naming a row of the node, and
/// `labels[q]` the position where `q`'s run starts. At the top an entry is the node's row; below a
/// sum's lane or a list's element position, a level is handed only the positions still tied, and
/// an entry `i` names row `at[i]` of the node, `at` being as long as the positions it was handed
/// (see [`At`]), so that a level reads its node only at those rows (DESIGN.md, the locality rule). The runs still to sort, those of more than one position, are
/// passed as ranges (`Ties`), so a sort's work is proportional to the positions still tied, not to
/// all of them. A sort permutes the positions of each run it is given among themselves, stably,
/// writes their labels, and returns the runs of more than one position left: positions whose rows
/// are equal on the column, still to be told apart by whatever follows.
mod sort {
    use crate::col::{key, Affine, ColData, ColRef};
    use crate::heap::{BoundsIn, Ends, Heap, NodeKind, MISS, NONE, V};

    const SIGN: u64 = 1 << 63;

    /// Runs of more than one position, as `(start, end)` position ranges, in no particular order:
    /// each run sorts on its own, so nothing needs them ascending.
    pub(super) type Ties = Vec<(usize, usize)>;

    /// Drops the runs that a sort limit makes moot (see [`Heap::sort_limited`]): applied to the
    /// runs each column leaves, at the top only, where runs are in the positions the limit counts.
    pub(crate) type Prune<'p> = Option<&'p dyn Fn(Ties) -> Ties>;

    /// The rows the entries of `index` name: entry `i` is row `at[i]` of the node, or with `None`
    /// row `i` itself (the top, where the positions are every row).
    type At<'r> = Option<&'r [usize]>;

    /// A field packed into a sort word: its node, its least word, and its bits.
    type Packed = (usize, u64, u32);

    /// Order words travelling with their rows.
    type Pairs = Vec<(u64, usize)>;

    impl<'a> Heap<'a> {
        /// Sort the positions of node `n` within the runs `ties`, its entries naming rows through
        /// `at` (see the module).
        pub(super) fn sort_node(&mut self, n: usize, at: At, labels: &mut [u64], index: &mut [usize], ties: Ties) -> Ties {
            self.sort_at(n, at, None, labels, index, ties, false, false).0
        }

        /// [`Heap::sort_node`], and with `emit` the rows at the sorted positions as a new node
        /// (count 1). A leaf's column comes out of its sort, from the words it sorted by, and a
        /// product's fields out of theirs; a field the sort did not reach, and a sum or a list of
        /// more than one element per row, are gathered by the final positions. Only the top
        /// emits, where `at` is `None`.
        ///
        /// With `last`, no column follows: the runs left need not be found, and come back empty.
        /// With `keep`, the runs each column leaves pass through it first (a sort limit's
        /// pruning; see [`Heap::sort_limited`]).
        #[allow(clippy::too_many_arguments)]
        pub(super) fn sort_at(&mut self, n: usize, at: At, keep: Prune, labels: &mut [u64], index: &mut [usize], ties: Ties, emit: bool, last: bool) -> (Ties, Option<V>) {
            debug_assert!(!emit || at.is_none());
            if ties.is_empty() { return (ties, emit.then(|| self.rows_at(n, index))); }
            // A route is read through its positions, not copied: each entry names the base row
            // the route's row does, and the base sorts at those rows. Copying it first would
            // read every element under it, where the sort reads only what tells rows apart; a
            // gather by the permutation makes a route again, so nothing later pays for the copy
            // either. A route that misses a row is copied (the copy holds the defaults).
            if let NodeKind::Select { base, positions } = self.hdrs[n].kind {
                let p = self.positions_of(positions);
                if !p.contains(&MISS) {
                    let rows: Vec<usize> = match at { None => p, Some(a) => a.iter().map(|&i| p[i]).collect() };
                    let (ties, _) = self.sort_at(base, Some(&rows), keep, labels, index, ties, false, last);
                    return (ties, emit.then(|| self.rows_at(n, index)));
                }
            }
            self.flat_node(n);
            match self.hdrs[n].kind {
                NodeKind::Leaf { col, .. } if col != NONE => {
                    let mut words = emit.then(Vec::new);
                    let ties = self.sort_leaf(col, at, labels, index, &ties, last, words.as_mut());
                    (ties, words.map(|w| self.leaf_of_words(col, w)))
                }
                NodeKind::Leaf { .. } => { label_runs(labels, &ties); (ties, emit.then(|| self.rows_at(n, index))) }
                NodeKind::Prod { .. } => {
                    // A product orders as the sequence of its fields with nested products spread out.
                    let mut kids = Vec::new();
                    self.fields(n, &mut kids);
                    let (ties, fields) = self.sort_prod(&kids, at, keep, labels, index, ties, emit, last);
                    (ties, emit.then(|| self.rebuild(n, &mut fields.into_iter())))
                }
                NodeKind::Sum { .. } => { let ties = self.sort_sum(n, at, keep, labels, index, ties); (ties, emit.then(|| self.rows_at(n, index))) }
                NodeKind::List { elems, .. } => {
                    if matches!(self.ends(n), Ends::Affine(f) if f.a == 1 && f.b == 1) {
                        // Row `r` is element `r`: the rows sort, and come out, as their elements.
                        let rows = index.len();
                        let (ties, sorted) = self.sort_at(elems, at, keep, labels, index, ties, emit, last);
                        return (ties, sorted.map(|e| self.list(BoundsIn::Stride { k: 1, rows }, e)));
                    }
                    let ties = self.sort_list(n, elems, at, keep, labels, index, ties, last);
                    (ties, emit.then(|| self.rows_at(n, index)))
                }
                NodeKind::Select { .. } => unreachable!("resolved above"),
            }
        }

        /// Rows `index` of node `n`, copied, as a new node.
        fn rows_at(&mut self, n: usize, index: &[usize]) -> V {
            let h = self.handle(n);
            let out = self.gather_copy(&[&h], &vec![0; index.len()], index);
            self.release(h);
            out
        }

        /// A leaf over order words, at the storage of column `col`.
        fn leaf_of_words(&mut self, col: usize, words: Vec<u64>) -> V {
            let data = match self.col(col) {
                ColRef::U8(_) => ColData::u8(words.into_iter().map(|w| w as u8).collect()),
                ColRef::F64(_) => ColData::f64(words.into_iter().map(|w| f64::from_bits(if w >> 63 == 1 { w ^ SIGN } else { !w })).collect()),
                ColRef::Affine(f) if f.b == 0 => return self.affine_leaf(Affine::constant(f.a, words.len())),
                ColRef::I64(_) | ColRef::Affine(_) => ColData::i64(words.into_iter().map(|w| (w ^ SIGN) as i64).collect()),
            };
            self.leaf(data)
        }

        /// Product `n` again, nested as it is, over `fields` (its leaves and other non-products,
        /// in the order [`Heap::fields`] lists them).
        fn rebuild(&mut self, n: usize, fields: &mut impl Iterator<Item = V>) -> V {
            let NodeKind::Prod { start, n: k } = self.hdrs[n].kind else { return fields.next().unwrap() };
            if k == 0 { return self.unit(self.hdrs[n].rows); }
            let kids: Vec<usize> = self.kids[start..start + k].to_vec();
            let parts: Vec<V> = kids.into_iter().map(|kid| self.rebuild(kid, fields)).collect();
            self.prod(parts)
        }

        /// Each row of `n`'s dense rank among its rows, sorted as one run.
        #[cfg(test)]
        pub(crate) fn ranks(&mut self, n: usize) -> Vec<u64> {
            let m = self.hdrs[n].rows;
            let (mut labels, mut index) = ((0..m as u64).collect::<Vec<_>>(), (0..m).collect::<Vec<_>>());
            let ties = if m > 1 { vec![(0, m)] } else { Vec::new() };
            self.sort_at(n, None, None, &mut labels, &mut index, ties, false, true);
            let (mut ranks, mut rank) = (vec![0; m], 0);
            for q in 0..m {
                if q > 0 && labels[q] as usize == q { rank += 1; }
                ranks[index[q]] = rank;
            }
            ranks
        }

        /// A leaf: by its order words, read at its storage (the storage matched once) at the rows
        /// the entries name. With `out`, also each position's word after the sort.
        #[allow(clippy::too_many_arguments)]
        fn sort_leaf(&self, col: usize, at: At, labels: &mut [u64], index: &mut [usize], ties: &[(usize, usize)], last: bool, out: Option<&mut Vec<u64>>) -> Ties {
            // `$w` the word at a row of the leaf, read at the row entry `i` names.
            macro_rules! go { ($w:expr) => { match at {
                None => by_words(labels, index, ties, last, |_, i| ($w)(i), out),
                Some(at) => by_words(labels, index, ties, last, |_, i| ($w)(at[i]), out),
            } } }
            match self.col(col) {
                ColRef::I64(s) => go!(|r: usize| s[r] as u64 ^ SIGN),
                ColRef::U8(s) => go!(|r: usize| s[r] as u64),
                ColRef::F64(s) => go!(|r: usize| key(s[r])),
                // A constant orders nothing; otherwise `a + b * r` orders as `r` does, or reversed.
                ColRef::Affine(f) if f.b == 0 => {
                    label_runs(labels, ties);
                    if let Some(out) = out { out.clear(); out.resize(index.len(), f.a as u64 ^ SIGN); }
                    ties.to_vec()
                }
                ColRef::Affine(f) => go!(|r: usize| f.at(r) as u64 ^ SIGN),
            }
        }

        /// The fields of product `n`, nested products spread out, in order.
        pub(super) fn fields(&mut self, n: usize, out: &mut Vec<usize>) {
            let NodeKind::Prod { start, n: k } = self.hdrs[n].kind else { unreachable!() };
            for i in 0..k {
                // A routed field stays one field, read through its route by `sort_at`; a routed
                // product orders as its fields do, so not spreading it changes no order. A route
                // that misses a row is resolved here, as `sort_at` would resolve it, so that the
                // fields listed are the fields `rebuild` finds.
                let kid = self.kids[start + i];
                if let NodeKind::Select { positions, .. } = self.hdrs[kid].kind {
                    if self.positions_of(positions).contains(&MISS) { self.flat_node(kid); }
                }
                if matches!(self.hdrs[kid].kind, NodeKind::Prod { .. }) { self.fields(kid, out) } else { out.push(kid) }
            }
        }

        /// A product: its fields in turn, each within the runs the fields before it left. Leaf
        /// fields next to each other whose values span few enough bits sort as one packed word.
        ///
        /// With `emit`, each field's rows in sorted order. A field's rows are final once it has
        /// sorted, since later fields move positions only among rows equal on it; fields left
        /// when nothing is tied are gathered by the final positions.
        #[allow(clippy::too_many_arguments)]
        fn sort_prod(&mut self, kids: &[usize], at: At, keep: Prune, labels: &mut [u64], index: &mut [usize], mut ties: Ties, emit: bool, last: bool) -> (Ties, Vec<V>) {
            let mut out: Vec<V> = Vec::new();
            // A product of no fields (unit) has all its rows equal: each run stays whole.
            if kids.is_empty() { label_runs(labels, &ties); }
            let mut i = 0;
            while i < kids.len() && !ties.is_empty() {
                match self.packed(&kids[i..], at, index) {
                    Some((words, fields)) => {
                        let mut sorted = emit.then(Vec::new);
                        ties = prune(keep, by_words(labels, index, &ties, last && i + fields.len() == kids.len(), |q, _| words[q], sorted.as_mut()));
                        if let Some(sorted) = sorted {
                            // Each field's words back out of the packed words, most significant first.
                            let mut shift = 64;
                            for &(kid, lo, bits) in &fields {
                                shift -= bits;
                                let mask = if bits == 0 { 0 } else { u64::MAX >> (64 - bits) };
                                let NodeKind::Leaf { col, .. } = self.hdrs[kid].kind else { unreachable!() };
                                let field = if col == NONE { self.rows_at(kid, index) } else {
                                    // A field of no bits is constant: its least word throughout.
                                    let w: Vec<u64> = if bits == 0 { vec![lo; sorted.len()] } else { sorted.iter().map(|&p| ((p >> shift) & mask) + lo).collect() };
                                    self.leaf_of_words(col, w)
                                };
                                out.push(field);
                            }
                        }
                        i += fields.len();
                    }
                    None => {
                        let (t, v) = self.sort_at(kids[i], at, keep, labels, index, ties, emit, last && i + 1 == kids.len());
                        ties = prune(keep, t);
                        out.extend(v);
                        i += 1;
                    }
                }
            }
            if emit { for &kid in &kids[i..] { let v = self.rows_at(kid, index); out.push(v); } }
            (ties, out)
        }

        /// The leaf fields leading `kids` packed into one word per position, most significant
        /// first, each taking the bits of its range over the rows at hand, as many as fit: the
        /// words, and each field's `(node, least word, bits)`. `None` unless that is two fields.
        fn packed(&mut self, kids: &[usize], at: At, index: &[usize]) -> Option<(Vec<u64>, Vec<Packed>)> {
            let mut fields: Vec<(Vec<u64>, u64, u32)> = Vec::new();
            let mut used = 0;
            for &kid in kids {
                // (A leaf is never a route: routing a leaf copies it. A route here is a field
                // that does not pack.)
                let NodeKind::Leaf { col, .. } = self.hdrs[kid].kind else { break };
                if col == NONE { fields.push((Vec::new(), 0, 0)); continue; }
                // `$w` the word at a row of the leaf, read at the row each entry names.
                macro_rules! go { ($w:expr) => { match at {
                    None => index.iter().map(|&i| ($w)(i)).collect(),
                    Some(at) => index.iter().map(|&i| ($w)(at[i])).collect(),
                } } }
                let words: Vec<u64> = match self.col(col) {
                    ColRef::I64(s) => go!(|r: usize| s[r] as u64 ^ SIGN),
                    ColRef::U8(s) => go!(|r: usize| s[r] as u64),
                    ColRef::F64(s) => go!(|r: usize| key(s[r])),
                    ColRef::Affine(f) => go!(|r: usize| f.at(r) as u64 ^ SIGN),
                };
                let (lo, hi) = words.iter().fold((u64::MAX, 0), |(a, b), &w| (a.min(w), b.max(w)));
                let bits = if words.is_empty() { 0 } else { 64 - (hi - lo).leading_zeros() };
                if used + bits > 64 { break; }
                used += bits;
                fields.push((words, lo, bits));
            }
            if fields.len() < 2 { return None; }
            let mut out = vec![0u64; index.len()];
            let mut shift = 64;
            for (words, lo, bits) in &fields {
                if *bits == 0 { continue; }
                shift -= bits;
                for (o, &w) in out.iter_mut().zip(words) { *o |= (w - lo) << shift; }
            }
            let meta = kids.iter().zip(&fields).map(|(&kid, (_, lo, bits))| (kid, *lo, *bits)).collect();
            Some((out, meta))
        }

        /// A sum: by tag, and then each lane within the runs whose rows carry its tag, through
        /// the rows' offsets into the lane.
        fn sort_sum(&mut self, n: usize, at: At, keep: Prune, labels: &mut [u64], index: &mut [usize], ties: Ties) -> Ties {
            let NodeKind::Sum { start, n: k, .. } = self.hdrs[n].kind else { unreachable!() };
            // The tag and lane offset at each entry: at the top every row's, otherwise those of
            // the rows `at` names, read there only.
            let (tags, offs) = match at { None => self.tag_columns(n), Some(at) => self.lanes_of(n, at) };
            let ties = prune(keep, by_words(labels, index, &ties, false, |_, i| tags[i] as u64, None));
            // Every run now holds one tag: each lane sorts the runs of its tag.
            let mut lanes: Vec<Ties> = vec![Vec::new(); k];
            for &(lo, hi) in &ties { lanes[tags[index[lo]]].push((lo, hi)); }
            let mut out = Vec::new();
            for (lane, runs) in lanes.into_iter().enumerate() {
                if runs.is_empty() { continue; }
                let kid = self.kids[start + lane];
                out.extend(self.sort_runs(kid, &runs, |i| offs[i], labels, index));
            }
            out
        }

        /// A list, lexicographically, a row that is a prefix of another first (rows of one element
        /// sort as their elements; see [`Heap::sort_at`]). Rows of leaves compare as slices; other
        /// rows one element position at a time.
        #[allow(clippy::too_many_arguments)]
        fn sort_list(&mut self, n: usize, elems: usize, at: At, keep: Prune, labels: &mut [u64], index: &mut [usize], ties: Ties, last: bool) -> Ties {
            // Each entry's span of elements: at the top every row's, from the ends, otherwise those
            // of the rows `at` names, read there only.
            match at {
                None => {
                    let ends = self.ends(n).to_vec();
                    self.sort_spans(elems, |r| (if r == 0 { 0 } else { ends[r - 1] }, ends[r]), keep, labels, index, ties, last)
                }
                Some(at) => {
                    let spans = self.spans_of(n, at);
                    self.sort_spans(elems, |i| spans[i], keep, labels, index, ties, last)
                }
            }
        }

        /// [`Heap::sort_list`], with `span(i)` the elements of node `elems` in the row entry `i` names.
        #[allow(clippy::too_many_arguments)]
        fn sort_spans(&mut self, elems: usize, span: impl Fn(usize) -> (usize, usize), keep: Prune, labels: &mut [u64], index: &mut [usize], ties: Ties, last: bool) -> Ties {
            let len = |i: usize| { let (a, z) = span(i); z - a };
            // Elements of one value decide nothing: rows order by their lengths.
            if self.one_value(elems) { return by_words(labels, index, &ties, last, |_, i| len(i) as u64, None); }
            match self.hdrs[elems].kind {
                // Rows of leaves, a slice per row: one radix pass per digit of the rows still tied,
                // a digit being seven bytes and a count for bytes, one element otherwise.
                NodeKind::Leaf { col, .. } => match self.col(col) {
                    ColRef::U8(s) => {
                        let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
                        while !active.is_empty() {
                            active = prune(keep, by_words(labels, index, &active, false, |_, i| { let (a, z) = span(i); window_key(&s[(a + p).min(z)..z]) }, None));
                            p += WINDOW;
                            // A run's rows agree on everything so far: they all go on, or all end here.
                            let (go, end): (Ties, Ties) = active.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
                            done.extend(end);
                            active = go;
                        }
                        done
                    }
                    ColRef::I64(s) => by_elements(keep, labels, index, ties, &len, &span, |e| s[e] as u64 ^ SIGN),
                    ColRef::F64(s) => by_elements(keep, labels, index, ties, &len, &span, |e| key(s[e])),
                    ColRef::Affine(f) => by_elements(keep, labels, index, ties, &len, &span, |e| f.at(e) as u64 ^ SIGN),
                },
                _ => {
                    let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
                    while !active.is_empty() {
                        // Rows that end here come first in their runs, and are equal to each other.
                        let runs = by_words(labels, index, &active, false, |_, i| (len(i) > p) as u64, None);
                        let (go, end): (Ties, Ties) = runs.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
                        done.extend(end);
                        active = if go.is_empty() { go } else { prune(keep, self.sort_runs(elems, &go, |i| span(i).0 + p, labels, index)) };
                        p += 1;
                    }
                    done
                }
            }
        }

        /// Whether node `n` holds one value only, so its rows are all equal: a leaf with no
        /// column, a unit, or a product of such fields.
        fn one_value(&mut self, n: usize) -> bool {
            match self.hdrs[n].kind {
                // A route's rows, and its misses (the defaults), are values of its base's type.
                NodeKind::Select { base, .. } => self.one_value(base),
                NodeKind::Leaf { col, .. } => col == NONE,
                NodeKind::Prod { start, n: k } => (start..start + k).all(|j| { let kid = self.kids[j]; self.one_value(kid) }),
                _ => false,
            }
        }

        /// Sort node `n` within the runs `runs` of these positions, the entry `i` at a position
        /// reading row `row(i)` of `n`. Hands `n` only the positions of `runs`, so everything here
        /// is sized by them, not by `n`. Returns the runs left tied.
        fn sort_runs(&mut self, n: usize, runs: &[(usize, usize)], row: impl Fn(usize) -> usize, labels: &mut [u64], index: &mut [usize]) -> Ties {
            let qs: Vec<usize> = runs.iter().flat_map(|&(lo, hi)| lo..hi).collect();
            // The entries at those positions, and the rows of `n` they read: `n`'s own entries are
            // `0 .. qs.len()`, entry `k` naming row `rows[k]` and standing for entry `entries[k]` here.
            let entries: Vec<usize> = qs.iter().map(|&q| index[q]).collect();
            let rows: Vec<usize> = entries.iter().map(|&i| row(i)).collect();
            // The runs in the positions of `qs`.
            let mut sub = Vec::with_capacity(runs.len());
            let mut at = 0;
            for &(lo, hi) in runs { sub.push((at, at + hi - lo)); at += hi - lo; }
            let mut sub_labels: Vec<u64> = (0..qs.len() as u64).collect();
            let mut sub_index: Vec<usize> = (0..qs.len()).collect();
            let sub = self.sort_node(n, Some(&rows), &mut sub_labels, &mut sub_index, sub);
            for (k, &q) in qs.iter().enumerate() {
                index[q] = entries[sub_index[k]];
                labels[q] = qs[sub_labels[k] as usize] as u64;
            }
            sub.into_iter().map(|(a, z)| (qs[a], qs[z - 1] + 1)).collect()
        }
    }

    /// How many bytes one pass over rows of bytes reads.
    const WINDOW: usize = 7;

    /// The digit of a row of bytes at its next `WINDOW` bytes, `rest` being what remains of it: those
    /// bytes, zero padded, in the high bytes, and in the low byte how many there were, or `WINDOW + 1`
    /// if more follow. Digits order as the rows do from here (a row that ends first is a prefix of
    /// the other, and has the smaller count); equal digits are rows that agree here and both go on,
    /// or are equal and both end here. Corgi's `window_key`.
    fn window_key(rest: &[u8]) -> u64 {
        let k = rest.len().min(WINDOW);
        let mut word = [0u8; 8];
        word[..k].copy_from_slice(&rest[..k]);
        u64::from_be_bytes(word) | rest.len().min(WINDOW + 1) as u64
    }

    /// Rows of leaves, lexicographically, one element position at a time over the runs still
    /// tied: rows that end at the position first, then the others by their element there,
    /// `word(e)` for element `e`.
    #[allow(clippy::too_many_arguments)]
    fn by_elements(keep: Prune, labels: &mut [u64], index: &mut [usize], ties: Ties, len: &impl Fn(usize) -> usize, span: &impl Fn(usize) -> (usize, usize), word: impl Fn(usize) -> u64) -> Ties {
        let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
        while !active.is_empty() {
            let runs = by_words(labels, index, &active, false, |_, r| (len(r) > p) as u64, None);
            let (go, end): (Ties, Ties) = runs.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
            done.extend(end);
            active = prune(keep, by_words(labels, index, &go, false, |_, r| word(span(r).0 + p), None));
            p += 1;
        }
        done
    }

    /// The runs `ties` less those `keep` drops.
    fn prune(keep: Prune, ties: Ties) -> Ties {
        match keep { Some(f) => f(ties), None => ties }
    }

    /// Label each of `runs` as one run: each position's label its run's start.
    fn label_runs(labels: &mut [u64], runs: &[(usize, usize)]) {
        for &(lo, hi) in runs { labels[lo..hi].fill(lo as u64); }
    }

    /// Sort each of the runs `ties` by a word per position, `word(q, index[q])` read before
    /// anything moves, and label the runs it splits into; returns those of more than one
    /// position. Stable. A run already in order moves nothing; up to a few hundred rows sort by
    /// the standard stable sort (measured faster than a hand-written insertion sort for short
    /// runs), more by a least significant digit radix sort over the bytes that vary.
    ///
    /// With `out`, also each position's word after the sort: the sorted column, as words.
    ///
    /// With `last`, nothing follows to tell tied positions apart, so the runs left are not
    /// collected (the labels still are), and the result is empty.
    fn by_words(labels: &mut [u64], index: &mut [usize], ties: &[(usize, usize)], last: bool, word: impl Fn(usize, usize) -> u64, mut out: Option<&mut Vec<u64>>) -> Ties {
        if let Some(out) = out.as_deref_mut() { out.clear(); out.extend((0..index.len()).map(|q| word(q, index[q]))); }
        // `(word, row)` pairs: rows travel with their words, so nothing is read back through positions.
        let (mut pairs, mut scratch): (Pairs, Pairs) = (Vec::new(), Vec::new());
        let (mut left, mut buf) = (Vec::new(), Vec::new());
        for &(lo, hi) in ties {
            pairs.clear();
            pairs.extend((lo..hi).map(|q| (word(q, index[q]), index[q])));
            if !pairs.windows(2).all(|w| w[0].0 <= w[1].0) {
                if pairs.len() <= 256 {
                    pairs.sort_by_key(|p| p.0);
                } else {
                    radix(&mut pairs, &mut scratch);
                }
                for (slot, &(_, r)) in index[lo..hi].iter_mut().zip(&pairs) { *slot = r; }
            }
            // Labels and the runs left, without a branch on the data: each position closes a
            // candidate run, kept when the word changed there and the run holds more than one.
            let mut start = lo;
            labels[lo] = lo as u64;
            if last {
                for k in 1..hi - lo {
                    let q = lo + k;
                    start = if pairs[k].0 != pairs[k - 1].0 { q } else { start };
                    labels[q] = start as u64;
                }
            } else {
                // Kept runs hold two or more positions, so at most half as many as positions.
                if buf.len() < (hi - lo) / 2 + 1 { buf.resize((hi - lo) / 2 + 1, (0, 0)); }
                let mut n = 0;
                for k in 1..hi - lo {
                    let q = lo + k;
                    let differs = pairs[k].0 != pairs[k - 1].0;
                    buf[n] = (start, q);
                    n += (differs & (q - start > 1)) as usize;
                    start = if differs { q } else { start };
                    labels[q] = start as u64;
                }
                left.extend_from_slice(&buf[..n]);
                if hi - start > 1 { left.push((start, hi)); }
            }
            if let Some(out) = out.as_deref_mut() { for (o, &(w, _)) in out[lo..hi].iter_mut().zip(&pairs) { *o = w; } }
        }
        left
    }

    /// Sort `(word, row)` pairs by word, stably: a least significant digit radix sort over the
    /// bytes that vary. The rows travel with their words, so each pass reads in order.
    fn radix(pairs: &mut Vec<(u64, usize)>, next: &mut Vec<(u64, usize)>) {
        let n = pairs.len();
        let mut counts = [[0usize; 256]; 8];
        for &(k, _) in pairs.iter() { for (b, c) in counts.iter_mut().enumerate() { c[((k >> (8 * b)) & 0xff) as usize] += 1; } }
        next.clear();
        next.resize(n, (0, 0));
        for (b, c) in counts.iter_mut().enumerate() {
            if c.contains(&n) { continue; } // one value in this byte: nothing to move
            let mut at = 0;
            for x in c.iter_mut() { let k = *x; *x = at; at += k; }
            for &(k, r) in pairs.iter() {
                let d = ((k >> (8 * b)) & 0xff) as usize;
                next[c[d]] = (k, r);
                c[d] += 1;
            }
            std::mem::swap(pairs, next);
        }
    }
}


/// The content hash, identical to corgi's.
mod hash {
    use crate::col::{key, ColRef};
    use crate::heap::{Heap, NodeKind, NONE};
    use super::foldhash;

    impl<'a> Heap<'a> {
        pub(super) fn hash_node(&mut self, n: usize) -> Vec<u64> {
            self.flat_node(n);
            let rows = self.hdrs[n].rows;
            match self.hdrs[n].kind {
                NodeKind::Leaf { .. } => self.leaf_words(n).into_iter().map(mix64).collect(),
                NodeKind::Prod { n: 0, .. } => vec![UNIT; rows],
                NodeKind::Prod { start, n: k } => {
                    let mut acc = vec![PROD; rows];
                    for i in 0..k {
                        let c = self.kids[start + i];
                        let hs = if matches!(self.hdrs[c].kind, NodeKind::Prod { n: 0, .. }) { vec![UNIT; rows] } else { self.hash_node(c) };
                        for (a, x) in acc.iter_mut().zip(hs) { *a = combine(*a, x); }
                    }
                    acc
                }
                NodeKind::Sum { start, n: k, .. } => {
                    let lanes: Vec<Vec<u64>> = (0..k).map(|l| self.hash_node(self.kids[start + l])).collect();
                    let (ts, os) = self.lanes_of(n, &(0..rows).collect::<Vec<_>>());
                    ts.iter().zip(&os).map(|(&t, &o)| combine(combine(SUM, t as u64), lanes[t][o])).collect()
                }
                NodeKind::List { elems, .. } => {
                    self.flat_node(elems);
                    if let NodeKind::Leaf { col, .. } = self.hdrs[elems].kind {
                        let ends = self.ends(n);
                        // Rows of bytes, and rows of words held as `i64`, are hashed where they are.
                        let mut a = 0;
                        match (col != NONE).then(|| self.col(col)) {
                            Some(ColRef::U8(bytes)) => return ends.iter().map(|z| { let h = foldhash::hash(&bytes[a..z], LIST); a = z; h }).collect(),
                            Some(ColRef::I64(xs)) => {
                                let mut buf = Vec::new();
                                return ends.iter().map(|z| {
                                    let row = &xs[a..z];
                                    a = z;
                                    if row.iter().all(|&x| (x as u64) <= 255) {
                                        buf.clear();
                                        buf.extend(row.iter().map(|&x| x as u8));
                                        foldhash::hash(&buf, LIST)
                                    } else if cfg!(target_endian = "little") {
                                        // corgi hashes words as their little-endian bytes: the row
                                        // in place, on a little-endian machine.
                                        foldhash::hash(bytemuck::cast_slice(row), WORDS)
                                    } else {
                                        buf.clear();
                                        buf.extend(row.iter().flat_map(|&x| x.to_le_bytes()));
                                        foldhash::hash(&buf, WORDS)
                                    }
                                }).collect();
                            }
                            _ => {}
                        }
                        // Floats (by their keys), affine and empty columns, as words.
                        let words = self.leaf_words(elems);
                        let mut buf = Vec::new();
                        ends.iter().map(|z| {
                            let row = &words[a..z];
                            a = z;
                            let is_bytes = row.iter().all(|&x| x <= 255);
                            buf.clear();
                            if is_bytes { buf.extend(row.iter().map(|&x| x as u8)); } else { buf.extend(row.iter().flat_map(|&x| x.to_le_bytes())); }
                            foldhash::hash(&buf, if is_bytes { LIST } else { WORDS })
                        }).collect()
                    } else {
                        let ch = self.hash_node(elems);
                        let ends = self.ends(n);
                        let mut a = 0;
                        ends.iter().map(|z| { let h = ch[a..z].iter().fold(combine(LIST, (z - a) as u64), |p, &x| combine(p, x)); a = z; h }).collect()
                    }
                }
                NodeKind::Select { .. } => unreachable!("resolved above"),
            }
        }

        /// A leaf's elements as the words corgi hashes: integers as their bits, floats by their keys.
        fn leaf_words(&self, n: usize) -> Vec<u64> {
            match self.hdrs[n].kind {
                NodeKind::Leaf { col, .. } if col == NONE => Vec::new(),
                NodeKind::Leaf { col, .. } => match self.col(col) {
                    ColRef::I64(s) => s.iter().map(|&x| x as u64).collect(),
                    ColRef::U8(s) => s.iter().map(|&x| x as u64).collect(),
                    ColRef::Affine(f) => (0..f.len).map(|i| f.at(i) as u64).collect(),
                    ColRef::F64(s) => s.iter().map(|&x| key(x)).collect(),
                },
                k => panic!("a leaf expected, found {k:?}"),
            }
        }
    }

    // corgi's hash constants (`src/hash.rs`): they pin the content ids.
    const PROD: u64 = 0x243f_6a88_85a3_08d3;
    const SUM: u64 = 0x1319_8a2e_0370_7344;
    const LIST: u64 = 0xa409_3822_299f_31d0;
    const UNIT: u64 = 0x082e_fa98_ec4e_6c89;
    const WORDS: u64 = 0x4528_21e6_38d0_1377;
    const K: u64 = 0x9e37_79b9_7f4a_7c15;

    fn mix64(mut z: u64) -> u64 {
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn combine(acc: u64, x: u64) -> u64 { (acc ^ mix64(x)).wrapping_mul(K) }
}
