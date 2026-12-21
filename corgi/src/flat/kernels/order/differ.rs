//! Whether pairs of rows are equal, a column at a time: the batched comparison behind group bounds
//! and scatter's check of its hash numbering. Equality only, not order (for order, see `wise`'s
//! `signs`).

use crate::flat::col::{key, ColRef, Kind};
use crate::flat::col::with_ints;
use crate::flat::heap::path::Step;
use crate::flat::heap::{with_offs, Ends, Heap, NodeKind, MISS, NONE};
use std::hint::select_unpredictable;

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

/// Marks `d[k]`, where it is not yet marked, if row `k + 1` of a list of leaves, rows `e` of
/// elements `s`, differs from row `k`. A pair already marked reads nothing: its elements are not
/// among those compared, and reading them would cost in the rows' lengths rather than in `C`.
fn neighbours<T: PartialEq>(d: &mut [u8], e: Ends, s: &[T]) {
    slices(d, s, |k| ((e.start(k), e.end(k)), (e.start(k + 1), e.end(k + 1))));
}

/// Marks `d[k]`, where it is not yet marked, if the two spans of elements `s` that `ab(k)` names
/// differ.
///
/// Not a branch on whether a pair is marked: the pairs not yet marked are listed first, without a
/// branch, and only they read their spans. (The comparison of two spans still stops at their first
/// difference.) Reading spans for marked pairs too, compared as empty, measured 1.5 times slower
/// where an earlier field had marked most pairs.
fn slices<T: PartialEq>(d: &mut [u8], s: &[T], ab: impl Fn(usize) -> ((usize, usize), (usize, usize))) {
    for k in crate::flat::kernels::where_kept(d.len(), |k| d[k] == 0) {
        let (x, y) = ab(k);
        d[k] = (s[x.0..x.1] != s[y.0..y.1]) as u8;
    }
}

impl<'a> Heap<'a> {
    /// Marks `d[k]` where the two rows of pair `k` of node `n` differ, leaving it as it was where
    /// they are equal. Equality only, a column at a time: a leaf compares its pairs in one pass;
    /// a product, field by field; a sum, its tags, then each lane at the offsets of the pairs
    /// still equal and of that tag; a list, its lengths, then rows of leaves as slices, and other
    /// rows position by position over the pairs still equal, so a pair is read only up to its
    /// first difference. A route maps its pairs through its positions. A miss (a row that does
    /// not exist) reads as its type's default.
    pub(crate) fn pairs_differ(&self, n: usize, pairs: Pairs, d: &mut [u8]) {
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => assert!(d.is_empty()),
            NodeKind::Select { base, positions } => {
                let at = Step::At(self.positions(positions));
                let (na, nb): (Vec<usize>, Vec<usize>) = (0..d.len()).map(|k| (at.apply(pairs.a(k)), at.apply(pairs.b(k)))).unzip();
                self.pairs_differ(base, Pairs::Explicit(&na, &nb), d);
            }
            NodeKind::Leaf { col, .. } if col == NONE => {}
            NodeKind::Leaf { col, kind } => self.leaf_differ(col, kind, pairs, d),
            NodeKind::Prod { start, n: f } => {
                for i in 0..f { self.pairs_differ(self.kids[start + i], pairs, d); }
            }
            NodeKind::Sum { .. } => self.sum_differ(n, pairs, d),
            NodeKind::List { elems, .. } => self.list_differ(n, elems, pairs, d),
        }
    }

    /// [`Heap::pairs_differ`] for a leaf over column `col`.
    fn leaf_differ(&self, col: usize, kind: Kind, pairs: Pairs, d: &mut [u8]) {
        let c = self.col(col);
        if let Pairs::Adjacent = pairs {
            match c {
                ColRef::I64(s) => mark(d, s),
                ColRef::U8(s) => mark(d, s),
                // Floats are equal when their order keys are (-0.0 is not 0.0, as in sort).
                ColRef::F64(s) => for (dk, w) in d.iter_mut().zip(s.windows(2)) { *dk |= (key(w[0]) != key(w[1])) as u8; },
                ColRef::Const(_) => {}
            }
            return;
        }
        let zero = super::zero_word(kind);
        let len = c.len();
        with_words!(c, |w| {
            let word = |r: usize| if r == MISS || r >= len { zero } else { w(r) };
            for (k, dk) in d.iter_mut().enumerate() { *dk |= (word(pairs.a(k)) != word(pairs.b(k))) as u8; }
        });
    }

    /// [`Heap::pairs_differ`] for sum `n`.
    fn sum_differ(&self, n: usize, pairs: Pairs, d: &mut [u8]) {
        let NodeKind::Sum { start, n: lanes, tags, offs, in_order } = self.hdrs[n].kind else { unreachable!() };
        if matches!(pairs, Pairs::Adjacent) && in_order {
            // Neighbours of one tag sit next to each other in their lane (offsets rise by one
            // within each tag, and each lane holds exactly its tag's rows): a pair of
            // neighbours of tag `l` at offsets `o, o + 1` is lane `l`'s neighbour pair `o`,
            // so each lane compares its own neighbours in one pass, and the sum reads them off.
            // A lane's pair is compared only where it is a pair of the sum's neighbours not yet
            // marked: the others start marked, so a lane reads nothing for them.
            let t = self.col(tags);
            // Each lane's marks have one slot past its pairs, which a pair of two tags writes
            // instead of one of the lane's, so that no choice per pair is a branch; a lane's
            // offset `of(k)` is at most its rows less one, so reading it is always in bounds.
            let mut lane_d: Vec<Vec<u8>> = (0..lanes).map(|l| vec![1u8; self.hdrs[self.kids[start + l]].rows.max(1)]).collect();
            with_ints!(t, |tf| with_offs!(self, offs, |of| for (k, &dk) in d.iter().enumerate() {
                let (x, y) = (tf(k) as usize, tf(k + 1) as usize);
                let ld = &mut lane_d[x];
                let at = select_unpredictable(x == y, of(k), ld.len() - 1);
                ld[at] = select_unpredictable(x == y, dk, 1);
            }));
            for (l, ld) in lane_d.iter_mut().enumerate() {
                let pairs = ld.len() - 1;
                if pairs > 0 { self.pairs_differ(self.kids[start + l], Pairs::Adjacent, &mut ld[..pairs]); }
            }
            with_ints!(t, |tf| with_offs!(self, offs, |of| for (k, dk) in d.iter_mut().enumerate() {
                let (x, y) = (tf(k) as usize, tf(k + 1) as usize);
                *dk |= (x != y) as u8 | lane_d[x][of(k)];
            }));
            return;
        }
        // Each pair's two tags and offsets, read once at each storage (a miss: lane 0, at
        // its default).
        let rows = self.hdrs[n].rows;
        let read = |c: usize| { let c = self.col(c); with_ints!(c, |f| (0..d.len()).map(|k| {
            let at = |r: usize| if r == MISS || r >= rows { None } else { Some(f(r) as usize) };
            (at(pairs.a(k)), at(pairs.b(k)))
        }).collect::<Vec<_>>()) };
        let tg = read(tags);
        let of: Vec<_> = with_offs!(self, offs, |f| (0..d.len()).map(|k| {
            let at = |r: usize| if r == MISS || r >= rows { None } else { Some(f(r)) };
            (at(pairs.a(k)), at(pairs.b(k)))
        }).collect());
        let tag = |x: Option<usize>| x.unwrap_or(0);
        for (dk, &(x, y)) in d.iter_mut().zip(&tg) { *dk |= (tag(x) != tag(y)) as u8; }
        // The pairs not yet marked, grouped by their lane in one pass: each lane reads only its own.
        let unmarked = crate::flat::kernels::by_lane(d.len(), lanes, |k| std::hint::select_unpredictable(d[k] == 0, tag(tg[k].0), lanes), |k| k, false);
        for l in 0..lanes {
            let live = unmarked.lane(l);
            if live.is_empty() { continue; }
            let (la, lb): (Vec<usize>, Vec<usize>) = live.iter().map(|&k| (of[k].0.unwrap_or(MISS), of[k].1.unwrap_or(MISS))).unzip();
            let mut sub = vec![0u8; live.len()];
            self.pairs_differ(self.kids[start + l], Pairs::Explicit(&la, &lb), &mut sub);
            for (&k, s) in live.iter().zip(sub) { d[k] |= s; }
        }
    }

    /// [`Heap::pairs_differ`] for list `n`, whose elements are node `elems`.
    fn list_differ(&self, n: usize, elems: usize, pairs: Pairs, d: &mut [u8]) {
        let (a, b) = (|k: usize| pairs.a(k), |k: usize| pairs.b(k));
        let e = self.ends(n);
        let span = |r: usize| e.span(r);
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
                match self.col(col) {
                    ColRef::I64(s) => return neighbours(d, e, s),
                    ColRef::U8(s) => return neighbours(d, e, s),
                    _ => {}
                }
            }
            // The storage matched once, outside the loop over pairs.
            let ab = |k: usize| (span(a(k)), span(b(k)));
            match self.col(col) {
                ColRef::I64(s) => slices(d, s, ab),
                ColRef::U8(s) => slices(d, s, ab),
                c => with_words!(c, |w| for k in crate::flat::kernels::where_kept(d.len(), |k| d[k] == 0) {
                    // Only the pairs not yet marked, as in `slices`.
                    let (x, y) = ab(k);
                    d[k] = !(x.0..x.1).map(w).eq((y.0..y.1).map(w)) as u8;
                }),
            }
            return;
        }
        // Rows of anything else: lengths, then position by position over the pairs still
        // equal, in windows of positions (`by_windows`, as `signs` reads them).
        for (k, dk) in d.iter_mut().enumerate() { *dk |= (len(a(k)) != len(b(k))) as u8; }
        // Elements of one value decide nothing: the lengths were all there was to compare.
        if self.one_value(elems) { return; }
        let live = crate::flat::kernels::where_kept(d.len(), |k| (d[k] == 0) & (len(a(k)) > 0));
        crate::flat::kernels::by_windows(d, |k| (span(a(k)), span(b(k))), live, !self.holds_list(elems), |d, owner, pa, pb| {
            let mut sub = vec![0u8; owner.len()];
            self.pairs_differ(elems, Pairs::Explicit(pa, pb), &mut sub);
            for (&k, s) in owner.iter().zip(&sub) { d[k] |= s; }
        }, |d, k, ended| (d[k] == 0) & !ended);
    }
}
