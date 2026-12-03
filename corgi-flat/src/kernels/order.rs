//! Family 5: order. Sorting, top-k, runs of equal elements, search, and the content hash.
//!
//! Sorting goes a column at a time (see [`sort`]): each kind of node sorts its own rows within
//! runs that the columns before it left, and hands its parts the same task. Comparing two values
//! (survey, find) ranks the rows of a copy of both with that sort.
//!
//! The file holds three parts, each a module: [`sort`] orders a node's rows, [`search`] finds
//! rows in sorted rows, and [`hash`] is the content hash. The ops and the host entry points, at the top, compose them.

use crate::col::ColData;
use crate::heap::{Ends, Heap, V};
use std::cmp::Ordering;

mod foldhash;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum OrderOp {
    SortBy,
    SortLimit(usize),
    Adjacent,
    Find,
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
        // A position's label is where its run starts: each segment holding rows is a run, and
        // those of more than one row are what the sort is given.
        let m = ends.total();
        let mut ties = Vec::new();
        let mut a = 0;
        for z in ends.iter() { if z > a + 1 { ties.push((a, z)); } a = a.max(z); }
        let mut labels: Vec<u64> = (0..m as u64).collect();
        let mut index: Vec<usize> = (0..m).collect();
        let (_, sorted) = self.sort_emit(n, &mut labels, &mut index, ties, emit, true);
        let starts = (0..m).map(|q| labels[q] as usize == q).collect();
        (index, starts, sorted)
    }

    /// The ends of the runs of equal rows in `v`, which is sorted: the last is `v`'s row count.
    /// A host's run boundaries (corgi's `group_bounds`).
    pub fn group_bounds(&mut self, v: &V) -> Vec<usize> {
        let n = self.hdrs[v.0].rows;
        if n == 0 { return Vec::new(); }
        let (prev, cur): (Vec<usize>, Vec<usize>) = (1..n).map(|i| (i - 1, i)).unzip();
        let s = self.signs(v.0, v.0, &prev, &cur);
        let mut ends: Vec<usize> = s.iter().enumerate().filter(|(_, &s)| s != 0).map(|(k, _)| k + 1).collect();
        ends.push(n);
        ends
    }

    /// How two sorted values interleave, as maximal runs (corgi's `survey_groups`): rows of one
    /// side all below the other side's next row, or a class of rows equal on both sides.
    ///
    /// Both sides are ranked as one value (a copy of both), so that ranks compare across them;
    /// the merge is then one pass over the ranks.
    pub fn survey(&mut self, a: &V, b: &V) -> Vec<Run> {
        let (na, nb) = (self.hdrs[a.0].rows, self.hdrs[b.0].rows);
        // Two spans, one per side, so leaves copy as two ranges.
        let both = V(self.gather_spans(&[a.0, b.0], &[0, 1], &[0, 0], &[na, nb]));
        let rank = self.ranks(both.0);
        self.release(both);
        let cmp = |i: usize, j: usize| rank[i].cmp(&rank[na + j]);
        let same = |i: usize, k: usize| rank[i] == rank[k];
        let (mut i, mut j, mut out) = (0, 0, Vec::new());
        while i < na || j < nb {
            if j == nb { out.push(Run::A(i, na)); break; }
            if i == na { out.push(Run::B(j, nb)); break; }
            match cmp(i, j) {
                Ordering::Less => { let lo = i; while i < na && cmp(i, j).is_lt() { i += 1; } out.push(Run::A(lo, i)); }
                Ordering::Greater => { let lo = j; while j < nb && cmp(i, j).is_gt() { j += 1; } out.push(Run::B(lo, j)); }
                Ordering::Equal => {
                    let (ai, bj) = (i, j);
                    while i < na && same(i, ai) { i += 1; }
                    while j < nb && same(na + j, ai) { j += 1; }
                    out.push(Run::Both(ai, i, bj, j));
                }
            }
        }
        out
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
        let (_, _, sorted) = self.sort_by_key(x.0, e);
        // The sort keeps each row's elements in the row's place, so a row's first k sorted
        // elements are the first k positions of its span of the sorted elements.
        let ends = self.ends(x.0);
        let (mut keep, mut out) = (Vec::new(), Vec::with_capacity(ends.rows()));
        let mut a = 0;
        for z in ends.iter() {
            keep.extend(a..(a + k).min(z));
            out.push(keep.len());
            a = z;
        }
        let g = self.gather(&[&sorted], &vec![0; keep.len()], &keep);
        self.release(sorted);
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
    /// Each needle's range in its row is found a column at a time (see [`search`]).
    pub fn find(&mut self, x: V) -> V {
        let (nd, hs) = self.unpair(x);
        let (nel, hel) = (self.elems_of(nd.0), self.elems_of(hs.0));
        // Each needle starts with its row's whole range of the haystack, narrowed a column at a
        // time (see [`search`]) to the positions equal to it, or the point where it would go.
        let mut ranges = {
            let (ne, he) = (self.ends(nd.0), self.ends(hs.0));
            let mut ranges = Vec::with_capacity(ne.total());
            for (r, z) in ne.iter().enumerate() { ranges.extend(std::iter::repeat_n((he.start(r), he.end(r)), z - ranges.len())); }
            ranges
        };
        let starts: Vec<usize> = ranges.iter().map(|&(h0, _)| h0).collect();
        self.narrow(nel, hel, &mut ranges);
        let lo: Vec<i64> = ranges.iter().zip(&starts).map(|(r, s)| (r.0 - s) as i64).collect();
        let hi: Vec<i64> = ranges.iter().zip(&starts).map(|(r, s)| (r.1 - s) as i64).collect();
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
/// Positions are the state: `index[q]` is the row of the node at position `q`, and `labels[q]` the
/// position where `q`'s run starts. The runs still to sort, those of more than one position, are
/// passed as ranges (`Ties`), so a sort's work is proportional to the positions still tied, not to
/// all of them. A sort permutes the positions of each run it is given among themselves, stably,
/// writes their labels, and returns the runs of more than one position left: positions whose rows
/// are equal on the column, still to be told apart by whatever follows.
mod sort {
    use crate::col::{key, Affine, ColData, ColRef};
    use crate::heap::{BoundsIn, Ends, Heap, NodeKind, NONE, V};

    const SIGN: u64 = 1 << 63;

    /// Runs of more than one position, as `(start, end)` position ranges, ascending.
    pub(super) type Ties = Vec<(usize, usize)>;

    /// A field packed into a sort word: its node, its least word, and its bits.
    type Packed = (usize, u64, u32);

    /// Order words travelling with their rows.
    type Pairs = Vec<(u64, usize)>;

    impl<'a> Heap<'a> {
        /// Sort the positions of node `n` within the runs `ties` (see the module).
        pub(super) fn sort_node(&mut self, n: usize, labels: &mut [u64], index: &mut [usize], ties: Ties) -> Ties {
            self.sort_emit(n, labels, index, ties, false, false).0
        }

        /// [`Heap::sort_node`], and with `emit` the rows at the sorted positions as a new node
        /// (count 1). A leaf's column comes out of its sort, from the words it sorted by, and a
        /// product's fields out of theirs; a field the sort did not reach, and a sum or a list of
        /// more than one element per row, are gathered by the final positions.
        ///
        /// With `last`, no column follows: the runs left need not be found, and come back empty.
        pub(super) fn sort_emit(&mut self, n: usize, labels: &mut [u64], index: &mut [usize], ties: Ties, emit: bool, last: bool) -> (Ties, Option<V>) {
            if ties.is_empty() { return (ties, emit.then(|| self.rows_at(n, index))); }
            self.flat_node(n);
            match self.hdrs[n].kind {
                NodeKind::Leaf { col, .. } if col != NONE => {
                    let mut words = emit.then(Vec::new);
                    let ties = self.sort_leaf(col, labels, index, &ties, last, words.as_mut());
                    (ties, words.map(|w| self.leaf_of_words(col, w)))
                }
                NodeKind::Leaf { .. } => { label_runs(labels, &ties); (ties, emit.then(|| self.rows_at(n, index))) }
                NodeKind::Prod { .. } => {
                    // A product orders as the sequence of its fields with nested products spread out.
                    let mut kids = Vec::new();
                    self.fields(n, &mut kids);
                    let (ties, fields) = self.sort_prod(&kids, labels, index, ties, emit, last);
                    (ties, emit.then(|| self.rebuild(n, &mut fields.into_iter())))
                }
                NodeKind::Sum { .. } => { let ties = self.sort_sum(n, labels, index, ties); (ties, emit.then(|| self.rows_at(n, index))) }
                NodeKind::List { elems, .. } => {
                    if matches!(self.ends(n), Ends::Affine(f) if f.a == 1 && f.b == 1) {
                        // Row `r` is element `r`: the rows sort, and come out, as their elements.
                        let rows = index.len();
                        let (ties, sorted) = self.sort_emit(elems, labels, index, ties, emit, last);
                        return (ties, sorted.map(|e| self.list(BoundsIn::Stride { k: 1, rows }, e)));
                    }
                    let ties = self.sort_list(n, elems, labels, index, ties, last);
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
        pub(crate) fn ranks(&mut self, n: usize) -> Vec<u64> {
            let m = self.hdrs[n].rows;
            let (mut labels, mut index) = ((0..m as u64).collect::<Vec<_>>(), (0..m).collect::<Vec<_>>());
            let ties = if m > 1 { vec![(0, m)] } else { Vec::new() };
            self.sort_emit(n, &mut labels, &mut index, ties, false, true);
            let (mut ranks, mut rank) = (vec![0; m], 0);
            for q in 0..m {
                if q > 0 && labels[q] as usize == q { rank += 1; }
                ranks[index[q]] = rank;
            }
            ranks
        }

        /// A leaf: by its order words, read at its storage (the storage matched once).
        /// With `out`, also each position's word after the sort.
        fn sort_leaf(&self, col: usize, labels: &mut [u64], index: &mut [usize], ties: &[(usize, usize)], last: bool, out: Option<&mut Vec<u64>>) -> Ties {
            match self.col(col) {
                ColRef::I64(s) => by_words(labels, index, ties, last, |_, r| s[r] as u64 ^ SIGN, out),
                ColRef::U8(s) => by_words(labels, index, ties, last, |_, r| s[r] as u64, out),
                ColRef::F64(s) => by_words(labels, index, ties, last, |_, r| key(s[r]), out),
                // A constant orders nothing; otherwise `a + b * r` orders as `r` does, or reversed.
                ColRef::Affine(f) if f.b == 0 => {
                    label_runs(labels, ties);
                    if let Some(out) = out { out.clear(); out.resize(index.len(), f.a as u64 ^ SIGN); }
                    ties.to_vec()
                }
                ColRef::Affine(f) => by_words(labels, index, ties, last, |_, r| f.at(r) as u64 ^ SIGN, out),
            }
        }

        /// The fields of product `n`, nested products spread out, in order.
        pub(super) fn fields(&mut self, n: usize, out: &mut Vec<usize>) {
            let NodeKind::Prod { start, n: k } = self.hdrs[n].kind else { unreachable!() };
            for i in 0..k {
                let kid = self.kids[start + i];
                self.flat_node(kid);
                if matches!(self.hdrs[kid].kind, NodeKind::Prod { .. }) { self.fields(kid, out) } else { out.push(kid) }
            }
        }

        /// A product: its fields in turn, each within the runs the fields before it left. Leaf
        /// fields next to each other whose values span few enough bits sort as one packed word.
        ///
        /// With `emit`, each field's rows in sorted order. A field's rows are final once it has
        /// sorted, since later fields move positions only among rows equal on it; fields left
        /// when nothing is tied are gathered by the final positions.
        fn sort_prod(&mut self, kids: &[usize], labels: &mut [u64], index: &mut [usize], mut ties: Ties, emit: bool, last: bool) -> (Ties, Vec<V>) {
            let mut out: Vec<V> = Vec::new();
            // A product of no fields (unit) has all its rows equal: each run stays whole.
            if kids.is_empty() { label_runs(labels, &ties); }
            let mut i = 0;
            while i < kids.len() && !ties.is_empty() {
                match self.packed(&kids[i..], index) {
                    Some((words, fields)) => {
                        let mut sorted = emit.then(Vec::new);
                        ties = by_words(labels, index, &ties, last && i + fields.len() == kids.len(), |q, _| words[q], sorted.as_mut());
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
                        let (t, v) = self.sort_emit(kids[i], labels, index, ties, emit, last && i + 1 == kids.len());
                        ties = t;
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
        fn packed(&mut self, kids: &[usize], index: &[usize]) -> Option<(Vec<u64>, Vec<Packed>)> {
            let mut fields: Vec<(Vec<u64>, u64, u32)> = Vec::new();
            let mut used = 0;
            for &kid in kids {
                self.flat_node(kid);
                let NodeKind::Leaf { col, .. } = self.hdrs[kid].kind else { break };
                if col == NONE { fields.push((Vec::new(), 0, 0)); continue; }
                let words: Vec<u64> = match self.col(col) {
                    ColRef::I64(s) => index.iter().map(|&r| s[r] as u64 ^ SIGN).collect(),
                    ColRef::U8(s) => index.iter().map(|&r| s[r] as u64).collect(),
                    ColRef::F64(s) => index.iter().map(|&r| key(s[r])).collect(),
                    ColRef::Affine(f) => index.iter().map(|&r| f.at(r) as u64 ^ SIGN).collect(),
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
        fn sort_sum(&mut self, n: usize, labels: &mut [u64], index: &mut [usize], ties: Ties) -> Ties {
            let NodeKind::Sum { start, n: k, .. } = self.hdrs[n].kind else { unreachable!() };
            let (tags, offs) = self.tag_columns(n);
            let ties = by_words(labels, index, &ties, false, |_, r| tags[r] as u64, None);
            // Every run now holds one tag: each lane sorts the runs of its tag.
            let mut lanes: Vec<Ties> = vec![Vec::new(); k];
            for &(lo, hi) in &ties { lanes[tags[index[lo]]].push((lo, hi)); }
            let mut out = Vec::new();
            for (lane, runs) in lanes.into_iter().enumerate() {
                if runs.is_empty() { continue; }
                let kid = self.kids[start + lane];
                let mut back = vec![0; self.hdrs[kid].rows];
                out.extend(self.sort_runs(kid, &runs, |q, index| offs[index[q]], &mut back, labels, index));
            }
            out.sort_unstable();
            out
        }

        /// A list, lexicographically, a row that is a prefix of another first (rows of one element
        /// sort as their elements; see [`Heap::sort_emit`]). Rows of leaves compare as slices; other
        /// rows one element position at a time.
        fn sort_list(&mut self, n: usize, elems: usize, labels: &mut [u64], index: &mut [usize], ties: Ties, last: bool) -> Ties {
            let ends = self.ends(n).to_vec();
            let span = |r: usize| (if r == 0 { 0 } else { ends[r - 1] }, ends[r]);
            let len = |r: usize| { let (a, z) = span(r); z - a };
            self.flat_node(elems);
            match self.hdrs[elems].kind {
                NodeKind::Leaf { col, .. } if col == NONE => by_words(labels, index, &ties, last, |_, r| len(r) as u64, None),
                // Rows of leaves, a slice per row: one radix pass per digit of the rows still tied,
                // a digit being seven bytes and a count for bytes, one element otherwise.
                NodeKind::Leaf { col, .. } => match self.col(col) {
                    ColRef::U8(s) => {
                        let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
                        while !active.is_empty() {
                            active = by_words(labels, index, &active, false, |_, r| { let (a, z) = span(r); window_key(&s[(a + p).min(z)..z]) }, None);
                            p += WINDOW;
                            // A run's rows agree on everything so far: they all go on, or all end here.
                            let (go, end): (Ties, Ties) = active.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
                            done.extend(end);
                            active = go;
                        }
                        done.sort_unstable();
                        done
                    }
                    ColRef::I64(s) => by_elements(labels, index, ties, &len, &span, |e| s[e] as u64 ^ SIGN),
                    ColRef::F64(s) => by_elements(labels, index, ties, &len, &span, |e| key(s[e])),
                    ColRef::Affine(f) => by_elements(labels, index, ties, &len, &span, |e| f.at(e) as u64 ^ SIGN),
                },
                _ => {
                    let mut back = vec![0; ends.last().copied().unwrap_or(0)];
                    let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
                    while !active.is_empty() {
                        // Rows that end here come first in their runs, and are equal to each other.
                        let runs = by_words(labels, index, &active, false, |_, r| (len(r) > p) as u64, None);
                        let (go, end): (Ties, Ties) = runs.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
                        done.extend(end);
                        active = if go.is_empty() { go } else { self.sort_runs(elems, &go, |q, index| span(index[q]).0 + p, &mut back, labels, index) };
                        p += 1;
                    }
                    done.sort_unstable();
                    done
                }
            }
        }

        /// Sort node `n` within the runs `runs` of these positions, reading its row `row(q, index)`
        /// at position `q`; the position then holds the row `back` maps that row to. Each row of
        /// `n` stands for one position. Returns the runs left tied.
        fn sort_runs(&mut self, n: usize, runs: &[(usize, usize)], row: impl Fn(usize, &[usize]) -> usize, back: &mut [usize], labels: &mut [u64], index: &mut [usize]) -> Ties {
            let qs: Vec<usize> = runs.iter().flat_map(|&(lo, hi)| lo..hi).collect();
            let mut rows: Vec<usize> = qs.iter().map(|&q| row(q, index)).collect();
            for (&q, &r) in qs.iter().zip(&rows) { back[r] = index[q]; }
            // The runs in the positions of `qs`.
            let mut sub = Vec::with_capacity(runs.len());
            let mut at = 0;
            for &(lo, hi) in runs { sub.push((at, at + hi - lo)); at += hi - lo; }
            let mut sub_labels: Vec<u64> = (0..qs.len() as u64).collect();
            let sub = self.sort_node(n, &mut sub_labels, &mut rows, sub);
            for (k, &q) in qs.iter().enumerate() {
                index[q] = back[rows[k]];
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
    fn by_elements(labels: &mut [u64], index: &mut [usize], ties: Ties, len: &impl Fn(usize) -> usize, span: &impl Fn(usize) -> (usize, usize), word: impl Fn(usize) -> u64) -> Ties {
        let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
        while !active.is_empty() {
            let runs = by_words(labels, index, &active, false, |_, r| (len(r) > p) as u64, None);
            let (go, end): (Ties, Ties) = runs.into_iter().partition(|&(lo, _)| len(index[lo]) > p);
            done.extend(end);
            active = by_words(labels, index, &go, false, |_, r| word(span(r).0 + p), None);
            p += 1;
        }
        done.sort_unstable();
        done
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

/// Finding a column at a time, as sorting goes: each needle carries the range of haystack
/// positions equal to it on the columns so far, and each column narrows the ranges to the
/// positions also equal there, or to the point where the needle would go. A leaf, a product and a
/// list of leaves narrow directly; anything else by a binary search of every needle in lockstep.
mod search {
    use crate::col::{key, ColRef};
    use crate::heap::{Heap, NodeKind, NONE};
    use std::cmp::Ordering;

    const SIGN: u64 = 1 << 63;

    /// Bind `$w` to the order word of a leaf column's element (integers at either width compare
    /// as integers), and evaluate `$body`: the storage is matched once, outside any loop.
    macro_rules! with_words {
        ($c:expr, |$w:ident| $body:expr) => {
            match $c {
                ColRef::I64(s) => { let $w = |i: usize| s[i] as u64 ^ SIGN; $body }
                ColRef::U8(s) => { let $w = |i: usize| s[i] as u64 ^ SIGN; $body }
                ColRef::F64(s) => { let $w = |i: usize| key(s[i]); $body }
                ColRef::Affine(f) => { let $w = |i: usize| f.at(i) as u64 ^ SIGN; $body }
            }
        };
    }

    impl<'a> Heap<'a> {
        /// Narrow `ranges[i]`, haystack positions in node `hay`, to those equal to row `i` of node
        /// `nd` (of the same shape), or to the point where it would go (see the module).
        pub(super) fn narrow(&mut self, nd: usize, hay: usize, ranges: &mut [(usize, usize)]) {
            if ranges.iter().all(|r| r.0 == r.1) { return; }
            self.flat_node(nd);
            self.flat_node(hay);
            match (self.hdrs[nd].kind, self.hdrs[hay].kind) {
                (NodeKind::Leaf { col: a, .. }, NodeKind::Leaf { col: b, .. }) => {
                    if a == NONE || b == NONE { return; }
                    let (ca, cb) = (self.col(a), self.col(b));
                    with_words!(ca, |nw| with_words!(cb, |hw| by_words(ranges, nw, hw)))
                }
                (NodeKind::Prod { .. }, NodeKind::Prod { .. }) => {
                    let (mut fa, mut fb) = (Vec::new(), Vec::new());
                    self.fields(nd, &mut fa);
                    self.fields(hay, &mut fb);
                    for (x, y) in fa.into_iter().zip(fb) { self.narrow(x, y, ranges); }
                }
                (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) => {
                    self.flat_node(ea);
                    self.flat_node(eb);
                    let (na, nb) = (self.ends(nd).to_vec(), self.ends(hay).to_vec());
                    let (sa, sb) = (|r: usize| (if r == 0 { 0 } else { na[r - 1] }, na[r]), |r: usize| (if r == 0 { 0 } else { nb[r - 1] }, nb[r]));
                    let leaves = match (self.hdrs[ea].kind, self.hdrs[eb].kind) {
                        (NodeKind::Leaf { col: a, .. }, NodeKind::Leaf { col: b, .. }) if a != NONE && b != NONE => Some((a, b)),
                        _ => None,
                    };
                    match leaves.map(|(a, b)| (self.col(a), self.col(b))) {
                        Some((ColRef::I64(x), ColRef::I64(y))) => by_slices(ranges, |i| { let (p, q) = sa(i); &x[p..q] }, |j| { let (p, q) = sb(j); &y[p..q] }, |u, v| u.cmp(v)),
                        Some((ColRef::U8(x), ColRef::U8(y))) => by_slices(ranges, |i| { let (p, q) = sa(i); &x[p..q] }, |j| { let (p, q) = sb(j); &y[p..q] }, |u, v| u.cmp(v)),
                        Some((ColRef::F64(x), ColRef::F64(y))) => by_slices(ranges, |i| { let (p, q) = sa(i); &x[p..q] }, |j| { let (p, q) = sb(j); &y[p..q] }, |u, v| u.iter().map(|&f| key(f)).cmp(v.iter().map(|&f| key(f)))),
                        _ => self.lockstep(nd, hay, ranges),
                    }
                }
                _ => self.lockstep(nd, hay, ranges),
            }
        }

        /// Narrow by structural comparison: each needle's two bounds searched in lockstep, each
        /// round comparing every needle still searching against the middle of its range, in one
        /// comparison of all the pairs.
        fn lockstep(&mut self, nd: usize, hay: usize, ranges: &mut [(usize, usize)]) {
            // `bounds[2i]` closes on needle `i`'s first position not below it, `bounds[2i+1]` on its
            // first position above it.
            let mut bounds: Vec<(usize, usize)> = ranges.iter().flat_map(|&r| [r, r]).collect();
            let (mut needles, mut mids, mut live) = (Vec::new(), Vec::new(), Vec::new());
            loop {
                needles.clear(); mids.clear(); live.clear();
                for (k, &(l, h)) in bounds.iter().enumerate() {
                    if l < h { live.push(k); needles.push(k / 2); mids.push(l + (h - l) / 2); }
                }
                if live.is_empty() { break; }
                let signs = self.signs(nd, hay, &needles, &mids);
                for ((&k, &m), s) in live.iter().zip(&mids).zip(signs) {
                    let past = if k % 2 == 0 { s > 0 } else { s >= 0 };
                    if past { bounds[k].0 = m + 1 } else { bounds[k].1 = m }
                }
            }
            for (i, r) in ranges.iter_mut().enumerate() { *r = (bounds[2 * i].0, bounds[2 * i + 1].0); }
        }
    }

    /// Narrow each range by order words, needle `i`'s `nw(i)` against position `j`'s `hw(j)`.
    fn by_words(ranges: &mut [(usize, usize)], nw: impl Fn(usize) -> u64, hw: impl Fn(usize) -> u64) {
        for (i, r) in ranges.iter_mut().enumerate() {
            if r.0 == r.1 { continue; }
            let x = nw(i);
            let lo = partition(r.0, r.1, |j| hw(j) < x);
            let hi = partition(lo, r.1, |j| hw(j) <= x);
            *r = (lo, hi);
        }
    }

    /// Narrow each range by slices, compared by `cmp`.
    fn by_slices<'s, T: 's>(ranges: &mut [(usize, usize)], ns: impl Fn(usize) -> &'s [T], hs: impl Fn(usize) -> &'s [T], cmp: impl Fn(&[T], &[T]) -> Ordering) {
        for (i, r) in ranges.iter_mut().enumerate() {
            if r.0 == r.1 { continue; }
            let x = ns(i);
            let lo = partition(r.0, r.1, |j| cmp(hs(j), x).is_lt());
            let hi = partition(lo, r.1, |j| cmp(hs(j), x).is_le());
            *r = (lo, hi);
        }
    }

    /// The first position in `l .. h` where `below` stops holding (it holds on a prefix).
    fn partition(mut l: usize, mut h: usize, below: impl Fn(usize) -> bool) -> usize {
        while l < h { let m = l + (h - l) / 2; if below(m) { l = m + 1 } else { h = m } }
        l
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
