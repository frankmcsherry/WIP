//! Family 5: order. Sorting, top-k, runs of equal elements, search, and the content hash.
//!
//! Keys are first turned into columns that compare without looking at structure:
//! - a leaf becomes a lane of `u64` order words (integers with the sign bit flipped, floats by
//!   their order keys), and a product the lanes of its fields in order;
//! - a list of leaves stays a slice per row, compared as a slice;
//! - anything else is first ranked: each row of a value gets the dense rank of its key among the
//!   value's rows, an order word. A sum becomes its tag, then its payload's rank in its lane; a
//!   list of non-leaves a slice of its elements' ranks.
//!
//! A key of lanes alone is packed into as few `u64` words as the lanes' value ranges allow, and
//! sorted by a least-significant-digit radix sort over the bytes that vary. A key with slices is
//! sorted by a stable comparison sort over the key columns.
//!
//! The file holds three parts, each a module: [`keys`] turns a value into key columns, [`sort`]
//! orders rows by key columns without knowing the arena, and [`hash`] is the content hash. The ops
//! and the host entry points, at the top, compose them.

use crate::col::ColData;
use crate::heap::{Ends, Heap, V};
use keys::KeyCol;
use sort::{order, pack};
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
        let mut cols = Vec::new();
        self.key_cols(v.0, &mut cols, true);
        order(&cols, ends)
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
    /// Both sides' keys are read as one value (a copy of both), so that packed words or ranks
    /// compare across them; the merge is then one pass over the words.
    pub fn survey(&mut self, a: &V, b: &V) -> Vec<Run> {
        let (na, nb) = (self.hdrs[a.0].rows, self.hdrs[b.0].rows);
        // Two spans, one per side, so leaves copy as two ranges.
        let both = V(self.gather_spans(&[a.0, b.0], &[0, 1], &[0, 0], &[na, nb]));
        let mut cols = Vec::new();
        self.key_cols(both.0, &mut cols, true);
        let words = if cols.iter().all(|c| matches!(c, KeyCol::Lane(_))) {
            let lanes: Vec<&[u64]> = cols.iter().map(|c| match c { KeyCol::Lane(w) => w.as_slice(), _ => unreachable!() }).collect();
            pack(&lanes, na + nb)
        } else {
            vec![self.ranks(both.0)]
        };
        self.release(both);
        let cmp = |i: usize, j: usize| words.iter().map(|w| w[i].cmp(&w[na + j])).find(|o| o.is_ne()).unwrap_or(Ordering::Equal);
        let same = |i: usize, k: usize| words.iter().all(|w| w[i] == w[k]);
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

    /// A stable order of each row's elements by key, rows kept in place (see [`order`]).
    fn sort_by_key(&mut self, list: usize, k: usize) -> (Vec<usize>, Vec<bool>) {
        let mut cols = Vec::new();
        self.key_cols(k, &mut cols, true);
        order(&cols, self.ends(list))
    }

    /// `List<(K, V)>` → `List<(K, V, Int)>`: each row sorted by `K` (stable), `V` carried, and
    /// each element's run of equal keys, numbered densely over the whole column.
    pub fn sort_by(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (k, v) = self.unpair(pair);
        let (perm, starts) = self.sort_by_key(x.0, k.0);
        let mut run = -1i64;
        let runs: Vec<i64> = starts.iter().map(|&s| { if s { run += 1; } run }).collect();
        let zeros = vec![0; perm.len()];
        let sk = self.gather_copy(&[&k], &zeros, &perm);
        let sv = self.gather(&[&v], &zeros, &perm);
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
        let (perm, _) = self.sort_by_key(x.0, e);
        // The sort keeps each row's elements in the row's place, so a row's first k sorted
        // elements are the first k of its span of the permutation.
        let ends = self.ends(x.0);
        let (mut keep, mut out) = (Vec::new(), Vec::with_capacity(ends.rows()));
        let mut a = 0;
        for z in ends.iter() {
            keep.extend_from_slice(&perm[a..(a + k).min(z)]);
            out.push(keep.len());
            a = z;
        }
        let eh = self.handle(e);
        let g = self.gather(&[&eh], &vec![0; keep.len()], &keep);
        self.release(eh);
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
    /// Ranks are only comparable within one value, so a key that needs them is ranked over the
    /// needles and the haystack together: a copy of both, needles first.
    pub fn find(&mut self, x: V) -> V {
        let (nd, hs) = self.unpair(x);
        let (nel, hel) = (self.elems_of(nd.0), self.elems_of(hs.0));
        let (mut nc, mut hc, mut hoff) = (Vec::new(), None, 0);
        if self.plain_key(nel) && self.plain_key(hel) {
            self.key_cols(nel, &mut nc, false);
            let mut c = Vec::new();
            self.key_cols(hel, &mut c, false);
            hc = Some(c);
        } else {
            let (nn, hn) = (self.hdrs[nel].rows, self.hdrs[hel].rows);
            let both = V(self.gather_spans(&[nel, hel], &[0, 1], &[0, 0], &[nn, hn]));
            self.key_cols(both.0, &mut nc, true);
            self.release(both);
            hoff = nn;
        }
        let hc = hc.as_deref().unwrap_or(&nc);
        let (ne, he) = (self.ends(nd.0), self.ends(hs.0));
        let cmp = |i: usize, j: usize| nc.iter().zip(hc).map(|(a, b)| a.cmp_with(i, b, j + hoff)).find(|o| o.is_ne()).unwrap_or(Ordering::Equal);
        let (mut lo, mut hi) = (Vec::new(), Vec::new());
        let mut a = 0;
        for (r, z) in ne.iter().enumerate() {
            let (h0, h1) = (he.start(r), he.end(r));
            // Binary search over the row's positions, without materializing them.
            let point = |pred: &dyn Fn(usize) -> bool| { let (mut l, mut h) = (h0, h1); while l < h { let m = l + (h - l) / 2; if pred(m) { l = m + 1 } else { h = m } } l - h0 };
            for i in a..z {
                lo.push(point(&|j| cmp(i, j).is_gt()) as i64);
                hi.push(point(&|j| cmp(i, j).is_ge()) as i64);
            }
            a = z;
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

/// Values into key columns: order words, slices, ranks, and list lanes.
mod keys {
    use crate::col::{key, ColRef};
    use crate::heap::{Ends, Heap, NodeKind, NONE};
    use super::sort::order;
    use std::cmp::Ordering;

    /// One column of a sort key, read off a value.
    pub(super) enum KeyCol {
        /// One order word per row.
        Lane(Vec<u64>),
        /// Per row a slice of elements, as order words: row `i` is `words[ends[i-1]..ends[i]]`.
        Slices { ends: Vec<usize>, words: Vec<u64> },
    }

    impl KeyCol {
        pub(super) fn cmp(&self, i: usize, j: usize) -> Ordering {
            match self {
                KeyCol::Lane(w) => w[i].cmp(&w[j]),
                KeyCol::Slices { ends, words } => {
                    let s = |r: usize| &words[if r == 0 { 0 } else { ends[r - 1] }..ends[r]];
                    s(i).cmp(s(j))
                }
            }
        }
        /// Compare row `i` of `self` with row `j` of `other`, of the same kind.
        pub(super) fn cmp_with(&self, i: usize, other: &KeyCol, j: usize) -> Ordering {
            match (self, other) {
                (KeyCol::Lane(a), KeyCol::Lane(b)) => a[i].cmp(&b[j]),
                (KeyCol::Slices { ends: ea, words: wa }, KeyCol::Slices { ends: eb, words: wb }) => {
                    let sa = &wa[if i == 0 { 0 } else { ea[i - 1] }..ea[i]];
                    let sb = &wb[if j == 0 { 0 } else { eb[j - 1] }..eb[j]];
                    sa.cmp(sb)
                }
                _ => panic!("keys of different shapes"),
            }
        }
    }

    const SIGN: u64 = 1 << 63;

    impl<'a> Heap<'a> {
        /// A leaf's elements as order words.
        fn order_words(&self, n: usize) -> Vec<u64> {
            match self.hdrs[n].kind {
                NodeKind::Leaf { col, .. } if col == NONE => Vec::new(),
                NodeKind::Leaf { col, .. } => match self.col(col) {
                    ColRef::I64(s) => s.iter().map(|&x| x as u64 ^ SIGN).collect(),
                    ColRef::U8(s) => s.iter().map(|&x| x as u64 ^ SIGN).collect(),
                    ColRef::Affine(f) => (0..f.len).map(|i| f.at(i) as u64 ^ SIGN).collect(),
                    ColRef::F64(s) => s.iter().map(|&x| key(x)).collect(),
                },
                k => panic!("a leaf expected, found {k:?}"),
            }
        }

        /// The key columns of node `n`, each a lane of order words or a slice per row.
        ///
        /// With `lanes`, a list that would extend the key's leading run of lanes, and whose rows are
        /// short and even enough, becomes lanes of its element positions packed into words (see
        /// [`list_lanes`]), so that it sorts by radix rather than by comparison. A list after a slice
        /// stays a slice: the sort reaches it only to break ties (see [`order`]). The lanes depend on
        /// the value (its least element, its longest row), so two values' columns compare only
        /// without them.
        pub(super) fn key_cols(&mut self, n: usize, out: &mut Vec<KeyCol>, lanes: bool) {
            self.flat_node(n);
            match self.hdrs[n].kind {
                NodeKind::Leaf { .. } => out.push(KeyCol::Lane(self.order_words(n))),
                NodeKind::Prod { start, n: k } => for i in 0..k { self.key_cols(self.kids[start + i], out, lanes) },
                NodeKind::List { elems, .. } => {
                    self.flat_node(elems);
                    let words = if matches!(self.hdrs[elems].kind, NodeKind::Leaf { .. }) { self.order_words(elems) } else { self.ranks(elems) };
                    let ends = self.ends(n).to_vec();
                    let leading = out.iter().all(|c| matches!(c, KeyCol::Lane(_)));
                    match (lanes && leading).then(|| list_lanes(&ends, &words)).flatten() {
                        Some(ls) => out.extend(ls.into_iter().map(KeyCol::Lane)),
                        None => out.push(KeyCol::Slices { ends, words }),
                    }
                }
                NodeKind::Sum { start, n: k, .. } => {
                    let lanes: Vec<Vec<u64>> = (0..k).map(|l| self.ranks(self.kids[start + l])).collect();
                    let (tags, offs) = self.tag_columns(n);
                    out.push(KeyCol::Lane(tags.iter().map(|&t| t as u64).collect()));
                    out.push(KeyCol::Lane(tags.iter().zip(&offs).map(|(&t, &o)| lanes[t][o]).collect()));
                }
                NodeKind::Select { .. } => unreachable!("resolved above"),
            }
        }

        /// Each row's dense rank among the rows of node `n`, in key order: equal rows share a rank.
        pub(super) fn ranks(&mut self, n: usize) -> Vec<u64> {
            let mut cols = Vec::new();
            self.key_cols(n, &mut cols, true);
            let rows = self.hdrs[n].rows;
            let (perm, starts) = order(&cols, Ends::stride(rows, 1));
            let (mut ranks, mut run) = (vec![0; rows], 0);
            for (q, &i) in perm.iter().enumerate() {
                if q > 0 && starts[q] { run += 1; }
                ranks[i] = run;
            }
            ranks
        }

        /// Whether node `n`'s key columns need no ranking, so that two values' columns compare.
        pub(super) fn plain_key(&mut self, n: usize) -> bool {
            self.flat_node(n);
            match self.hdrs[n].kind {
                NodeKind::Leaf { .. } => true,
                NodeKind::Prod { start, n: k } => (0..k).all(|i| self.plain_key(self.kids[start + i])),
                NodeKind::List { elems, .. } => { self.flat_node(elems); matches!(self.hdrs[elems].kind, NodeKind::Leaf { .. }) }
                _ => false,
            }
        }
    }

    /// A list key as lanes of its element positions, when its rows are short and even enough: each
    /// element becomes itself less the least element plus one, zero past the row's end, and as many
    /// positions as fit go into each word, the earliest highest. Comparing the words in order is
    /// comparing the rows as slices (a row that is a prefix of another comes first). `None` when
    /// padding every row to the longest would more than quadruple the elements, or the rows need
    /// more than four words: the lanes are memory per row, and DDIR's keys hold several text fields.
    fn list_lanes(ends: &[usize], words: &[u64]) -> Option<Vec<Vec<u64>>> {
        let rows = ends.len();
        let span = |r: usize| (if r == 0 { 0 } else { ends[r - 1] }, ends[r]);
        let longest = (0..rows).map(|r| { let (a, z) = span(r); z - a }).max().unwrap_or(0);
        if rows * longest > 4 * words.len() + rows { return None; }
        let (lo, hi) = words.iter().fold((u64::MAX, 0), |(a, b), &w| (a.min(w), b.max(w)));
        let bits = if words.is_empty() { 1 } else { 64 - (hi - lo + 1).leading_zeros() as usize };
        let per = 64 / bits;
        if longest.div_ceil(per) > 4 { return None; }
        let mut lanes = vec![vec![0u64; rows]; longest.div_ceil(per)];
        for r in 0..rows {
            let (a, z) = span(r);
            for (p, &w) in words[a..z].iter().enumerate() {
                lanes[p / per][r] |= (w - lo + 1) << (bits * (per - 1 - p % per));
            }
        }
        Some(lanes)
    }
}

/// Rows ordered by key columns: packing lanes into words, and sorting each segment. Nothing here
/// reads the arena.
mod sort {
    use crate::heap::Ends;
    use super::keys::KeyCol;
    use std::cmp::Ordering;

    /// A stable order of each row's elements by the key columns, rows kept in place: the
    /// permutation, and where each run of equal keys starts (a mask over sorted positions; every row
    /// starts one).
    ///
    /// Rows are contiguous, so each row's span of the permutation is sorted on its own (see
    /// [`sort_segment`]) by the key's leading lanes; columns after them (slices, and lanes after a
    /// slice) break the ties, by a stable comparison sort of each tied run. No row label enters the
    /// key.
    pub(super) fn order(cols: &[KeyCol], ends: Ends) -> (Vec<usize>, Vec<bool>) {
        let n = ends.total();
        let mut perm: Vec<usize> = (0..n).collect();
        let mut starts = vec![false; n];
        // The leading lanes sort by radix; the columns after them only break its ties.
        let lead_cols = cols.iter().take_while(|c| matches!(c, KeyCol::Lane(_))).count();
        let (head, tail) = cols.split_at(lead_cols);
        if !head.is_empty() {
            let lanes: Vec<&[u64]> = head.iter().map(|c| match c { KeyCol::Lane(w) => w.as_slice(), _ => unreachable!() }).collect();
            let words = pack(&lanes, n);
            // The leading word in sorted order, as the sorts leave it.
            let mut lead = vec![0u64; if words.is_empty() { 0 } else { n }];
            let mut a = 0;
            for z in ends.iter() {
                sort_segment(&words, &mut perm[a..z], &mut lead[if words.is_empty() { 0..0 } else { a..z }]);
                a = z;
            }
            // Packing loses nothing, so equal words are equal keys. One word is read in sorted order;
            // more are read through the permutation.
            match &words[..] {
                [] => {}
                [_] => for q in 1..n { starts[q] = lead[q] != lead[q - 1]; },
                _ => for q in 1..n { starts[q] = words.iter().any(|w| w[perm[q - 1]] != w[perm[q]]); },
            }
        }
        if n > 0 { starts[0] = true; }
        for z in ends.iter() { if z < n { starts[z] = true; } }
        if !tail.is_empty() {
            // Each run the leading lanes left equal is sorted by the rest, by comparison.
            let cmp = |i: usize, j: usize| tail.iter().map(|c| c.cmp(i, j)).find(|o| o.is_ne()).unwrap_or(Ordering::Equal);
            let mut a = 0;
            while a < n {
                let z = (a + 1..n).find(|&q| starts[q]).unwrap_or(n);
                if z - a > 1 {
                    perm[a..z].sort_by(|&i, &j| cmp(i, j));
                    for q in a + 1..z { starts[q] = cmp(perm[q - 1], perm[q]).is_ne(); }
                }
                a = z;
            }
        }
        (perm, starts)
    }

    /// Sort one segment of row indices by their packed words, stably: nothing for rows already in
    /// order, insertion sort for a few rows,
    /// a comparison sort of (key, index) pairs up to 256 (measured: radix passes cost more below), and
    /// the radix sort beyond, where its per-pass counting pays for itself.
    fn sort_segment(words: &[Vec<u64>], seg: &mut [usize], lead: &mut [u64]) {
        if words.is_empty() || seg.is_empty() { return; }
        // A segment already in order, as merged runs often are, is left as it is: one pass.
        let in_order = match words {
            [w] => w[seg[0]..seg[0] + seg.len()].is_sorted(),
            _ => seg.windows(2).all(|p| words.iter().map(|w| w[p[0]].cmp(&w[p[1]])).find(|o| o.is_ne()) != Some(Ordering::Greater)),
        };
        if in_order {
            for (l, &i) in lead.iter_mut().zip(seg.iter()) { *l = words[0][i]; }
            return;
        }
        if seg.len() <= 32 {
            let lt = |i: usize, j: usize| words.iter().map(|w| w[i].cmp(&w[j])).find(|o| o.is_ne()) == Some(Ordering::Less);
            for i in 1..seg.len() {
                let x = seg[i];
                let mut j = i;
                while j > 0 && lt(x, seg[j - 1]) { seg[j] = seg[j - 1]; j -= 1; }
                seg[j] = x;
            }
            for (l, &i) in lead.iter_mut().zip(seg.iter()) { *l = words[0][i]; }
        } else if seg.len() <= 256 {
            if let [w] = words {
                // The index breaks ties, so an unstable sort is stable.
                let mut pairs: Vec<(u64, usize)> = seg.iter().map(|&i| (w[i], i)).collect();
                pairs.sort_unstable();
                for ((s, l), (k, i)) in seg.iter_mut().zip(lead.iter_mut()).zip(pairs) { *s = i; *l = k; }
            } else {
                seg.sort_unstable_by(|&i, &j| words.iter().map(|w| w[i].cmp(&w[j])).find(|o| o.is_ne()).unwrap_or(Ordering::Equal).then(i.cmp(&j)));
                for (l, &i) in lead.iter_mut().zip(seg.iter()) { *l = words[0][i]; }
            }
        } else {
            let a = seg[0];
            let sub: Vec<Vec<u64>> = words.iter().map(|w| w[a..a + seg.len()].to_vec()).collect();
            let (p, keys) = radix_perm(&sub, seg.len());
            for (s, q) in seg.iter_mut().zip(p) { *s = a + q; }
            lead.copy_from_slice(&keys);
        }
    }

    /// Pack lanes into as few `u64` words per row as their value ranges allow, most significant
    /// lane first: each lane takes the bits of `max - min`. Returns the words, row-major.
    pub(super) fn pack(lanes: &[&[u64]], n: usize) -> Vec<Vec<u64>> {
        // (lane, min, bits) for each lane that varies.
        let mut fields = Vec::new();
        for l in lanes {
            let (lo, hi) = l.iter().fold((u64::MAX, 0), |(a, b), &x| (a.min(x), b.max(x)));
            if n == 0 || lo == hi { continue; }
            fields.push((l, lo, 64 - (hi - lo).leading_zeros()));
        }
        // Words, filled from the most significant end; a lane wider than what is left starts a word.
        let mut words: Vec<Vec<u64>> = Vec::new();
        let mut used = 64;
        for (l, lo, bits) in fields {
            if used + bits > 64 { words.push(vec![0; n]); used = 0; }
            let w = words.last_mut().unwrap();
            let shift = 64 - used - bits;
            for (o, &x) in w.iter_mut().zip(l.iter()) { *o |= (x - lo) << shift; }
            used += bits;
        }
        words
    }

    /// A stable order of rows by their packed words (most significant word first): a least
    /// significant digit radix sort over the bytes that vary. Also the leading word, in sorted order.
    fn radix_perm(words: &[Vec<u64>], n: usize) -> (Vec<usize>, Vec<u64>) {
        let mut perm: Vec<usize> = (0..n).collect();
        let mut lead = Vec::new();
        for w in words.iter().rev() {
            // The keys travel with their indices, so each pass reads in order and only the writes
            // scatter; reading keys through the permutation would miss cache on every row.
            let mut pairs: Vec<(u64, usize)> = perm.iter().map(|&i| (w[i], i)).collect();
            let mut next = vec![(0u64, 0usize); n];
            // Every byte's counts in one pass.
            let mut counts = vec![[0usize; 256]; 8];
            for &(k, _) in &pairs { for (b, c) in counts.iter_mut().enumerate() { c[((k >> (8 * b)) & 0xff) as usize] += 1; } }
            for (b, c) in counts.iter_mut().enumerate() {
                if c.iter().any(|&x| x == n) { continue; } // one value in this byte: nothing to move
                let mut at = 0;
                for x in c.iter_mut() { let k = *x; *x = at; at += k; }
                for &(k, i) in &pairs {
                    let d = ((k >> (8 * b)) & 0xff) as usize;
                    next[c[d]] = (k, i);
                    c[d] += 1;
                }
                std::mem::swap(&mut pairs, &mut next);
            }
            lead.clear();
            for (p, (k, i)) in perm.iter_mut().zip(pairs) { *p = i; lead.push(k); }
        }
        (perm, lead)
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
                    (0..rows).map(|r| { let (t, o) = self.lane_at(n, r); combine(combine(SUM, t as u64), lanes[t][o]) }).collect()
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
