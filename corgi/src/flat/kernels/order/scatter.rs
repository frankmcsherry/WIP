//! Keyed reductions (corgi #103's `scatter_<op>`): on `(keys, values)`, two lists with the same
//! row ends, each row's `(key, total)` pairs, one per distinct key in the row, the total being the
//! reduction of that key's values in element order. It is a group by key followed by a fold of
//! each group, without the sort that would move every row into group order.
//!
//! Keys are any shape; values are a leaf or a product of leaves, reduced field by field. Pairs come
//! out in the order each key first occurs in its row: not promised, but the same input gives the
//! same order.
//!
//! Each row's keys are numbered by their content hash, in an open-addressing table reused across
//! rows, and every key is then compared with the first key that got its number. If any pair of
//! distinct keys shares a hash, the numbering is redone by sorting the keys, which is exact. Each
//! field of the values then reduces into one slot per number, in one pass.

use crate::flat::col::{key, ColData, ColRef, Kind};
use crate::flat::heap::{Ends, Heap, NodeKind, NONE, V};
use crate::flat::kernels::rows::Red;
use crate::flat::col::with_int_slice;
use super::Pairs;

/// Each element's group, numbered across rows; the first element of each group; and each row's
/// end among the groups.
struct Groups { of: Vec<usize>, first: Vec<usize>, ends: Vec<usize> }

impl<'a> Heap<'a> {
    /// `(keys, values)` to each row's `(key, total)` pairs (see the module).
    pub fn scatter(&mut self, x: V, r: Red) -> V {
        let (ks, vs) = self.unpair(x);
        let (ke, ve) = (self.elems_of(ks.0), self.elems_of(vs.0));
        let ends = self.ends(ks.0).to_vec();
        assert_eq!(ends, self.ends(vs.0).to_vec(), "scatter: keys and values in rows of different lengths");
        let g = self.number_keys(ke, &ends);
        let totals = self.reduce_groups(ve, &g, r);
        let kh = self.handle(ke);
        let keys = self.gather_rows(&kh, &g.first);
        self.release(kh);
        let pair = self.prod([keys, totals]);
        self.release(ks);
        self.release(vs);
        self.list_with(g.ends, pair)
    }

    /// Number the distinct keys of each row (see the module): by hash, checked exactly, or by sort
    /// if two distinct keys share a hash.
    fn number_keys(&mut self, ke: usize, ends: &[usize]) -> Groups {
        let hashes = self.hash_node(ke);
        let g = number_by_hash(&hashes, ends);
        // Every element against its group's first element: equal throughout, unless a hash collides.
        let (a, b): (Vec<usize>, Vec<usize>) = crate::flat::kernels::where_kept(hashes.len(), |e| g.first[g.of[e]] != e).into_iter().map(|e| (e, g.first[g.of[e]])).unzip();
        let mut differs = vec![0u8; a.len()];
        self.pairs_differ(ke, Pairs::Explicit(&a, &b), &mut differs);
        if differs.contains(&1) { self.number_by_sort(ke, ends) } else { g }
    }

    /// Number each row's distinct keys by sorting them, exactly: runs of equal keys in sorted
    /// order, each numbered where its first element is in the row.
    fn number_by_sort(&mut self, ke: usize, ends: &[usize]) -> Groups {
        let e: Vec<i64> = ends.iter().map(|&z| z as i64).collect();
        let (perm, starts, _) = self.sort_within(ke, &Ends::Col(&e), false);
        // Each sorted run's first element (the least position in it, since the sort is stable),
        // then the runs renumbered in each row by that position.
        let (mut of, mut first, mut out_ends) = (vec![0; perm.len()], Vec::new(), Vec::with_capacity(ends.len()));
        let mut a = 0;
        let mut runs: Vec<(usize, usize, usize)> = Vec::new(); // (first element, run start, run end)
        for &z in ends {
            let base = first.len();
            runs.clear();
            for q in a..z {
                if starts[q] { runs.push((perm[q], q, q + 1)); } else { runs.last_mut().unwrap().2 = q + 1; }
            }
            runs.sort_unstable_by_key(|r| r.0);
            for (i, &(f, lo, hi)) in runs.iter().enumerate() {
                first.push(f);
                for &el in &perm[lo..hi] { of[el] = base + i; }
            }
            out_ends.push(first.len());
            a = z;
        }
        Groups { of, first, ends: out_ends }
    }

    /// Each group's total of the values `ve` (a leaf or a product of leaves), in element order.
    fn reduce_groups(&mut self, ve: usize, g: &Groups, r: Red) -> V {
        self.flat_node(ve);
        match self.hdrs[ve].kind {
            NodeKind::Prod { start, n } => {
                let fields: Vec<V> = (0..n).map(|i| { let kid = self.kids[start + i]; self.reduce_groups(kid, g, r) }).collect();
                if n == 0 { return self.unit(g.first.len()); }
                self.prod(fields)
            }
            NodeKind::Leaf { col, kind } => {
                let slots = g.first.len();
                if col == NONE { return self.leaf(empty_totals(kind == Kind::F64, r, slots)); }
                let data = match self.col(col) {
                    ColRef::F64(xs) => ColData::f64(totals(xs, g, |x| x, |p, q| match r {
                        Red::Add => p + q,
                        Red::Mul => p * q,
                        Red::Min => if key(q) < key(p) { q } else { p },
                        Red::Max => if key(q) > key(p) { q } else { p },
                        Red::All | Red::Any => panic!("all/any of floats"),
                    })),
                    c => with_int_slice!(c, |xs| match r {
                        Red::Add => ColData::i64(totals(xs, g, i64::from, i64::wrapping_add)),
                        Red::Mul => ColData::i64(totals(xs, g, i64::from, i64::wrapping_mul)),
                        Red::Min => ColData::i64(totals(xs, g, i64::from, i64::min)),
                        Red::Max => ColData::i64(totals(xs, g, i64::from, i64::max)),
                        Red::All => ColData::u8(totals(xs, g, |x| (i64::from(x) != 0) as u8, |p, q| p & q)),
                        Red::Any => ColData::u8(totals(xs, g, |x| (i64::from(x) != 0) as u8, |p, q| p | q)),
                    }),
                };
                self.leaf(data)
            }
            k => panic!("scatter: values must be a leaf or a product of leaves, found {k:?}"),
        }
    }
}

/// Number each row's keys by hash, in the order each hash first occurs in its row. An
/// open-addressing table on the hash's top bits, sized for the longest row and reused.
///
/// Whether a key is new or seen is not a branch: the probe stops at its hash or at an empty slot
/// (a collision, which moves it on, is rare), and then every element writes its slot, its group,
/// and a candidate first element, and the counts advance only for a new key.
fn number_by_hash(hashes: &[u64], ends: &[usize]) -> Groups {
    let (mut of, mut out_ends) = (vec![0; hashes.len()], Vec::with_capacity(ends.len()));
    let longest = ends.iter().scan(0, |a, &z| { let l = z - *a; *a = z; Some(l) }).max().unwrap_or(0);
    let bits = (2 * longest.max(1)).next_power_of_two().trailing_zeros().max(1);
    let mask = (1usize << bits) - 1;
    // Each slot: the hash it holds and one more than its group, or a group of 0 for empty.
    let mut table: Vec<(u64, usize)> = vec![(0, 0); mask + 1];
    // Every element's candidate entries: at most one first element and one used slot each.
    let (mut first, mut used) = (vec![0usize; hashes.len()], vec![0usize; longest]);
    let (mut a, mut nf) = (0, 0);
    for &z in ends {
        let (base, mut nu) = (nf, 0);
        for e in a..z {
            let h = hashes[e];
            let mut s = (h >> (64 - bits)) as usize;
            while table[s].1 != 0 && table[s].0 != h { s = (s + 1) & mask; }
            let new = table[s].1 == 0;
            // Both sides are computed: for an empty slot the seen group is `0 - 1`, and not taken.
            let grp = std::hint::select_unpredictable(new, base + nu, table[s].1.wrapping_sub(1));
            of[e] = grp;
            table[s] = (h, grp + 1);
            first[nf] = e;
            used[nu] = s;
            nf += new as usize;
            nu += new as usize;
        }
        for &s in &used[..nu] { table[s] = (0, 0); }
        out_ends.push(nf);
        a = z;
    }
    first.truncate(nf);
    Groups { of, first, ends: out_ends }
}

/// Each group's total: its first element's value, then each later element's folded in, in order.
fn totals<T: Copy, R: Copy>(xs: &[T], g: &Groups, lift: impl Fn(T) -> R, fold: impl Fn(R, R) -> R) -> Vec<R> {
    let mut out: Vec<R> = g.first.iter().map(|&e| lift(xs[e])).collect();
    // Every element folds in, and a group's first element (already its total) keeps the total as
    // it was: a select, not a branch on whether the element is first.
    for (e, &grp) in g.of.iter().enumerate() {
        let t = fold(out[grp], lift(xs[e]));
        out[grp] = std::hint::select_unpredictable(g.first[grp] != e, t, out[grp]);
    }
    out
}

/// Totals for a leaf with no column: there are no groups, as there are no elements.
fn empty_totals(float: bool, r: Red, slots: usize) -> ColData {
    debug_assert_eq!(slots, 0);
    match (float, r) {
        (true, _) => ColData::f64(Vec::new()),
        (false, Red::All | Red::Any) => ColData::u8(Vec::new()),
        (false, _) => ColData::i64(Vec::new()),
    }
}

#[cfg(test)]
mod tests {
    use crate::flat::col::ColData;
    use crate::flat::heap::{BoundsIn, Heap};
    use crate::flat::inspect::Plain;
    use crate::flat::kernels::rows::Red;
    use std::collections::HashMap;

    /// A key `(Int, Text)` and its total `(Int, Float)`.
    type Pair = ((i64, Vec<u8>), (i64, f64));

    struct Rng(u64);
    impl Rng { fn below(&mut self, n: u64) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 % n } }

    /// Keys `(Int, Text)` and values `(Int, Float)`, random rows with many repeated keys: each row's
    /// pairs against a plain Rust model, in the order each key first occurs.
    #[test]
    fn scatter_agrees_with_a_model() {
        let mut r = Rng(0x5ca7_7e12_0000_0001);
        let words: [&[u8]; 4] = [b"", b"a", b"ab", b"b"];
        for case in 0..300 {
            let rows = r.below(6) as usize;
            let (mut ends, mut ki, mut kt, mut kte, mut vi, mut vf) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let mut model: Vec<Vec<Pair>> = Vec::new();
            for _ in 0..rows {
                let len = r.below(20) as usize;
                let mut row: Vec<Pair> = Vec::new();
                let mut at: HashMap<(i64, Vec<u8>), usize> = HashMap::new();
                for _ in 0..len {
                    let (i, w) = (r.below(3) as i64 - 1, words[r.below(4) as usize]);
                    let (x, f) = (r.below(100) as i64, r.below(8) as f64 / 4.0);
                    ki.push(i); kt.extend_from_slice(w); kte.push(kt.len() as i64); vi.push(x); vf.push(f);
                    let k = (i, w.to_vec());
                    match at.get(&k) {
                        Some(&p) => { row[p].1.0 += x; row[p].1.1 += f; }
                        None => { at.insert(k.clone(), row.len()); row.push((k, (x, f))); }
                    }
                }
                ends.push(ki.len() as i64);
                model.push(row);
            }
            let mut h = Heap::new();
            let ints = h.leaf(ColData::i64(ki));
            let bytes = h.leaf(ColData::u8(kt));
            let text = h.list(BoundsIn::Ends(ColData::i64(kte).into()), bytes);
            let keys = h.prod([ints, text]);
            let (a, b) = (h.leaf(ColData::i64(vi)), h.leaf(ColData::f64(vf)));
            let vals = h.prod([a, b]);
            let kl = h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), keys);
            let vl = h.list(BoundsIn::Ends(ColData::i64(ends).into()), vals);
            let x = h.prod([kl, vl]);
            let out = h.scatter(x, Red::Add);
            let Plain::List(oe, pairs) = h.plain(&out) else { panic!() };
            let Plain::Tuple(f) = *pairs else { panic!() };
            let (Plain::Tuple(k), Plain::Tuple(v)) = (&f[0], &f[1]) else { panic!() };
            let (Plain::Ints(ki), Plain::List(te, tb), Plain::Ints(vi), Plain::Floats(vf)) = (&k[0], &k[1], &v[0], &v[1]) else { panic!() };
            let Plain::Ints(tb) = &**tb else { panic!() };
            let mut g = 0;
            for (row, &z) in model.iter().zip(&oe) {
                let got: Vec<Pair> = (g..z).map(|j| {
                    let (s, e) = (if j == 0 { 0 } else { te[j - 1] }, te[j]);
                    ((ki[j], tb[s..e].iter().map(|&x| x as u8).collect()), (vi[j], f64::from_bits(vf[j])))
                }).collect();
                assert_eq!(&got, row, "case {case}");
                g = z;
            }
        }
    }

    /// Numbering by sort, used when hashes collide, gives the same groups in the same order.
    #[test]
    fn numbering_by_sort_matches_numbering_by_hash() {
        let mut r = Rng(0x0123_4567_89ab_cdef);
        for _ in 0..200 {
            let rows = r.below(5) as usize;
            let (mut ends, mut xs) = (Vec::new(), Vec::new());
            for _ in 0..rows { for _ in 0..r.below(30) { xs.push(r.below(7) as i64); } ends.push(xs.len()); }
            let mut h = Heap::new();
            let v = h.leaf(ColData::i64(xs));
            let hashes = h.hash_node(v.id());
            let a = super::number_by_hash(&hashes, &ends);
            let b = h.number_by_sort(v.id(), &ends);
            assert_eq!((a.of, a.first, a.ends), (b.of, b.first, b.ends));
        }
    }
}
