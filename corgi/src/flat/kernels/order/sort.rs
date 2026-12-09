//! Sorting a column at a time, by the contract datatoad's column sort and corgi's `sort_indexed`
//! share: positions and their runs in, positions permuted within their runs and the runs refined
//! out. Each kind of node decides how it sorts; a product, a sum and a list hand their parts the
//! same contract, so the choices stay with the variant that makes them.
//!
//! Positions are the state: `index[q]` is the entry at position `q`, naming a row of the node, and
//! `labels[q]` the position where `q`'s run starts. At the top an entry is the node's row; below a
//! sum's lane or a list's element position, a level is handed only the positions still tied, and an
//! entry `i` names row `at[i]` of the node, `at` being as long as the positions it was handed (see
//! [`At`]), so that a level reads its node only at those rows (DESIGN.md, the locality rule). The
//! runs still to sort, those of more than one position, are passed as ranges (`Ties`), so a sort's
//! work is proportional to the positions still tied, not to all of them. A sort permutes the
//! positions of each run it is given among themselves, stably, writes their labels, and returns the
//! runs of more than one position left: positions whose rows are equal on the column, still to be
//! told apart by whatever follows.

use crate::flat::col::{Affine, ColData, ColRef, Kind};
use crate::flat::heap::{BoundsIn, Heap, NodeKind, MISS, NONE, V};
use crate::flat::heap::path::Step;
use super::SIGN;

/// Runs of more than one position, as `(start, end)` position ranges, in no particular order:
/// each run sorts on its own, so nothing needs them ascending.
pub(super) type Ties = Vec<(usize, usize)>;

/// Drops the runs that a sort limit makes moot (see [`Heap::sort_limited`]): applied to the
/// runs each column leaves, at the top only, where runs are in the positions the limit counts.
pub(crate) type Prune<'p> = Option<&'p dyn Fn(Ties) -> Ties>;

/// The rows the entries of `index` name: entry `i` is row `at[i]` of the node, or with `None`
/// row `i` itself (the top, where the positions are every row).
type At<'r> = Option<&'r [usize]>;

/// The positions a sort reorders, which every level works on in place: `index[q]` is the entry
/// at position `q`, and `labels[q]` the position where its run starts.
pub(super) struct Order<'s> {
    pub(super) labels: &'s mut [u64],
    pub(super) index: &'s mut [usize],
}

/// What a level is asked beyond sorting its runs. `keep` drops the runs each column leaves that a
/// sort limit makes moot (see [`Heap::sort_limited`]); `emit` asks for the rows at the sorted
/// positions, which only the top does; `last` says no column follows, so the runs left need not
/// be found, and come back empty.
#[derive(Clone, Copy)]
pub(super) struct Ask<'p> {
    pub(super) keep: Prune<'p>,
    pub(super) emit: bool,
    pub(super) last: bool,
}

/// A field packed into a sort word: its node, its least word, and its bits.
type Packed = (usize, u64, u32);

/// Order words travelling with their rows, as `(word, row)`.
type Keyed = Vec<(u64, usize)>;

impl<'a> Heap<'a> {
    /// Sort the positions of node `n` within the runs `ties`, its entries naming rows through
    /// `at` (see the module).
    pub(super) fn sort_node(&mut self, n: usize, at: At, o: &mut Order, ties: Ties) -> Ties {
        self.sort_at(n, at, o, ties, Ask { keep: None, emit: false, last: false }).0
    }

    /// [`Heap::sort_node`], and with `ask.emit` the rows at the sorted positions as a new node
    /// (count 1). A leaf's column comes out of its sort, from the words it sorted by, and a
    /// product's fields out of theirs; a field the sort did not reach, and a sum or a list of
    /// more than one element per row, are gathered by the final positions. Only the top
    /// emits, where `at` is `None`.
    ///
    /// With `ask.last`, no column follows: the runs left need not be found, and come back empty.
    /// With `ask.keep`, the runs each column leaves pass through it first (a sort limit's
    /// pruning; see [`Heap::sort_limited`]).
    pub(super) fn sort_at(&mut self, n: usize, at: At, o: &mut Order, ties: Ties, ask: Ask) -> (Ties, Option<V>) {
        let Ask { keep, emit, last } = ask;
        debug_assert!(!emit || at.is_none());
        if ties.is_empty() { return (ties, emit.then(|| self.rows_at(n, o.index))); }
        // A route is read through its positions, not copied: each entry names the base row
        // the route's row does, and the base sorts at those rows. Copying it first would
        // read every element under it, where the sort reads only what tells rows apart; a
        // gather by the permutation makes a route again, so nothing later pays for the copy
        // either. The positions are read only at the rows asked for (every row at the top).
        // A route that misses one of those rows is copied (the copy holds the defaults).
        if let NodeKind::Select { base, positions } = self.hdrs[n].kind {
            let step = Step::At(self.positions(positions));
            let rows: Vec<usize> = match at { None => (0..self.hdrs[n].rows).map(|r| step.apply(r)).collect(), Some(a) => a.iter().map(|&i| step.apply(i)).collect() };
            if !rows.contains(&MISS) {
                let (ties, _) = self.sort_at(base, Some(&rows), o, ties, Ask { emit: false, ..ask });
                return (ties, emit.then(|| self.rows_at(n, o.index)));
            }
        }
        self.flat_node(n);
        match self.hdrs[n].kind {
            NodeKind::Leaf { col, kind } if col != NONE => {
                let mut words = emit.then(Vec::new);
                let ties = self.sort_leaf(col, at, o, &ties, last, words.as_mut());
                (ties, words.map(|w| self.leaf_of_words(col, kind, w)))
            }
            NodeKind::Leaf { .. } => { label_runs(o.labels, &ties); (ties, emit.then(|| self.rows_at(n, o.index))) }
            NodeKind::Prod { .. } => {
                // A product orders as the sequence of its fields with nested products spread out.
                let mut kids = Vec::new();
                self.fields(n, emit, &mut kids);
                let (ties, fields) = self.sort_prod(&kids, at, o, ties, ask);
                (ties, emit.then(|| self.rebuild(n, &mut fields.into_iter())))
            }
            NodeKind::Sum { .. } => { let ties = self.sort_sum(n, at, keep, o, ties); (ties, emit.then(|| self.rows_at(n, o.index))) }
            NodeKind::List { elems, .. } => {
                if self.ends(n).width() == Some(1) {
                    // Row `r` is element `r`: the rows sort, and come out, as their elements.
                    let rows = o.index.len();
                    let (ties, sorted) = self.sort_at(elems, at, o, ties, ask);
                    return (ties, sorted.map(|e| self.list(BoundsIn::Stride { k: 1, rows }, e)));
                }
                let ties = self.sort_list(n, elems, at, o, ties, ask);
                (ties, emit.then(|| self.rows_at(n, o.index)))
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

    /// A leaf over order words, at the storage of column `col` (a constant at its leaf's, `kind`).
    fn leaf_of_words(&mut self, col: usize, kind: Kind, words: Vec<u64>) -> V {
        let data = match self.col(col) {
            ColRef::U8(_) => ColData::u8(words.into_iter().map(|w| w as u8).collect()),
            ColRef::F64(_) => ColData::f64(words.into_iter().map(|w| f64::from_bits(if w >> 63 == 1 { w ^ SIGN } else { !w })).collect()),
            ColRef::Affine(f) if f.b == 0 => return self.affine_leaf(Affine::constant(f.a, words.len()), kind),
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
        self.sort_at(n, None, &mut Order { labels: &mut labels, index: &mut index }, ties, Ask { keep: None, emit: false, last: true });
        let (mut ranks, mut rank) = (vec![0; m], 0);
        for q in 0..m {
            if q > 0 && labels[q] as usize == q { rank += 1; }
            ranks[index[q]] = rank;
        }
        ranks
    }

    /// A leaf: by its order words, read at its storage (the storage matched once) at the rows
    /// the entries name. With `out`, also each position's word after the sort.
    fn sort_leaf(&self, col: usize, at: At, o: &mut Order, ties: &[(usize, usize)], last: bool, out: Option<&mut Vec<u64>>) -> Ties {
        let c = self.col(col);
        // A constant orders nothing; otherwise `a + b * r` orders as `r` does, or reversed.
        if let ColRef::Affine(f) = c {
            if f.b == 0 {
                label_runs(o.labels, ties);
                if let Some(out) = out { out.clear(); out.resize(o.index.len(), f.a as u64 ^ SIGN); }
                return ties.to_vec();
            }
        }
        // `w` the word at a row of the leaf, read at the row entry `i` names.
        with_words!(c, |w| match at {
            None => by_words(o, ties, last, |_, i| w(i), out),
            Some(at) => by_words(o, ties, last, |_, i| w(at[i]), out),
        })
    }

    /// The fields of product `n`, nested products spread out, in order.
    pub(super) fn fields(&mut self, n: usize, emit: bool, out: &mut Vec<usize>) {
        let NodeKind::Prod { start, n: k } = self.hdrs[n].kind else { unreachable!() };
        for i in 0..k {
            // A routed field stays one field, read through its route by `sort_at`; a routed
            // product orders as its fields do, so not spreading it changes no order. When the
            // sort emits rows (at the top, where every row is read), a route that misses a row
            // is resolved here, as `sort_at` would resolve it, so that the fields listed are the
            // fields `rebuild` finds. Below the top `sort_at` reads the route at the rows it is
            // asked for, and nothing here reads it.
            let kid = self.kids[start + i];
            if let (true, NodeKind::Select { positions, .. }) = (emit, self.hdrs[kid].kind) {
                if self.positions_of(positions).contains(&MISS) { self.flat_node(kid); }
            }
            if matches!(self.hdrs[kid].kind, NodeKind::Prod { .. }) { self.fields(kid, emit, out) } else { out.push(kid) }
        }
    }

    /// A product: its fields in turn, each within the runs the fields before it left. Leaf
    /// fields next to each other whose values span few enough bits sort as one packed word.
    ///
    /// With `emit`, each field's rows in sorted order. A field's rows are final once it has
    /// sorted, since later fields move positions only among rows equal on it; fields left
    /// when nothing is tied are gathered by the final positions.
    fn sort_prod(&mut self, kids: &[usize], at: At, o: &mut Order, mut ties: Ties, ask: Ask) -> (Ties, Vec<V>) {
        let Ask { keep, emit, last } = ask;
        let mut out: Vec<V> = Vec::new();
        // A product of no fields (unit) has all its rows equal: each run stays whole.
        if kids.is_empty() { label_runs(o.labels, &ties); }
        let mut i = 0;
        while i < kids.len() && !ties.is_empty() {
            match self.packed(&kids[i..], at, o.index) {
                Some((words, fields)) => {
                    let mut sorted = emit.then(Vec::new);
                    ties = prune(keep, by_words(o, &ties, last && i + fields.len() == kids.len(), |q, _| words[q], sorted.as_mut()));
                    if let Some(sorted) = sorted {
                        // Each field's words back out of the packed words, most significant first.
                        let mut shift = 64;
                        for &(kid, lo, bits) in &fields {
                            shift -= bits;
                            let mask = if bits == 0 { 0 } else { u64::MAX >> (64 - bits) };
                            let NodeKind::Leaf { col, kind } = self.hdrs[kid].kind else { unreachable!() };
                            let field = if col == NONE { self.rows_at(kid, o.index) } else {
                                // A field of no bits is constant: its least word throughout.
                                let w: Vec<u64> = if bits == 0 { vec![lo; sorted.len()] } else { sorted.iter().map(|&p| ((p >> shift) & mask) + lo).collect() };
                                self.leaf_of_words(col, kind, w)
                            };
                            out.push(field);
                        }
                    }
                    i += fields.len();
                }
                None => {
                    let (t, v) = self.sort_at(kids[i], at, o, ties, Ask { last: last && i + 1 == kids.len(), ..ask });
                    ties = prune(keep, t);
                    out.extend(v);
                    i += 1;
                }
            }
        }
        if emit { for &kid in &kids[i..] { let v = self.rows_at(kid, o.index); out.push(v); } }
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
            // `w` the word at a row of the leaf, read at the row each entry names.
            let words: Vec<u64> = with_words!(self.col(col), |w| match at {
                None => index.iter().map(|&i| w(i)).collect(),
                Some(at) => index.iter().map(|&i| w(at[i])).collect(),
            });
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
    fn sort_sum(&mut self, n: usize, at: At, keep: Prune, o: &mut Order, ties: Ties) -> Ties {
        let NodeKind::Sum { start, n: k, .. } = self.hdrs[n].kind else { unreachable!() };
        // The tag and lane offset at each entry: at the top every row's, otherwise those of
        // the rows `at` names, read there only.
        let (tags, offs) = match at { None => self.tag_columns(n), Some(at) => self.lanes_of(n, at) };
        let ties = prune(keep, by_words(o, &ties, false, |_, i| tags[i] as u64, None));
        // Every run now holds one tag: each lane sorts the runs of its tag.
        let by = crate::flat::kernels::by_lane(ties.len(), k, |r| tags[o.index[ties[r].0]]);
        let mut out = Vec::new();
        for lane in 0..k {
            if by.lane(lane).is_empty() { continue; }
            let runs: Ties = by.lane(lane).iter().map(|&r| ties[r]).collect();
            let kid = self.kids[start + lane];
            out.extend(self.sort_runs(kid, &runs, |i| offs[i], o));
        }
        out
    }

    /// A list, lexicographically, a row that is a prefix of another first (rows of one element
    /// sort as their elements; see [`Heap::sort_at`]). Rows of leaves compare as slices; other
    /// rows one element position at a time.
    fn sort_list(&mut self, n: usize, elems: usize, at: At, o: &mut Order, ties: Ties, ask: Ask) -> Ties {
        // Each entry's span of elements: at the top every row's, from the ends, otherwise those
        // of the rows `at` names, read there only.
        match at {
            None => {
                let ends = self.ends(n).to_vec();
                self.sort_spans(elems, |r| (if r == 0 { 0 } else { ends[r - 1] }, ends[r]), o, ties, ask)
            }
            Some(at) => {
                let spans = self.spans_of(n, at);
                self.sort_spans(elems, |i| spans[i], o, ties, ask)
            }
        }
    }

    /// [`Heap::sort_list`], with `span(i)` the elements of node `elems` in the row entry `i` names.
    fn sort_spans(&mut self, elems: usize, span: impl Fn(usize) -> (usize, usize), o: &mut Order, ties: Ties, ask: Ask) -> Ties {
        let Ask { keep, last, .. } = ask;
        let len = |i: usize| { let (a, z) = span(i); z - a };
        // Elements of one value decide nothing: rows order by their lengths.
        if self.one_value(elems) { return by_words(o, &ties, last, |_, i| len(i) as u64, None); }
        match self.hdrs[elems].kind {
            // Rows of leaves, a slice per row: one radix pass per digit of the rows still tied,
            // a digit being seven bytes and a count for bytes, one element otherwise.
            NodeKind::Leaf { col, .. } => match self.col(col) {
                // A run that a pass leaves whole first passes over the bytes its rows all share,
                // as lists of integers do below.
                ColRef::U8(s) => {
                    // Bytes each position's run has passed over, beyond a window per pass (one
                    // value per run); made when a run first passes over any.
                    let mut skip: Option<Vec<usize>> = None;
                    let at = |skip: &Option<Vec<usize>>, q: usize| skip.as_ref().map_or(0, |v| v[q]);
                    let (mut active, mut done, mut p, mut stalled) = (ties, Vec::new(), 0, Vec::new());
                    while !active.is_empty() {
                        for &(lo, hi) in &stalled {
                            let d = p + at(&skip, lo);
                            let k = shared(&o.index[lo..hi], |r| { let (a, z) = span(r); &s[(a + d).min(z)..z] });
                            if k > 0 { for x in &mut skip.get_or_insert_with(|| vec![0; o.index.len()])[lo..hi] { *x += k; } }
                        }
                        let runs = match &skip {
                            None => by_words(o, &active, false, |_, i| { let (a, z) = span(i); window_key(&s[(a + p).min(z)..z]) }, None),
                            Some(v) => by_words(o, &active, false, |q, i| { let (a, z) = span(i); window_key(&s[(a + p + v[q]).min(z)..z]) }, None),
                        };
                        p += WINDOW;
                        // A run's rows agree on everything so far: they all go on, or all end here.
                        let (go, end): (Ties, Ties) = crate::flat::kernels::parted(&prune(keep, runs), |&(lo, _)| len(o.index[lo]) > p + at(&skip, lo));
                        done.extend(end);
                        stalled = left_whole(&active, &go);
                        active = go;
                    }
                    done
                }
                // Integers held as words: as for other leaves, but each run of tied rows first
                // passes over the elements its rows all share, so that a position is sorted only
                // where some of the run's rows differ.
                ColRef::I64(v) => {
                    let rest = |r: usize, d: usize| { let (a, z) = span(r); &v[(a + d).min(z)..z] };
                    let shared = |rows: &[usize], d: usize| shared(rows, |r| rest(r, d));
                    by_shared_positions(keep, o, ties, len, shared, |o, go, p, skip| match skip {
                        None => by_words(o, go, false, |_, i| v[span(i).0 + p] as u64 ^ SIGN, None),
                        Some(s) => by_words(o, go, false, |q, i| v[span(i).0 + p + s[q]] as u64 ^ SIGN, None),
                    })
                }
                // Other leaves: the rows go on by the order word of their element at each position.
                c => with_words!(c, |w| by_positions(keep, o, ties, len, |o, go, p| {
                    by_words(o, go, false, |_, i| w(span(i).0 + p), None)
                })),
            },
            // Rows of anything else: the rows go on by their elements at each position, which the
            // elements' node sorts at those positions only.
            _ => by_positions(keep, o, ties, len, |o, go, p| {
                self.sort_runs(elems, go, |i| span(i).0 + p, o)
            }),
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
    fn sort_runs(&mut self, n: usize, runs: &[(usize, usize)], row: impl Fn(usize) -> usize, o: &mut Order) -> Ties {
        let qs: Vec<usize> = runs.iter().flat_map(|&(lo, hi)| lo..hi).collect();
        // The entries at those positions, and the rows of `n` they read: `n`'s own entries are
        // `0 .. qs.len()`, entry `k` naming row `rows[k]` and standing for entry `entries[k]` here.
        let entries: Vec<usize> = qs.iter().map(|&q| o.index[q]).collect();
        let rows: Vec<usize> = entries.iter().map(|&i| row(i)).collect();
        // The runs in the positions of `qs`.
        let mut sub = Vec::with_capacity(runs.len());
        let mut at = 0;
        for &(lo, hi) in runs { sub.push((at, at + hi - lo)); at += hi - lo; }
        let mut sub_labels: Vec<u64> = (0..qs.len() as u64).collect();
        let mut sub_index: Vec<usize> = (0..qs.len()).collect();
        let sub = self.sort_node(n, Some(&rows), &mut Order { labels: &mut sub_labels, index: &mut sub_index }, sub);
        for (k, &q) in qs.iter().enumerate() {
            o.index[q] = entries[sub_index[k]];
            o.labels[q] = qs[sub_labels[k] as usize] as u64;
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

/// Rows of a list, lexicographically, one element position `p` at a time over the runs still
/// tied, entry `i`'s row being `len(i)` elements long: rows that end at `p` first, then the
/// others by `refine(o, runs, p)`, which sorts the runs that go on by their element at `p` and
/// returns the runs it leaves tied.
fn by_positions(keep: Prune, o: &mut Order, ties: Ties, len: impl Fn(usize) -> usize, mut refine: impl FnMut(&mut Order, &Ties, usize) -> Ties) -> Ties {
    let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
    while !active.is_empty() {
        // Rows that end here come first in their runs, and are equal to each other.
        let runs = by_words(o, &active, false, |_, i| (len(i) > p) as u64, None);
        let (go, end): (Ties, Ties) = crate::flat::kernels::parted(&runs, |&(lo, _)| len(o.index[lo]) > p);
        done.extend(end);
        active = if go.is_empty() { go } else { prune(keep, refine(o, &go, p)) };
        p += 1;
    }
    done
}

/// [`by_positions`] for rows of integers held as words, where a run of tied positions may be
/// further along its rows than the pass count `p`. A run that a pass leaves whole had rows that
/// agreed on that element, and may agree on more: before the next pass it moves past the elements
/// `shared(rows, depth)` says its rows all share from there, which a slice comparison finds. Each
/// run is sorted by `refine(o, runs, p, skip)` at element `p + skip[q]` of position
/// `q` (`p` while no run has moved past any). Rows that share a long prefix then cost a
/// comparison per element rather than a pass per element; other rows cost a check per run left
/// whole.
fn by_shared_positions(keep: Prune, o: &mut Order, ties: Ties, len: impl Fn(usize) -> usize, shared: impl Fn(&[usize], usize) -> usize, mut refine: impl FnMut(&mut Order, &Ties, usize, Option<&[usize]>) -> Ties) -> Ties {
    // Elements each position's run has passed over, beyond one per pass (one value per run);
    // made when a run first passes over any.
    let mut skip: Option<Vec<usize>> = None;
    let at = |skip: &Option<Vec<usize>>, q: usize| skip.as_ref().map_or(0, |s| s[q]);
    // Runs the last pass left whole: their rows agreed on its element, so they may agree on more.
    let mut stalled: Ties = Vec::new();
    let (mut active, mut done, mut p) = (ties, Vec::new(), 0);
    while !active.is_empty() {
        for &(lo, hi) in &stalled {
            let k = shared(&o.index[lo..hi], p + at(&skip, lo));
            if k > 0 {
                let s = skip.get_or_insert_with(|| vec![0; o.index.len()]);
                for s in &mut s[lo..hi] { *s += k; }
            }
        }
        // Rows that end here come first in their runs, and are equal to each other.
        let runs = match &skip {
            None => by_words(o, &active, false, |_, i| (len(i) > p) as u64, None),
            Some(s) => by_words(o, &active, false, |q, i| (len(i) > p + s[q]) as u64, None),
        };
        let (go, end): (Ties, Ties) = crate::flat::kernels::parted(&runs, |&(lo, _)| len(o.index[lo]) > p + at(&skip, lo));
        done.extend(end);
        let next = if go.is_empty() { go.clone() } else { prune(keep, refine(o, &go, p, skip.as_deref())) };
        stalled = left_whole(&go, &next);
        active = next;
        p += 1;
    }
    done
}

/// The runs of `after` that are runs of `before` as they were: runs a pass left whole. Both lists
/// are in order of their starts.
fn left_whole(before: &Ties, after: &Ties) -> Ties {
    let mut out = Vec::new();
    let mut b = before.iter().peekable();
    for &run in after {
        while b.next_if(|&&(lo, _)| lo < run.0).is_some() {}
        if b.peek() == Some(&&run) { out.push(run); }
    }
    out
}

/// How many elements the rows `rows` all share from where `rest(row)` starts: the longest common
/// prefix of their rests, read sixteen elements at a time while they agree. Corgi's `shared`.
fn shared<'v, T: PartialEq + 'v>(rows: &[usize], rest: impl Fn(usize) -> &'v [T]) -> usize {
    let first = rest(rows[0]);
    let mut n = first.len();
    for &r in &rows[1..] {
        if n == 0 { break; }
        let row = rest(r);
        let most = n.min(row.len());
        let mut i = 0;
        while i + 16 <= most && first[i..i + 16] == row[i..i + 16] { i += 16; }
        while i < most && first[i] == row[i] { i += 1; }
        n = i;
    }
    n
}

/// The runs `ties` less those `keep` drops.
pub(super) fn prune(keep: Prune, ties: Ties) -> Ties {
    match keep { Some(f) => f(ties), None => ties }
}

/// Label each of `runs` as one run: each position's label its run's start.
fn label_runs(labels: &mut [u64], runs: &[(usize, usize)]) {
    for &(lo, hi) in runs { labels[lo..hi].fill(lo as u64); }
}

/// Sort each of the runs `ties` by a word per position, `word(q, o.index[q])` read before
/// anything moves, and label the runs it splits into; returns those of more than one
/// position. Stable. A run already in order moves nothing; up to a few hundred rows sort by
/// the standard stable sort (measured faster than a hand-written insertion sort for short
/// runs), more by a least significant digit radix sort over the bytes that vary.
///
/// With `out`, also each position's word after the sort: the sorted column, as words.
///
/// With `last`, nothing follows to tell tied positions apart, so the runs left are not
/// collected (the labels still are), and the result is empty.
fn by_words(o: &mut Order, ties: &[(usize, usize)], last: bool, word: impl Fn(usize, usize) -> u64, mut out: Option<&mut Vec<u64>>) -> Ties {
    let Order { labels, index } = o;
    if let Some(out) = out.as_deref_mut() { out.clear(); out.extend((0..index.len()).map(|q| word(q, index[q]))); }
    // `(word, row)` pairs: rows travel with their words, so nothing is read back through positions.
    let (mut pairs, mut scratch): (Keyed, Keyed) = (Vec::new(), Vec::new());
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
/// digits that vary. The rows travel with their words, so each pass reads in order.
///
/// As corgi's `sort_block`: digits are wider for more pairs (`digit_width`), and a word's digits
/// are read one of two ways, whichever leaves fewer passes: as the word is, sorting only the
/// digits that hold a bit some words differ in; or less the least word, sorting only the digits
/// below the spread. The second is the one for signed values either side of zero, whose order
/// words differ in every byte.
fn radix(pairs: &mut Keyed, next: &mut Keyed) {
    let n = pairs.len();
    let (lo, hi, all, any) = pairs.iter().fold((u64::MAX, 0, u64::MAX, 0), |(lo, hi, a, o), &(k, _)| (lo.min(k), hi.max(k), a & k, o | k));
    if lo >= hi { return; }
    let d = digit_width(n);
    let buckets = 1usize << d;
    let mask = (buckets - 1) as u64;
    let varying = all ^ any;
    let mut shifts: Vec<u32> = (0..(64 - varying.leading_zeros()).div_ceil(d)).map(|p| p * d).filter(|&s| (varying >> s) & mask != 0).collect();
    let spread = (64 - (hi - lo).leading_zeros()).div_ceil(d);
    let base = if (spread as usize) < shifts.len() { shifts = (0..spread).map(|p| p * d).collect(); lo } else { 0 };
    let mut counts = vec![0usize; shifts.len() * buckets];
    for &(k, _) in pairs.iter() {
        let k = k - base;
        for (p, &s) in shifts.iter().enumerate() { counts[p * buckets + ((k >> s) & mask) as usize] += 1; }
    }
    next.clear();
    next.resize(n, (0, 0));
    for (p, &s) in shifts.iter().enumerate() {
        let c = &mut counts[p * buckets..(p + 1) * buckets];
        if c.contains(&n) { continue; } // one value in this digit: nothing to move
        let mut at = 0;
        for x in c.iter_mut() { let k = *x; *x = at; at += k; }
        for &(k, r) in pairs.iter() {
            let b = (((k - base) >> s) & mask) as usize;
            next[c[b]] = (k, r);
            c[b] += 1;
        }
        std::mem::swap(pairs, next);
    }
}

/// Digit width for a radix pass over `n` pairs, as corgi's: at most `n / 16` buckets, so that
/// clearing and scanning the counts stays under a sixteenth of the work per pass.
fn digit_width(n: usize) -> u32 {
    if n >= (1 << 20) { 16 } else if n >= (1 << 15) { 11 } else { 8 }
}
