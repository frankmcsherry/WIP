//! Gather rows or spans from one or more sources. The merge writer also uses gather for structural payloads.
//! Row `i` of the result is row `offs[i]` of
//! source `srcs[tags[i]]`; [`Heap::gather_spans`] moves runs of rows at once, each run a start and
//! a length, where one length for every run ([`Lens::All`]) costs no more than the rows alone. A gather from one
//! source that is not a leaf makes a route rather than a copy. Resolving a route is a gather, so
//! routes and gather depend on each other, and both live in the arena's module.

use crate::flat::col::{by_kind, with_ints};
use crate::flat::col::{Affine, ColData, ColRef, Kind};
use std::hint::select_unpredictable;
use crate::flat::heap::{Ends, Heap, NodeKind, Slot, MISS, NONE, V};
use std::borrow::Cow;
use std::sync::Arc;

impl<'a> Heap<'a> {
    /// Row `i` of the result is row `offs[i]` of source `srcs[tags[i]]`. All sources have one
    /// shape. Sources are borrowed; the result is new headers, over new columns, or a route over
    /// the source when there is one source and it is not a leaf.
    pub fn gather(&mut self, srcs: &[&V], tags: &[usize], offs: &[usize]) -> V {
        assert_eq!(tags.len(), offs.len());
        if !self.routes { return self.gather_copy(srcs, tags, offs); }
        // One source, not a leaf: a route over it, holding the positions, rather than a copy.
        if let [src] = srcs {
            if !matches!(self.hdrs[src.0].kind, NodeKind::Leaf { .. }) {
                let rows = self.hdrs[src.0].rows;
                let positions = self.leaf(ColData::i64(offs.iter().map(|&o| if o < rows { o as i64 } else { -1 }).collect()));
                let out = self.route(src.0, positions.0);
                self.release(positions);
                return V(out);
            }
        }
        self.gather_copy(srcs, tags, offs)
    }

    /// Runs of rows, as a copy: run `i` is `lens.at(i)` rows of source `srcs[tags[i]]` from row
    /// `starts[i]`, the runs appended in order. Every run lies within its source's rows. Runs of one
    /// row each (`Lens::All(1)`) are a gather by rows; a caller that holds ranges passes them as
    /// they are, and leaves copy each as one slice.
    pub fn gather_spans(&mut self, srcs: &[&V], tags: &[usize], starts: &[usize], lens: Lens) -> V {
        assert_eq!(tags.len(), starts.len());
        lens.check(starts.len());
        V(per_source(srcs.len(), 0, |i| srcs[i].0, |ids| self.gather_runs(ids, tags, starts, lens)))
    }

    /// Rows `rows` of `src`: [`Heap::gather`] from one source.
    pub fn gather_rows(&mut self, src: &V, rows: &[usize]) -> V {
        self.gather(&[src], &vec![0; rows.len()], rows)
    }

    /// [`Heap::gather`] as a copy, never a route: for a caller that will read every row it
    /// gathers, such as a fold's state, where a route would only be resolved at once.
    pub fn gather_copy(&mut self, srcs: &[&V], tags: &[usize], offs: &[usize]) -> V {
        // The sources' header indices.
        V(per_source(srcs.len(), 0, |i| srcs[i].0, |ids| self.gather_runs(ids, tags, offs, Lens::All(1))))
    }

    /// [`Heap::gather`] by runs, the arena's one gather: the result is `lens.at(i)` rows of source
    /// `tags[i]` from row `starts[i]`, for each `i` in order. Runs of one row each
    /// (`Lens::All(1)`) are a gather by rows, where a start past its source's rows is a miss and
    /// reads as the default; longer runs lie within their source's rows. Leaves copy each run as
    /// one range; lists turn a run of rows into one run of elements; sums and routes, which name
    /// rows one at a time, take their runs as rows.
    pub(crate) fn gather_runs(&mut self, ids: &[usize], tags: &[usize], starts: &[usize], lens: Lens) -> usize {
        // A routed source is read through its route, not resolved first: its base is read in its
        // place, at positions composed with the rows.
        if ids.iter().any(|&id| self.is_route(id)) {
            let (rt, ro) = as_rows(tags, starts, lens);
            let (bases, offs) = self.through_routes(ids, &rt, &ro);
            return self.gather_runs(&bases, &rt, &offs, Lens::All(1));
        }
        let rows = lens.total(starts.len());
        let by_rows = matches!(lens, Lens::All(1));
        match self.hdrs[ids[0]].kind {
            NodeKind::Select { .. } => unreachable!("sources were read through their routes above"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
                // A constant, read anywhere in its rows, is the same constant (a miss reads zero).
                if let [src] = ids {
                    if let Some(k) = self.const_int(&V(*src)) {
                        let len = self.hdrs[*src].rows;
                        if !by_rows || starts.iter().all(|&o| o < len) { return self.affine_leaf(Affine::constant(k, rows), kind).0; }
                    }
                }
                // Integers stored at different widths, or affine, are read at their own storage
                // and written as `i64`, or as bytes when every source stands for bytes (a byte
                // constant among them).
                let Some(kind) = self.slice_kind(ids) else {
                    let (data, kind) = match self.common_kind(ids) {
                        Some(Kind::U8) => (ColData::u8(if by_rows { self.ints_at(ids, tags, starts, |x| x as u8) } else { self.int_runs(ids, tags, starts, lens, rows, |x| x as u8) }), Kind::U8),
                        _ => (ColData::i64(if by_rows { self.ints_at(ids, tags, starts, |x| x) } else { self.int_runs(ids, tags, starts, lens, rows, |x| x) }), Kind::I64),
                    };
                    let col = self.push_col(Slot::Local(data));
                    return self.push(rows, NodeKind::Leaf { col, kind });
                };
                let d = by_kind!(kind, T => {
                    let mut out: Vec<T> = Vec::with_capacity(rows);
                    self.with_leaves(ids, |c| c.get::<T>(), |srcs| {
                        // By rows, a start past its source's rows is a miss, and reads as the
                        // default; from one source the starts are read alone, not the tags.
                        match (by_rows, srcs) {
                            (true, [src]) => out.extend(starts.iter().map(|&o| src.get(o).copied().unwrap_or_default())),
                            (true, _) => out.extend(tags.iter().zip(starts).map(|(&t, &o)| srcs[t].get(o).copied().unwrap_or_default())),
                            (false, _) => copy_runs(&mut out, srcs, tags, starts, lens),
                        }
                    });
                    ColData::new(out)
                });
                let col = self.push_col(Slot::Local(d));
                self.push(rows, NodeKind::Leaf { col, kind })
            }
            NodeKind::Prod { n, .. } => {
                let mut out = Vec::new();
                let mut fids = Vec::new();
                for f in 0..n {
                    self.kid_of_each(ids, f, &mut fids);
                    let g = self.gather_runs(&fids, tags, starts, lens);
                    out.push(g);
                }
                let (start, n) = self.push_kids(out);
                self.push(rows, NodeKind::Prod { start, n })
            }
            NodeKind::List { .. } => {
                // A miss (only by rows) is an empty row.
                let misses = by_rows && tags.iter().zip(starts).any(|(&t, &o)| o >= self.hdrs[ids[t]].rows);
                // Picks of consecutive rows of one source, when enough of them, as runs.
                if by_rows && !misses {
                    if let Some((t, a, l)) = runs_of(tags, starts, lens) { return self.gather_runs(ids, &t, &a, Lens::Each(&l)); }
                }
                let eids = self.elems_of_each(ids);
                // Rows of one length `k` in every source (ignoring empty sources) stay so, unless
                // a miss makes an empty row.
                let mut stride: Option<usize> = None;
                let mut uniform = !misses;
                for &s in ids {
                    if self.hdrs[s].rows == 0 { continue; }
                    match self.ends(s).width() {
                        Some(k) if stride.is_none_or(|j| j == k) => stride = Some(k),
                        _ => uniform = false,
                    }
                }
                let (mut ea, mut el) = (Vec::with_capacity(tags.len()), Vec::with_capacity(tags.len()));
                let mut ends = Vec::with_capacity(if uniform { 0 } else { rows });
                // Each source's row ends, read once.
                per_source(ids.len(), Ends::Col(&[]), |i| self.ends(ids[i]), |views| {
                    let mut acc = 0i64;
                    for i in 0..tags.len() {
                        let a = starts[i];
                        let e = views[tags[i]];
                        if misses && a >= self.hdrs[ids[tags[i]]].rows {
                            // A missed row: no elements.
                            ends.push(acc);
                            ea.push(0);
                            el.push(0);
                            continue;
                        }
                        // After the test for a miss, whose start may be `usize::MAX`.
                        let z = a + lens.at(i);
                        let (ra, rz) = if a == z { (0, 0) } else { (e.start(a), e.end(z - 1)) };
                        if !uniform {
                            let shift = acc - ra as i64;
                            match e {
                                Ends::Col(c) => ends.extend(c[a..z].iter().map(|&x| x + shift)),
                                Ends::Affine(_) => ends.extend((a..z).map(|r| e.end(r) as i64 + shift)),
                            }
                        }
                        acc += (rz - ra) as i64;
                        ea.push(ra);
                        el.push(rz - ra);
                    }
                });
                let elems = self.gather_runs(&eids, tags, &ea, Lens::Each(&el));
                let ends = match (uniform, stride) {
                    (true, k) => self.push_affine(Affine::stride(k.unwrap_or(0), rows)),
                    _ => self.push_col(Slot::Local(ColData::i64(ends))),
                };
                self.push(rows, NodeKind::List { ends, elems })
            }
            NodeKind::Sum { n, .. } => {
                // A sum routes rows one at a time: its runs as rows. Each row's lane and offset in
                // its source, then rows grouped by lane (a counting sort, stable), so each lane
                // gathers one contiguous run of picks. Each source's picks demuxed, and read with
                // its tag and offset storages matched once.
                let (tags, offs) = as_rows(tags, starts, lens);
                let (tags, offs) = (&tags[..], &offs[..]);
                let (lane_of, within) = if ids.len() == 1 { self.lanes_of(ids[0], offs) } else {
                    let (mut lane_of, mut within) = (vec![0; rows], vec![0; rows]);
                    for (s, at) in demux(tags, ids.len()).into_iter().enumerate() {
                        let rs: Vec<usize> = at.iter().map(|&i| offs[i]).collect();
                        let (ls, ws) = self.lanes_of(ids[s], &rs);
                        for ((&i, l), w) in at.iter().zip(ls).zip(ws) { lane_of[i] = l; within[i] = w; }
                    }
                    (lane_of, within)
                };
                let mut starts = vec![0; n + 1];
                for &l in &lane_of { starts[l + 1] += 1; }
                for l in 0..n { starts[l + 1] += starts[l]; }
                let (mut ptags, mut poffs) = (Vec::new(), Vec::new());
                ptags.resize(rows, 0);
                poffs.resize(rows, 0);
                let mut new_offs = Vec::with_capacity(rows);
                let mut fill = Vec::new();
                fill.extend_from_slice(&starts[..n]);
                for i in 0..rows {
                    let l = lane_of[i];
                    let at = fill[l];
                    fill[l] += 1;
                    ptags[at] = tags[i];
                    poffs[at] = within[i];
                    new_offs.push((at - starts[l]) as i64);
                }
                let mut out = Vec::new();
                let mut lids = Vec::new();
                for l in 0..n {
                    self.kid_of_each(ids, l, &mut lids);
                    let (a, z) = (starts[l], starts[l + 1]);
                    let g = self.gather_runs(&lids, &ptags[a..z], &poffs[a..z], Lens::All(1));
                    out.push(g);
                }
                // Every row in one lane is a constant tag, at the row numbers.
                let one_lane = (0..n).find(|&l| starts[l + 1] - starts[l] == rows);
                let (t, o) = match one_lane {
                    Some(l) => (self.push_affine(Affine::constant(l as i64, rows)), self.push_affine(Affine::iota(rows))),
                    None => {
                        let mut t8 = Vec::new();
                        t8.extend(lane_of.iter().map(|&l| l as u8));
                        (self.push_col(Slot::Local(ColData::u8(t8))), self.push_col(Slot::Local(ColData::i64(new_offs))))
                    }
                };
                let (start, n) = self.push_kids(out);
                // Each lane holds its tag's rows in row order: the counting sort is stable.
                self.push(rows, NodeKind::Sum { tags: t, offs: o, start, n, in_order: true })
            }
        }
    }

    /// Child `i` of each source in `ids`, all products or all sums, into `out`.
    fn kid_of_each(&self, ids: &[usize], i: usize, out: &mut Vec<usize>) {
        out.clear();
        for &s in ids {
            let start = match (self.hdrs[ids[0]].kind, self.hdrs[s].kind) {
                (NodeKind::Prod { .. }, NodeKind::Prod { start, .. }) | (NodeKind::Sum { .. }, NodeKind::Sum { start, .. }) => start,
                _ => panic!("gather: shape mismatch"),
            };
            out.push(self.kids[start + i]);
        }
    }

    /// The elements node of each source in `ids`, all lists.
    fn elems_of_each(&self, ids: &[usize]) -> Vec<usize> {
        ids.iter().map(|&s| match self.hdrs[s].kind {
            NodeKind::List { elems, .. } => elems,
            _ => panic!("gather: shape mismatch"),
        }).collect()
    }

    /// Call `f` with the leaves of `ids` as slices.
    fn with_leaves<'s, T: 's>(&'s self, ids: &[usize], get: impl Fn(ColRef<'s>) -> &'s [T], f: impl FnOnce(&[&'s [T]])) {
        let slice = |id: usize| -> &'s [T] {
            match self.hdrs[id].kind {
                NodeKind::Leaf { col, .. } => if col == NONE { &[] } else { get(self.col(col)) },
                _ => panic!("gather: shape mismatch"),
            }
        };
        per_source::<&[T], _>(ids.len(), &[], |i| slice(ids[i]), f)
    }

    /// The first `n` rows of `v`, consuming it. In place where `v` is held alone, down to its
    /// leaves (a vector shortened, a header's row count lowered); a shared part, or a sum, is
    /// gathered instead.
    pub fn prefix(&mut self, v: V, n: usize) -> V {
        self.flat(&v);
        let id = v.0;
        if self.hdrs[id].rows == n { return v; }
        if self.hdrs[id].refs != 1 || matches!(self.hdrs[id].kind, NodeKind::Sum { .. }) {
            // Rows `0 .. n`, as one run.
            let out = self.gather_spans(&[&v], &[0], &[0], Lens::All(n));
            self.release(v);
            return out;
        }
        match self.hdrs[id].kind {
            NodeKind::Select { .. } => unreachable!("resolved on entry"),
            NodeKind::Leaf { col, kind } => if col != NONE {
                let col = self.truncate_col(col, n);
                self.hdrs[id].kind = NodeKind::Leaf { col, kind };
            },
            NodeKind::Prod { start, n: k } => {
                for i in start..start + k {
                    // The product's slot hands its count to the child's handle and takes the result's.
                    let c = self.prefix(V(self.kids[i]), n);
                    self.kids[i] = c.0;
                }
            }
            NodeKind::List { ends, elems } => {
                let ends = self.truncate_col(ends, n);
                let total = if n == 0 { 0 } else { self.col(ends).int(n - 1) as usize };
                let e = self.prefix(V(elems), total);
                self.hdrs[id].kind = NodeKind::List { ends, elems: e.0 };
            }
            NodeKind::Sum { .. } => unreachable!("gathered above"),
        }
        self.hdrs[id].rows = n;
        v
    }

    /// Keep a column's first `n` elements, returning the column that holds them: in place,
    /// unless another header or another `Arc` holds it too, in which case a new column takes a
    /// copy of the prefix.
    fn truncate_col(&mut self, col: usize, n: usize) -> usize {
        if self.crefs[col] > 1 {
            let d = self.col(col).prefix(n);
            self.release_col(col);
            return self.push_col(Slot::Local(d));
        }
        match &mut self.cols[col] {
            Slot::Local(d) => d.truncate(n),
            Slot::Shared(a) => match Arc::get_mut(a) {
                Some(d) => d.truncate(n),
                None => { let d = a.view().prefix(n); self.cols[col] = Slot::Local(d); }
            },
            Slot::Borrowed(l) => l.truncate(n),
            Slot::Dead => unreachable!("a live column"),
        }
        col
    }

    /// The storage that leaves `ids` share, ignoring empty leaves; `None` when integer leaves are
    /// stored at different widths.
    pub(super) fn common_kind(&self, ids: &[usize]) -> Option<Kind> {
        let kind_of = |s: usize| match self.hdrs[s].kind {
            NodeKind::Leaf { col, kind } => (col != NONE).then_some(kind),
            _ => panic!("gather: shape mismatch"),
        };
        let mut kinds = ids.iter().filter_map(|&s| kind_of(s));
        let Some(first) = kinds.next() else { return match self.hdrs[ids[0]].kind { NodeKind::Leaf { kind, .. } => Some(kind), _ => None } };
        if kinds.all(|k| k == first) { return Some(first); }
        assert!(ids.iter().filter_map(|&s| kind_of(s)).all(|k| k != Kind::F64), "gather: floats and integers in one column");
        None
    }

    /// The storage that leaves `ids` share as slices, as [`Heap::common_kind`]; `None` also when a
    /// leaf is affine, which has no slice to read.
    pub(super) fn slice_kind(&self, ids: &[usize]) -> Option<Kind> {
        let affine = ids.iter().any(|&s| matches!(self.hdrs[s].kind, NodeKind::Leaf { col, .. } if col != NONE && self.col(col).affine().is_some()));
        if affine { None } else { self.common_kind(ids) }
    }

    /// The integer leaves `ids` as affine columns, when every one is: each row is then its
    /// arithmetic alone.
    fn affines(&self, ids: &[usize]) -> Option<Vec<Affine>> {
        ids.iter().map(|&s| self.int_col(&V(s)).affine()).collect()
    }

    /// Integer leaves `ids` read at rows `offs` (row `i` from source `tags[i]`), each at its own
    /// storage (an affine column as `a + b * i`), written through `to` (`i64`, or bytes when every
    /// source stands for bytes). A position past a source's rows is a miss, and reads as zero.
    /// Several sources are read in one pass, as affine columns when all are ([`Heap::affines`]),
    /// else as [`Sources`]: each row's value is the same arithmetic whatever its source's
    /// storage, so no row chooses a storage.
    fn ints_at<T: Copy + Default>(&self, ids: &[usize], tags: &[usize], offs: &[usize], to: impl Fn(i64) -> T) -> Vec<T> {
        if let [s] = ids {
            let c = self.int_col(&V(*s));
            let len = c.len();
            return with_ints!(c, |f| offs.iter().map(|&o| if o < len { to(f(o)) } else { T::default() }).collect());
        }
        // A miss reads row 0, so the arithmetic does not overflow and the stand-ins are in
        // bounds, and is then zero.
        if let Some(fs) = self.affines(ids) {
            return tags.iter().zip(offs).map(|(&t, &o)| {
                let (f, hit) = (fs[t], o < fs[t].len);
                to(select_unpredictable(hit, f.at(select_unpredictable(hit, o, 0)), 0))
            }).collect();
        }
        let src = Sources::of(ids.iter().map(|&s| self.int_col(&V(s))));
        tags.iter().zip(offs).map(|(&t, &o)| {
            let s = &src.0[t];
            let hit = o < s.len;
            to(select_unpredictable(hit, s.at(select_unpredictable(hit, o, 0)), 0))
        }).collect()
    }

    /// Integer leaves `ids` read at runs of `lens.at(i)` rows from `starts[i]` of source `tags[i]`,
    /// appended in order (`rows` in all) through `to`, each run at its source's storage: one source
    /// with its storage matched once, several as in [`Heap::ints_at`], with no choice of storage
    /// per run.
    fn int_runs<T: Copy + Default>(&self, ids: &[usize], tags: &[usize], starts: &[usize], lens: Lens, rows: usize, to: impl Fn(i64) -> T) -> Vec<T> {
        let mut out = Vec::with_capacity(rows);
        let runs = (0..tags.len()).map(|i| (starts[i], starts[i] + lens.at(i)));
        if let [s] = ids {
            match self.int_col(&V(*s)) {
                ColRef::I64(s) => runs.for_each(|(a, z)| out.extend(s[a..z].iter().map(|&x| to(x)))),
                ColRef::U8(s) => runs.for_each(|(a, z)| out.extend(s[a..z].iter().map(|&x| to(x as i64)))),
                ColRef::Affine(f) => runs.for_each(|(a, z)| out.extend((a..z).map(|r| to(f.at(r))))),
                ColRef::F64(_) => panic!("integers expected, found floats"),
            }
            return out;
        }
        if let Some(fs) = self.affines(ids) {
            for (&t, (a, z)) in tags.iter().zip(runs) { for r in a..z { out.push(to(fs[t].at(r))); } }
            return out;
        }
        let src = Sources::of(ids.iter().map(|&s| self.int_col(&V(s))));
        for (&t, (a, z)) in tags.iter().zip(runs) {
            let s = &src.0[t];
            for r in a..z { out.push(to(s.at(r))); }
        }
        out
    }

    fn is_route(&self, n: usize) -> bool { matches!(self.hdrs[n].kind, NodeKind::Select { .. }) }

    /// Sources `ids` with each route replaced by its base, and `offs` read through the routes'
    /// positions. A miss, in `offs` or in a route, stays a miss.
    fn through_routes(&self, ids: &[usize], tags: &[usize], offs: &[usize]) -> (Vec<usize>, Vec<usize>) {
        let bases: Vec<usize> = ids.iter().map(|&id| match self.hdrs[id].kind { NodeKind::Select { base, .. } => base, _ => id }).collect();
        let at: Vec<Option<ColRef>> = ids.iter().map(|&id| match self.hdrs[id].kind {
            NodeKind::Select { positions, .. } => Some(self.positions(positions)),
            _ => None,
        }).collect();
        // Each source's picks demuxed, and read through its positions with their storage matched
        // once. A stored miss is -1, which reads back as `MISS`.
        let mut out = offs.to_vec();
        for (s, picks) in demux(tags, ids.len()).into_iter().enumerate() {
            let Some(p) = at[s] else { continue };
            let len = p.len();
            with_ints!(p, |q| for i in picks { let o = offs[i]; out[i] = if o < len { q(o) as usize } else { MISS }; });
        }
        (bases, out)
    }
}

/// `f` of each source's `item(i)`, for `i < n`: on the stack for up to 16 sources, so that a
/// gather from few sources allocates nothing for them.
fn per_source<T: Copy, R>(n: usize, fill: T, item: impl Fn(usize) -> T, f: impl FnOnce(&[T]) -> R) -> R {
    if n <= 16 {
        let mut on_stack = [fill; 16];
        for (i, slot) in on_stack[..n].iter_mut().enumerate() { *slot = item(i); }
        f(&on_stack[..n])
    } else {
        let many: Vec<T> = (0..n).map(item).collect();
        f(&many)
    }
}

/// The lengths of a gather's runs: one length for every run, or a length each. One length is
/// the affine case, and holds no buffer; `All(1)` is a gather by rows.
#[derive(Clone, Copy, Debug)]
pub enum Lens<'s> {
    All(usize),
    Each(&'s [usize]),
}

impl Lens<'_> {
    /// The length of run `i`.
    #[inline]
    pub fn at(&self, i: usize) -> usize {
        match self { Lens::All(k) => *k, Lens::Each(l) => l[i] }
    }
    /// The rows of `runs` runs.
    pub fn total(&self, runs: usize) -> usize {
        match self { Lens::All(k) => k * runs, Lens::Each(l) => l.iter().sum() }
    }
    fn check(&self, runs: usize) {
        if let Lens::Each(l) = self { assert_eq!(l.len(), runs); }
    }
}

/// Runs of `lens.at(i)` rows from `starts[i]` of source `tags[i]`, as one (source, row) pair per
/// row: borrowed when every run is one row already.
fn as_rows<'s>(tags: &'s [usize], starts: &'s [usize], lens: Lens) -> (Cow<'s, [usize]>, Cow<'s, [usize]>) {
    if let Lens::All(1) = lens { return (Cow::Borrowed(tags), Cow::Borrowed(starts)); }
    let rows = lens.total(starts.len());
    let (mut rt, mut ro) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
    for i in 0..tags.len() {
        let k = lens.at(i);
        rt.extend(std::iter::repeat_n(tags[i], k));
        ro.extend(starts[i]..starts[i] + k);
    }
    (Cow::Owned(rt), Cow::Owned(ro))
}

/// Runs of `lens.at(i)` elements from `starts[i]` of source `tags[i]`, appended in order. Runs of
/// one element are read by index, from one source without reading the tags. A short run is copied
/// element by element: a `memcpy` call per run costs more than the copy for the runs of a few
/// elements that appending enlisted values makes.
fn copy_runs<T: Copy, S: std::ops::Deref<Target = [T]>>(out: &mut Vec<T>, srcs: &[S], tags: &[usize], starts: &[usize], lens: Lens) {
    match (lens, srcs) {
        (Lens::All(1), [src]) => out.extend(starts.iter().map(|&o| src[o])),
        (Lens::All(1), _) => out.extend(tags.iter().zip(starts).map(|(&t, &o)| srcs[t][o])),
        _ => for i in 0..tags.len() {
            let src = &srcs[tags[i]][starts[i]..starts[i] + lens.at(i)];
            if src.len() <= 8 { for &x in src { out.push(x); } } else { out.extend_from_slice(src); }
        },
    }
}

/// The positions of `tags` that name each source, in order: one pass over the tags.
fn demux(tags: &[usize], sources: usize) -> Vec<Vec<usize>> {
    let mut out = vec![Vec::new(); sources];
    if sources == 1 { out[0] = (0..tags.len()).collect(); return out; }
    for (i, &t) in tags.iter().enumerate() { out[t].push(i); }
    out
}

/// Integer sources, each read as one sum whatever its storage (see [`Source`]).
struct Sources<'s>(Vec<Source<'s>>);

/// An integer source as `p + q * i + wide[i & mw] + bytes[i & mb]`: a slice is read through its
/// mask, an affine column is `p` and `q`, and the parts it does not have are zero, a one-zero
/// stand-in read through a zero mask. A source with no rows is all stand-in, as every pick of it
/// misses.
struct Source<'s> {
    wide: &'s [i64],
    bytes: &'s [u8],
    mw: usize,
    mb: usize,
    p: i64,
    q: i64,
    len: usize,
}

impl Source<'_> {
    /// Row `i`, which is less than `len`, or zero when `len` is zero.
    #[inline]
    fn at(&self, i: usize) -> i64 {
        self.p + self.q * i as i64 + self.wide[i & self.mw] + self.bytes[i & self.mb] as i64
    }
}

impl<'s> Sources<'s> {
    fn of(cols: impl Iterator<Item = ColRef<'s>>) -> Self {
        let none = Source { wide: &[0], bytes: &[0], mw: 0, mb: 0, p: 0, q: 0, len: 0 };
        Sources(cols.map(|c| match c {
            _ if c.len() == 0 => Source { ..none },
            ColRef::I64(s) => Source { wide: s, mw: usize::MAX, len: s.len(), ..none },
            ColRef::U8(s) => Source { bytes: s, mb: usize::MAX, len: s.len(), ..none },
            ColRef::Affine(f) => Source { p: f.a, q: f.b, len: f.len, ..none },
            ColRef::F64(_) => panic!("integers expected, found floats"),
        }).collect())
    }
}

/// The runs `tags`, `starts` and `lens` describe, with each run that continues the one before it
/// (the same source, from the row where that one ends) joined to it; `None` when fewer than a
/// quarter of the runs join, as the joined runs would not pay for the passes that find them.
/// Without a branch on the data: one pass counts the joins, and one writes each joined run's first
/// entry, moving past it only where a run does not join.
pub(crate) fn runs_of(tags: &[usize], starts: &[usize], lens: Lens) -> Option<(Vec<usize>, Vec<usize>, Vec<usize>)> {
    let n = tags.len();
    if n < 2 { return None; }
    let joins = |i: usize| (tags[i] == tags[i - 1]) & (starts[i] == starts[i - 1] + lens.at(i - 1));
    let joined: usize = (1..n).map(|i| joins(i) as usize).sum();
    if joined * 4 < n { return None; }
    let runs = n - joined;
    // The first entry of each joined run, and `n` after the last.
    let mut first = vec![0usize; runs + 1];
    let mut w = 1usize;
    for i in 1..n {
        first[w.min(runs)] = i;
        w += !joins(i) as usize;
    }
    first[runs] = n;
    let (mut rt, mut rs, mut rl) = (Vec::with_capacity(runs), Vec::with_capacity(runs), Vec::with_capacity(runs));
    for r in 0..runs {
        let (a, z) = (first[r], first[r + 1]);
        rt.push(tags[a]);
        rs.push(starts[a]);
        rl.push(starts[z - 1] + lens.at(z - 1) - starts[a]);
    }
    Some((rt, rs, rl))
}
