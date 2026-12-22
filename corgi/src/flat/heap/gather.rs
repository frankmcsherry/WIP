//! Gather rows or spans from one or more sources. The merge writer also uses gather for structural payloads.
//! Row `i` of the result is row `offs[i]` of
//! source `srcs[tags[i]]`; [`Heap::gather_spans`] moves runs of rows at once, each run a start and
//! a length, where one length for every run ([`Lens::All`]) costs no more than the rows alone. A gather from one
//! source that is not a leaf makes a route rather than a copy. Resolving a route is a gather, so
//! routes and gather depend on each other, and both live in the arena's module.

use crate::flat::col::{with_ints, with_offs};
use crate::flat::col::{ColData, ColRef, IntRef, IntWriter, Ints, Kind, Off};
use crate::flat::heap::{Ends, Heap, ListEnds, NodeKind, Slot, SumOffs, MISS, NONE, V};
use crate::flat::kernels::by_lane;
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
                let positions = self.leaf(ColData::ints(positions_ints(offs, rows)));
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
        for (i, (&tag, &start)) in tags.iter().zip(starts).enumerate() {
            let end = start.checked_add(lens.at(i)).expect("span end overflow");
            assert!(end <= self.rows(srcs[tag]), "span exceeds source");
        }
        V(per_source(srcs.len(), 0, |i| srcs[i].0, |ids| self.gather_runs(ids, tags, starts, lens)))
    }

    /// Rows `rows` of `src`: [`Heap::gather`] from one source.
    pub fn gather_rows(&mut self, src: &V, rows: &[usize]) -> V {
        self.gather(&[src], &vec![0; rows.len()], rows)
    }

    /// [`Heap::gather`] as a copy, never a route: for a caller that will read every row it
    /// gathers, such as a fold's state, where a route would only be resolved at once.
    pub(crate) fn gather_copy(&mut self, srcs: &[&V], tags: &[usize], offs: &[usize]) -> V {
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
            NodeKind::Opaque(i) => { assert_eq!(rows, 0); self.push(0, NodeKind::Opaque(i)) }
            NodeKind::Select { .. } => unreachable!("sources were read through their routes above"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
                // A constant, read anywhere in its rows, is the same constant (a miss reads zero).
                if let [src] = ids {
                    if let Some(k) = self.const_int(&V(*src)) {
                        let len = self.hdrs[*src].rows;
                        if !by_rows || starts.iter().all(|&o| o < len) { return self.leaf(ColData::constant(k, rows)).0; }
                    }
                }
                let d = if kind == Kind::F64 {
                    let mut out: Vec<f64> = Vec::with_capacity(rows);
                    self.with_leaves(ids, |c| c.f64s(), |srcs| copy_rows(&mut out, srcs, tags, starts, lens, 0.0));
                    ColData::f64(out)
                } else {
                    ColData::ints(self.gather_ints(ids, tags, starts, lens, rows))
                };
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
                let mut ends: Vec<usize> = Vec::with_capacity(if uniform { 0 } else { rows });
                // Each source's row ends, read once.
                per_source(ids.len(), Ends::Stride { k: 0, rows: 0 }, |i| self.ends(ids[i]), |views| {
                    let mut acc = 0usize;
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
                            // Each end moved by the same amount, `acc - ra`, which may be negative.
                            let shift = acc.wrapping_sub(ra);
                            match e {
                                Ends::Col(c) => with_offs!(c.offs, |s| { let b = c.base; ends.extend(s[a..z].iter().map(|&x| (b.wrapping_add(x.get() as i64) as usize).wrapping_add(shift))) }),
                                Ends::Stride { .. } => ends.extend((a..z).map(|r| e.end(r).wrapping_add(shift))),
                            }
                        }
                        acc += rz - ra;
                        ea.push(ra);
                        el.push(rz - ra);
                    }
                });
                let elems = self.gather_runs(&eids, tags, &ea, Lens::Each(&el));
                let ends = match (uniform, stride) {
                    (true, k) => ListEnds::Stride(k.unwrap_or(0)),
                    _ => ListEnds::Col(self.push_col(Slot::Local(ColData::ints(crate::flat::heap::ends_ints(&ends))))),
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
                    let by_source = by_lane(rows, ids.len(), |i| tags[i], |i| i, false);
                    for (s, &id) in ids.iter().enumerate() {
                        let at = by_source.lane(s);
                        let rs: Vec<usize> = at.iter().map(|&i| offs[i]).collect();
                        let (ls, ws) = self.lanes_of(id, &rs);
                        for ((&i, l), w) in at.iter().zip(ls).zip(ws) { lane_of[i] = l; within[i] = w; }
                    }
                    (lane_of, within)
                };
                let by = by_lane(rows, n, |i| lane_of[i], |i| (tags[i], within[i]), true);
                let (ptags, poffs): (Vec<usize>, Vec<usize>) = by.items.iter().copied().unzip();
                let mut out = Vec::new();
                let mut lids = Vec::new();
                for l in 0..n {
                    self.kid_of_each(ids, l, &mut lids);
                    let (a, z) = (by.starts[l], by.starts[l + 1]);
                    let g = self.gather_runs(&lids, &ptags[a..z], &poffs[a..z], Lens::All(1));
                    out.push(g);
                }
                // Every row in one lane is a constant tag, at the row numbers.
                let one_lane = (0..n).find(|&l| by.lane(l).len() == rows);
                let (t, o) = match one_lane {
                    Some(l) => (self.push_const(l as i64, rows), SumOffs::IOTA),
                    None => {
                        let mut t8 = Vec::new();
                        t8.extend(lane_of.iter().map(|&l| l as u8));
                        let tags = ColData::ints(Ints::bytes(t8, 0, n as i64 - 1));
                        (self.push_col(Slot::Local(tags)), SumOffs::of(self.push_col(Slot::Local(ColData::ints(places_ints(&by.places, rows))))))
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
    pub(crate) fn prefix(&mut self, v: V, n: usize) -> V {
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
            NodeKind::Opaque(_) => assert_eq!(n, 0),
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
                let ends = match ends { ListEnds::Stride(k) => ListEnds::Stride(k), ListEnds::Col(c) => ListEnds::Col(self.truncate_col(c, n)) };
                let total = match ends { _ if n == 0 => 0, ListEnds::Stride(k) => k * n, ListEnds::Col(c) => self.col(c).int(n - 1) as usize };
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

    /// Integer leaves `ids` gathered by runs (see [`Heap::gather_runs`]): by rows a start past its
    /// source's rows is a miss, and reads as zero. Sources in one frame (one base and width) copy
    /// their offsets, a miss as zero's offset, when the frame holds zero or there is
    /// no miss. Otherwise the offsets are written at the frame the sources' bounds (and zero, for
    /// a miss) need, each source's runs in one loop at its storage.
    fn gather_ints(&self, ids: &[usize], tags: &[usize], starts: &[usize], lens: Lens, rows: usize) -> Ints {
        let by_rows = matches!(lens, Lens::All(1));
        let cols: Vec<ColRef> = ids.iter().map(|&s| self.int_col(&V(s))).collect();
        let live = || cols.iter().filter(|c| c.len() > 0);
        let (mut lo, mut hi) = live().map(|c| c.int_bounds()).fold((i64::MAX, i64::MIN), |(l, h), (a, b)| (l.min(a), h.max(b)));
        if lo > hi { (lo, hi) = (0, 0); }
        // One frame: the offsets copy.
        let frame: Option<IntRef> = match live().next() {
            Some(ColRef::Int(r)) if live().all(|c| matches!(c, ColRef::Int(q) if q.same_frame(*r))) => Some(*r),
            _ => None,
        };
        // Whether a start misses: only by rows. Where the frame holds zero, the
        // bounds take zero whether or not a start misses, with no pass to find out.
        let holds_zero = frame.is_some_and(|r| r.lane().offset(0).is_some_and(|z| z <= r.offs.width().max()));
        let misses = by_rows && (holds_zero || match &cols[..] {
            [c] => { let len = c.len(); starts.iter().any(|&o| o >= len) }
            _ => tags.iter().zip(starts).any(|(&t, &o)| o >= cols[t].len()),
        });
        if misses { (lo, hi) = (lo.min(0), hi.max(0)); }
        if let Some(r) = frame {
            let zero = 0i64.wrapping_sub(r.base) as u64;
            if !misses || holds_zero {
                fn go<W: Off>(cols: &[ColRef], tags: &[usize], starts: &[usize], lens: Lens, rows: usize, zero: u64) -> Vec<W> {
                    let srcs: Vec<&[W]> = cols.iter().map(|c| match c { ColRef::Int(q) => q.offs_as::<W>().unwrap_or(&[]), _ => &[] }).collect();
                    let mut out = Vec::with_capacity(rows);
                    copy_rows(&mut out, &srcs, tags, starts, lens, W::new(zero));
                    out
                }
                let offs = crate::flat::col::by_width!(r.offs.width(), W => W::wrap(go::<W>(&cols, tags, starts, lens, rows, zero)));
                return Ints { base: r.base, lo, hi, offs };
            }
        }
        // Several sources by rows: a match per row on the source's storage, which needs no pass
        // to split the rows by source.
        if by_rows && cols.len() > 1 {
            let mut w = crate::flat::col::IntWriter::new(lo, hi, rows);
            let mut buf = crate::flat::col::block_buf(rows);
            for (ct, co) in tags.chunks(crate::flat::col::BLOCK).zip(starts.chunks(crate::flat::col::BLOCK)) {
                for ((b, &t), &o) in buf.iter_mut().zip(ct).zip(co) { let c = cols[t]; *b = if o < c.len() { c.int(o) } else { 0 }; }
                w.extend(&buf[..ct.len()]);
            }
            return w.finish();
        }
        // Sources in different frames: the output's frame from the bounds, and each source's runs
        // copied into it in one loop per source, its offsets moved to the output's base. The runs
        // are listed by source first, so that each source's storage is matched once.
        let (base, width) = crate::flat::col::plan(lo, hi);
        let n = tags.len();
        // `order` the runs by source, source `t`'s at `bounds[t] .. bounds[t + 1]`.
        let mut bounds = vec![0usize; cols.len() + 1];
        let order: Option<Vec<usize>> = (cols.len() > 1).then(|| {
            for &t in tags { bounds[t + 1] += 1; }
            for t in 0..cols.len() { bounds[t + 1] += bounds[t]; }
            let mut at = bounds.clone();
            let mut order = vec![0usize; n];
            for (i, &t) in tags.iter().enumerate() { order[at[t]] = i; at[t] += 1; }
            order
        });
        if order.is_none() { bounds[1] = n; }
        // Where each run starts in the output: `i * k` for runs of one length `k`.
        let dst: Vec<usize> = match lens {
            Lens::All(_) => Vec::new(),
            Lens::Each(ls) => { let mut d = 0; ls.iter().map(|&l| { d += l; d - l }).collect() }
        };
        let stride = match lens { Lens::All(k) => k, Lens::Each(_) => 0 };
        let zero = 0i64.wrapping_sub(base) as u64;
        // Source `src`'s runs, `qs` (positions in `order`, or every run for one source), into `out`.
        #[allow(clippy::too_many_arguments)]
        fn copy<S: Off, D: Off>(src: &[S], delta: i64, qs: std::ops::Range<usize>, order: Option<&[usize]>, starts: &[usize], lens: Lens, dst: &[usize], stride: usize, by_rows: bool, out: &mut [D]) {
            // By rows (one source), each run one row: a read at each start, a miss (past the
            // source) left as zero.
            if by_rows {
                debug_assert!(order.is_none());
                for (o, &a) in out.iter_mut().zip(starts) { if let Some(x) = src.get(a) { *o = D::new((x.get() as i64).wrapping_add(delta) as u64); } }
                return;
            }
            for q in qs {
                let i = order.map_or(q, |o| o[q]);
                let (a, d) = (starts[i], if dst.is_empty() { i * stride } else { dst[i] });
                for (o, x) in out[d..d + lens.at(i)].iter_mut().zip(&src[a..]) { *o = D::new((x.get() as i64).wrapping_add(delta) as u64); }
            }
        }
        let offs = crate::flat::col::by_width!(width, D => {
            let mut out: Vec<D> = vec![D::new(zero); rows];
            for (t, c) in cols.iter().enumerate() {
                let ColRef::Int(r) = c else { unreachable!("integer sources") };
                let qs = bounds[t]..bounds[t + 1];
                let delta = r.base.wrapping_sub(base);
                crate::flat::col::by_width!(r.offs.width(), S => copy::<S, D>(r.offs_as::<S>().unwrap(), delta, qs, order.as_deref(), starts, lens, &dst, stride, by_rows, &mut out));
            }
            D::wrap(out)
        });
        Ints { base, lo, hi, offs }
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
        // once. A stored miss is past the base's rows, or -1, which reads back as `MISS`.
        let mut out = offs.to_vec();
        let by_source = by_lane(tags.len(), ids.len(), |i| tags[i], |i| i, false);
        for (s, &p) in at.iter().enumerate() {
            let Some(p) = p else { continue };
            let picks = by_source.lane(s);
            let len = p.len();
            with_ints!(p, |q| for &i in picks { let o = offs[i]; out[i] = if o < len { pos(q(o)) } else { MISS }; });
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
/// held as that one length, with no buffer; `All(1)` is a gather by rows.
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
/// one element are a gather by rows, where a start past its source's rows is a miss and reads as
/// `miss`; from one source the starts are read alone, not the tags. A short run is copied
/// element by element: a `memcpy` call per run costs more than the copy for the runs of a few
/// elements that appending enlisted values makes.
fn copy_rows<T: Copy, S: std::ops::Deref<Target = [T]>>(out: &mut Vec<T>, srcs: &[S], tags: &[usize], starts: &[usize], lens: Lens, miss: T) {
    match (lens, srcs) {
        (Lens::All(1), [src]) => pick_one(out, src, starts, miss),
        (Lens::All(1), _) => pick(out, srcs, tags, starts, miss),
        _ => for i in 0..tags.len() {
            let src = &srcs[tags[i]][starts[i]..starts[i] + lens.at(i)];
            if src.len() <= 8 { for &x in src { out.push(x); } } else { out.extend_from_slice(src); }
        },
    }
}

/// Rows `starts` of `src`, appended; one past its rows reads as `miss`. A function of its own, as
/// is [`pick`], so that the loop's few values stay in registers: compiled into the gather, whose
/// match on the width surrounds it, the loop kept its place in `tags` on the stack.
#[inline(never)]
fn pick_one<T: Copy>(out: &mut Vec<T>, src: &[T], starts: &[usize], miss: T) {
    out.extend(starts.iter().map(|&o| src.get(o).copied().unwrap_or(miss)));
}

/// Row `starts[i]` of source `tags[i]`, for each `i`, appended; one past its source's rows reads
/// as `miss`.
#[inline(never)]
fn pick<T: Copy, S: std::ops::Deref<Target = [T]>>(out: &mut Vec<T>, srcs: &[S], tags: &[usize], starts: &[usize], miss: T) {
    out.extend(tags.iter().zip(starts).map(|(&t, &o)| srcs[t].get(o).copied().unwrap_or(miss)));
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

/// A stored position as a row: a negative one, or one past every row, is [`MISS`].
#[inline]
pub(crate) fn pos(x: i64) -> usize { if x < 0 { MISS } else { x as usize } }

/// Route positions into a node of `rows` rows, at the narrowest width that holds every row and
/// `rows` itself, which is past every row and so a miss: a position past the rows is written as
/// it. The base is zero, so a position reads as its offset.
pub(crate) fn positions_ints(offs: &[usize], rows: usize) -> Ints {
    let w = crate::flat::col::Width::of_span(rows as u64);
    // The bounds hold the miss only if some position misses, so that a reader can tell from
    // the bounds that every position is inside.
    fn go<W: Off>(offs: &[usize], rows: usize) -> (Vec<W>, bool) {
        let mut misses = false;
        let out = offs.iter().map(|&o| { let inside = o < rows; misses |= !inside; W::new(o.min(rows) as u64) }).collect();
        (out, misses)
    }
    let (offs, misses) = crate::flat::col::by_width!(w, W => { let (o, m) = go::<W>(offs, rows); (W::wrap(o), m) });
    let hi = if misses { rows } else { rows.saturating_sub(1) } as i64;
    Ints { base: 0, lo: 0, hi, offs }
}

/// A sum's offsets, each a place within its lane, in a node of `rows` rows: bounds `0 .. rows`
/// without a pass.
pub(crate) fn places_ints(places: &[i64], rows: usize) -> Ints {
    let mut w = IntWriter::new(0, rows.saturating_sub(1) as i64, places.len());
    w.extend(places);
    w.finish()
}
