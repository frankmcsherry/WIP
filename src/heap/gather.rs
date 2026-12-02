//! The arena's one way to move data: [`Heap::gather`]. Row `i` of the result is row `offs[i]` of
//! source `srcs[tags[i]]`; [`Heap::gather_spans`] moves runs of rows at once. A gather from one
//! source that is not a leaf makes a route rather than a copy. Resolving a route is a gather, so
//! routes and gather depend on each other, and both live in the arena's module.

use crate::by_kind;
use crate::col::{ColData, ColRef, Kind};
use crate::heap::{Bounds, Heap, NodeKind, Slot, Tags, MISS, NONE, V};
use std::sync::Arc;

impl<'a> Heap<'a> {
    /// Row `i` of the result is row `offs[i]` of source `srcs[tags[i]]`. All sources have one
    /// shape. Sources are borrowed; the result is new headers over new columns.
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

    /// [`Heap::gather`] as a copy, never a route: for a caller that will read every row it
    /// gathers, such as a fold's state, where a route would only be resolved at once.
    pub fn gather_copy(&mut self, srcs: &[&V], tags: &[usize], offs: &[usize]) -> V {
        // The sources' header indices: on the stack for up to 16 sources.
        if srcs.len() <= 16 {
            let mut ids = [0usize; 16];
            for (i, v) in srcs.iter().enumerate() { ids[i] = v.0; }
            V(self.gather_nodes(&ids[..srcs.len()], tags, offs))
        } else {
            let ids: Vec<usize> = srcs.iter().map(|v| v.0).collect();
            V(self.gather_nodes(&ids, tags, offs))
        }
    }

    pub(crate) fn gather_nodes(&mut self, ids: &[usize], tags: &[usize], offs: &[usize]) -> usize {
        // A routed source is read through its route, not resolved first: its base is read in its
        // place, at positions composed with `offs`.
        if ids.iter().any(|&id| self.is_route(id)) {
            let (bases, offs) = self.through_routes(ids, tags, offs);
            return self.gather_nodes(&bases, tags, &offs);
        }
        let rows = tags.len();
        match self.hdrs[ids[0]].kind {
            NodeKind::Select { .. } => unreachable!("sources were resolved"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
                // Integers stored at different widths are read, and written, as `i64`.
                let Some(kind) = self.common_kind(ids) else {
                    let srcs: Vec<_> = ids.iter().map(|&s| self.ints(&V(s))).collect();
                    let out: Vec<i64> = tags.iter().zip(offs).map(|(&t, &o)| srcs[t].get(o).copied().unwrap_or_default()).collect();
                    drop(srcs);
                    let col = self.push_col(Slot::Local(ColData::i64(out)));
                    return self.push(rows, NodeKind::Leaf { col, kind: Kind::I64 });
                };
                // A position past a source's rows is a miss, and reads as the default (zero).
                let d = by_kind!(kind, T => {
                    let mut out: Vec<T> = Vec::with_capacity(rows);
                    self.with_leaves(ids, |c| c.get::<T>(), |srcs| {
                        // One source: read the positions alone, not the tags.
                        if let [src] = srcs { out.extend(offs.iter().map(|&o| src.get(o).copied().unwrap_or_default())) }
                        else { out.extend(tags.iter().zip(offs).map(|(&t, &o)| srcs[t].get(o).copied().unwrap_or_default())) }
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
                    fids.clear();
                    for &s in ids {
                        let NodeKind::Prod { start, .. } = self.hdrs[s].kind else { panic!("gather: shape mismatch") };
                        fids.push(self.kids[start + f]);
                    }
                    let g = self.gather_nodes(&fids, tags, offs);
                    out.push(g);
                }
                let start = self.kids.len();
                self.kids.extend_from_slice(&out);
                self.push(rows, NodeKind::Prod { start, n })
            }
            NodeKind::List { .. } => {
                // Each picked row is a span of one row; lists gather spans, so that a row's
                // elements are copied as one range at every level below.
                let misses = tags.iter().zip(offs).any(|(&t, &o)| o >= self.hdrs[ids[t]].rows);
                if !misses {
                    let sa = offs.to_vec();
                    let sz: Vec<usize> = offs.iter().map(|o| o + 1).collect();
                    return self.gather_spans(ids, tags, &sa, &sz);
                }
                // With misses: a missed row is an empty list. Each row's elements are gathered as
                // one span, and the row ends are built here.
                let eids: Vec<usize> = ids.iter().map(|&s| match self.hdrs[s].kind {
                    NodeKind::List { elems, .. } => elems,
                    _ => panic!("gather: shape mismatch"),
                }).collect();
                let (mut et, mut ea, mut ez) = (Vec::new(), Vec::new(), Vec::new());
                let mut ends = Vec::with_capacity(rows);
                let mut acc = 0i64;
                for (&t, &o) in tags.iter().zip(offs) {
                    if o < self.hdrs[ids[t]].rows {
                        let (a, z) = self.span(ids[t], o);
                        et.push(t);
                        ea.push(a);
                        ez.push(z);
                        acc += (z - a) as i64;
                    }
                    ends.push(acc);
                }
                let elems = self.gather_spans(&eids, &et, &ea, &ez);
                let col = self.push_col(Slot::Local(ColData::i64(ends)));
                self.push(rows, NodeKind::List { bounds: Bounds::Ends { col }, elems })
            }
            NodeKind::Sum { n, .. } => {
                // Each row's lane and offset in its source, then rows grouped by lane (a counting
                // sort, stable), so each lane gathers one contiguous run of picks.
                let mut lane_of = Vec::with_capacity(rows);
                let mut within = Vec::with_capacity(rows);
                for (&t, &o) in tags.iter().zip(offs) {
                    let (l, w) = self.lane_at(ids[t], o);
                    lane_of.push(l);
                    within.push(w);
                }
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
                    lids.clear();
                    for &s in ids {
                        let NodeKind::Sum { start, .. } = self.hdrs[s].kind else { panic!("gather: shape mismatch") };
                        lids.push(self.kids[start + l]);
                    }
                    let (a, z) = (starts[l], starts[l + 1]);
                    let g = self.gather_nodes(&lids, &ptags[a..z], &poffs[a..z]);
                    out.push(g);
                }
                let one_lane = (0..n).find(|&l| starts[l + 1] - starts[l] == rows);
                let tags_out = match one_lane {
                    Some(l) => {
                        Tags::Const { tag: l }
                    }
                    None => {
                        let mut t8 = Vec::new();
                        t8.extend(lane_of.iter().map(|&l| l as u8));
                        let t = self.push_col(Slot::Local(ColData::u8(t8)));
                        let o = self.push_col(Slot::Local(ColData::i64(new_offs)));
                        Tags::Column { tags: t, offs: o }
                    }
                };
                let start = self.kids.len();
                self.kids.extend_from_slice(&out);
                self.push(rows, NodeKind::Sum { tags: tags_out, start, n })
            }
        }
    }

    /// [`Heap::gather`] by spans: the result is rows `sa[i] .. sz[i]` of source `tags[i]`, for each
    /// `i` in order. Leaves copy each span as one range; lists turn a span of rows into one span of
    /// elements; sums, which route rows one at a time, expand their spans into rows.
    pub(crate) fn gather_spans(&mut self, ids: &[usize], tags: &[usize], sa: &[usize], sz: &[usize]) -> usize {
        // A route names its rows one at a time: spans over routed sources become rows, read
        // through the routes.
        if ids.iter().any(|&id| self.is_route(id)) {
            let (rt, ro) = spans_as_rows(tags, sa, sz);
            return self.gather_nodes(ids, &rt, &ro);
        }
        let rows: usize = sa.iter().zip(sz).map(|(a, z)| z - a).sum();
        match self.hdrs[ids[0]].kind {
            NodeKind::Select { .. } => unreachable!("sources were resolved"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
                let Some(kind) = self.common_kind(ids) else {
                    let srcs: Vec<_> = ids.iter().map(|&s| self.ints(&V(s))).collect();
                    let mut out: Vec<i64> = Vec::with_capacity(rows);
                    copy_spans(&mut out, &srcs, tags, sa, sz);
                    drop(srcs);
                    let col = self.push_col(Slot::Local(ColData::i64(out)));
                    return self.push(rows, NodeKind::Leaf { col, kind: Kind::I64 });
                };
                let d = by_kind!(kind, T => {
                    let mut out: Vec<T> = Vec::with_capacity(rows);
                    self.with_leaves(ids, |c| c.get::<T>(), |srcs| {
                        copy_spans(&mut out, srcs, tags, sa, sz);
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
                    fids.clear();
                    for &s in ids {
                        let NodeKind::Prod { start, .. } = self.hdrs[s].kind else { panic!("gather: shape mismatch") };
                        fids.push(self.kids[start + f]);
                    }
                    let g = self.gather_spans(&fids, tags, sa, sz);
                    out.push(g);
                }
                let start = self.kids.len();
                self.kids.extend_from_slice(&out);
                self.push(rows, NodeKind::Prod { start, n })
            }
            NodeKind::List { .. } => {
                let mut eids = Vec::new();
                let mut stride: Option<usize> = None;
                let mut uniform = true;
                for &s in ids {
                    let srows = self.hdrs[s].rows;
                    let NodeKind::List { bounds, elems } = self.hdrs[s].kind else { panic!("gather: shape mismatch") };
                    eids.push(elems);
                    match bounds {
                        Bounds::Stride { k } if srows > 0 => {
                            if stride.is_some_and(|k0| k0 != k) { uniform = false; }
                            stride = Some(k);
                        }
                        Bounds::Stride { .. } => {}
                        Bounds::Ends { .. } => uniform = false,
                    }
                }
                let (mut ea, mut ez) = (Vec::with_capacity(tags.len()), Vec::with_capacity(tags.len()));
                let mut ends = Vec::with_capacity(rows);
                {
                    // Each source's bounds, read once: a stride, or its row ends.
                    let view = |s: usize| -> (usize, &[i64]) {
                        match self.hdrs[s].kind {
                            NodeKind::List { bounds: Bounds::Stride { k }, .. } => (k, &[][..]),
                            NodeKind::List { bounds: Bounds::Ends { col }, .. } => (0, self.col(col).i64s()),
                            _ => unreachable!(),
                        }
                    };
                    let mut views: [(usize, &[i64]); 16] = [(0, &[]); 16];
                    let mut many = Vec::new();
                    let views: &[(usize, &[i64])] = if ids.len() <= 16 {
                        for (i, &s) in ids.iter().enumerate() { views[i] = view(s); }
                        &views[..ids.len()]
                    } else {
                        many.extend(ids.iter().map(|&s| view(s)));
                        &many
                    };
                    let mut acc = 0i64;
                    for i in 0..tags.len() {
                        let (a, z) = (sa[i], sz[i]);
                        let (k, e) = views[tags[i]];
                        // A source with no row ends is strided (a list with rows always has ends).
                        let (ra, rz) = if e.is_empty() {
                            ends.extend((1..=(z - a) as i64).map(|j| acc + j * k as i64));
                            (a * k, z * k)
                        } else {
                            let (ra, rz) = (if a == 0 { 0 } else { e[a - 1] as usize }, if z == 0 { 0 } else { e[z - 1] as usize });
                            let shift = acc - ra as i64;
                            ends.extend(e[a..z].iter().map(|&x| x + shift));
                            (ra, rz)
                        };
                        acc += (rz - ra) as i64;
                        ea.push(ra);
                        ez.push(rz);
                    }
                }
                let elems = self.gather_spans(&eids, tags, &ea, &ez);
                let bounds = match (uniform, stride) {
                    (true, Some(k)) => Bounds::Stride { k },
                    (true, None) => Bounds::Stride { k: 0 },
                    _ => Bounds::Ends { col: self.push_col(Slot::Local(ColData::i64(ends))) },
                };
                self.push(rows, NodeKind::List { bounds, elems })
            }
            NodeKind::Sum { .. } => {
                // A sum routes rows one at a time: expand the spans into rows.
                let (rt, ro) = spans_as_rows(tags, sa, sz);
                self.gather_nodes(ids, &rt, &ro)
            }
        }
    }

    /// Call `f` with the leaves of `ids` as slices: on the stack for up to 16 sources.
    pub(crate) fn with_leaves<'s, T: 's>(&'s self, ids: &[usize], get: impl Fn(ColRef<'s>) -> &'s [T], f: impl FnOnce(&[&'s [T]])) {
        let slice = |id: usize| -> &'s [T] {
            match self.hdrs[id].kind {
                NodeKind::Leaf { col, .. } => if col == NONE { &[] } else { get(self.col(col)) },
                _ => panic!("gather: shape mismatch"),
            }
        };
        if ids.len() <= 16 {
            let mut arr: [&'s [T]; 16] = [&[]; 16];
            for (i, &id) in ids.iter().enumerate() { arr[i] = slice(id); }
            f(&arr[..ids.len()]);
        } else {
            let v: Vec<&'s [T]> = ids.iter().map(|&id| slice(id)).collect();
            f(&v);
        }
    }

    /// The first `n` rows of `v`, consuming it. In place where `v` is held alone, down to its
    /// leaves (a vector shortened, a header's row count lowered); a shared part, or a sum, is
    /// gathered instead.
    pub fn prefix(&mut self, v: V, n: usize) -> V {
        self.flat(&v);
        let id = v.0;
        if self.hdrs[id].rows == n { return v; }
        if self.hdrs[id].refs != 1 || matches!(self.hdrs[id].kind, NodeKind::Sum { .. }) {
            let zeros = vec![0; n];
            let rows: Vec<usize> = (0..n).collect();
            let out = self.gather_copy(&[&v], &zeros, &rows);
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
            NodeKind::List { bounds, elems } => {
                let (bounds, total) = match bounds {
                    Bounds::Stride { k } => (bounds, n * k),
                    Bounds::Ends { col } => {
                        let col = self.truncate_col(col, n);
                        (Bounds::Ends { col }, if n == 0 { 0 } else { self.col(col).i64s()[n - 1] as usize })
                    }
                };
                let e = self.prefix(V(elems), total);
                self.hdrs[id].kind = NodeKind::List { bounds, elems: e.0 };
            }
            NodeKind::Sum { .. } => unreachable!("gathered above"),
        }
        self.hdrs[id].rows = n;
        v
    }

    /// Keep a column's first `n` elements, returning the column that holds them: in place,
    /// unless another header or another `Arc` holds it too, in which case a new column takes a
    /// copy of the prefix.
    pub(crate) fn truncate_col(&mut self, col: usize, n: usize) -> usize {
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
    fn common_kind(&self, ids: &[usize]) -> Option<Kind> {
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

    fn is_route(&self, n: usize) -> bool { matches!(self.hdrs[n].kind, NodeKind::Select { .. }) }

    /// Sources `ids` with each route replaced by its base, and `offs` read through the routes'
    /// positions. A miss, in `offs` or in a route, stays a miss.
    fn through_routes(&self, ids: &[usize], tags: &[usize], offs: &[usize]) -> (Vec<usize>, Vec<usize>) {
        let bases: Vec<usize> = ids.iter().map(|&id| match self.hdrs[id].kind { NodeKind::Select { base, .. } => base, _ => id }).collect();
        let at: Vec<Option<&[i64]>> = ids.iter().map(|&id| match self.hdrs[id].kind {
            NodeKind::Select { positions, .. } => Some(self.positions(positions)),
            _ => None,
        }).collect();
        // A stored miss is -1, which reads back as `MISS`.
        let offs = tags.iter().zip(offs).map(|(&t, &o)| match at[t] { Some(p) => p.get(o).map_or(MISS, |&q| q as usize), None => o }).collect();
        (bases, offs)
    }
}

/// Spans `sa[i] .. sz[i]` of source `tags[i]`, as one (source, row) pair per row.
fn spans_as_rows(tags: &[usize], sa: &[usize], sz: &[usize]) -> (Vec<usize>, Vec<usize>) {
    let rows: usize = sa.iter().zip(sz).map(|(a, z)| z - a).sum();
    let (mut rt, mut ro) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
    for i in 0..tags.len() {
        rt.extend(std::iter::repeat_n(tags[i], sz[i] - sa[i]));
        ro.extend(sa[i]..sz[i]);
    }
    (rt, ro)
}

/// Spans `sa[i] .. sz[i]` of source `tags[i]`, appended in order. A short span is copied element
/// by element: a `memcpy` call per span costs more than the copy for the spans of a few elements
/// that appending enlisted values makes.
fn copy_spans<T: Copy, S: std::ops::Deref<Target = [T]>>(out: &mut Vec<T>, srcs: &[S], tags: &[usize], sa: &[usize], sz: &[usize]) {
    for i in 0..tags.len() {
        let src = &srcs[tags[i]][sa[i]..sz[i]];
        if src.len() <= 8 { for &x in src { out.push(x); } } else { out.extend_from_slice(src); }
    }
}
