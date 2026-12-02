//! Family 2: kernels that move rows. One primitive, [`Heap::gather`]: row `i` of the result is
//! row `offs[i]` of source `srcs[tags[i]]`. A gather from one source that is not a leaf makes a
//! route rather than a copy; [`Heap::gather_spans`] moves runs of rows at once. The ops below it
//! are gathers whose positions come from a mask, row ends, or tags.

use crate::by_kind;
use crate::col::{ColData, ColRef};
use crate::heap::{Bounds, Heap, NodeKind, Slot, Tags, TagsIn, MISS, NONE, V};
use std::sync::Arc;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum GatherOp {
    Filter,
    Append,
    CapList,
    /// Positions read in each row's list.
    Gather,
    Branch(usize),
    Unwrap,
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub fn apply_gather(&mut self, op: &GatherOp, x: V) -> V {
        match op {
            GatherOp::Filter => self.filter(x),
            GatherOp::Append => self.append(x),
            GatherOp::CapList => self.cap_list(x),
            GatherOp::Gather => self.gather_in(x),
            GatherOp::Branch(n) => self.branch(x, *n),
            GatherOp::Unwrap => self.unwrap(x),
        }
    }

    // ---- the primitive -------------------------------------------------------------------------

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
        for &id in ids { self.flat_node(id); }
        let rows = tags.len();
        match self.hdrs[ids[0]].kind {
            NodeKind::Select { .. } => unreachable!("sources were resolved"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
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
        for &id in ids { self.flat_node(id); }
        let rows: usize = sa.iter().zip(sz).map(|(a, z)| z - a).sum();
        match self.hdrs[ids[0]].kind {
            NodeKind::Select { .. } => unreachable!("sources were resolved"),
            NodeKind::Leaf { kind, .. } => {
                if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
                let d = by_kind!(kind, T => {
                    let mut out: Vec<T> = Vec::with_capacity(rows);
                    self.with_leaves(ids, |c| c.get::<T>(), |srcs| {
                        for i in 0..tags.len() { out.extend_from_slice(&srcs[tags[i]][sa[i]..sz[i]]); }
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
                let (mut rt, mut ro) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
                for i in 0..tags.len() {
                    rt.extend(std::iter::repeat_n(tags[i], sz[i] - sa[i]));
                    ro.extend(sa[i]..sz[i]);
                }
                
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
            NodeKind::Leaf { col, .. } => if col != NONE { self.truncate_col(col, n) },
            NodeKind::Prod { start, n: k } => {
                for i in start..start + k {
                    // The product's slot hands its count to the child's handle and takes the result's.
                    let c = self.prefix(V(self.kids[i]), n);
                    self.kids[i] = c.0;
                }
            }
            NodeKind::List { bounds, elems } => {
                let total = match bounds {
                    Bounds::Stride { k } => n * k,
                    Bounds::Ends { col } => {
                        self.truncate_col(col, n);
                        if n == 0 { 0 } else { self.col(col).i64s()[n - 1] as usize }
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

    /// Keep a column's first `n` elements: in place, unless it is an `Arc` held elsewhere too, in
    /// which case the slot takes a copy of the prefix.
    pub(crate) fn truncate_col(&mut self, col: usize, n: usize) {
        match &mut self.cols[col] {
            Slot::Local(d) => d.truncate(n),
            Slot::Shared(a) => match Arc::get_mut(a) {
                Some(d) => d.truncate(n),
                None => { let d = a.view().prefix(n); self.cols[col] = Slot::Local(d); }
            },
            Slot::Borrowed(l) => l.truncate(n),
            Slot::Dead => unreachable!("a live column"),
        }
    }

    // ---- ops -----------------------------------------------------------------------------------

    /// `List<(mask, X)>` → `List<X>`: the elements whose mask is set.
    pub fn filter(&mut self, x: V) -> V {
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let m = self.mask(&mask);
        self.release(mask);
        let (mut keep, mut out) = (Vec::new(), Vec::with_capacity(ends.len()));
        let mut a = 0;
        for &z in &ends {
            keep.extend((a..z).filter(|&i| m[i]));
            out.push(keep.len());
            a = z;
        }
        let g = self.gather(&[&vals], &vec![0; keep.len()], &keep);
        self.release(vals);
        self.release(x);
        self.list_with(out, g)
    }

    /// `(List<X>, List<X>, ..)` → `List<X>`: each row the concatenation of the lists' rows.
    pub fn append(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("append of a non-product") };
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let ends: Vec<Vec<usize>> = lists.iter().map(|&l| self.ends_of(l)).collect();
        let elems: Vec<usize> = lists.iter().map(|&l| self.elems_of(l)).collect();
        let rows = self.hdrs[x.0].rows;
        let (mut tags, mut sa, mut sz, mut out) = (Vec::new(), Vec::new(), Vec::new(), Vec::with_capacity(rows));
        let mut acc = 0;
        for r in 0..rows {
            for (f, e) in ends.iter().enumerate() {
                let (a, z) = (if r == 0 { 0 } else { e[r - 1] }, e[r]);
                tags.push(f);
                sa.push(a);
                sz.push(z);
                acc += z - a;
            }
            out.push(acc);
        }
        let g = self.gather_spans(&elems, &tags, &sa, &sz);
        self.release(x);
        self.list_with(out, V(g))
    }

    /// `(X, List<Y>)` → `List<(X, Y)>`: each element paired with its row's `X`, which is routed
    /// rather than copied when it is not a leaf.
    pub fn cap_list(&mut self, x: V) -> V {
        let (ctx, list) = self.unpair(x);
        let ends = self.ends_of(list.0);
        let mut owner = Vec::with_capacity(*ends.last().unwrap_or(&0));
        let mut a = 0;
        for (r, &z) in ends.iter().enumerate() { owner.extend(std::iter::repeat_n(r, z - a)); a = z; }
        let c = self.gather(&[&ctx], &vec![0; owner.len()], &owner);
        self.release(ctx);
        let e = self.elems_of(list.0);
        let e = self.handle(e);
        self.release(list);
        let p = self.prod([c, e]);
        self.list_with(ends, p)
    }

    /// Each row's positions `p` (any shape whose leaves are integers) read in that row's list:
    /// the result has `p`'s shape with each position replaced by its element. A position outside
    /// its row is a miss.
    pub fn gather_in(&mut self, x: V) -> V {
        let (p, list) = self.unpair(x);
        let ends = self.ends_of(list.0);
        let e = self.elems_of(list.0);
        let rows: Vec<usize> = (0..ends.len()).collect();
        let out = self.gather_at(p.0, &rows, &ends, e);
        self.release(p);
        self.release(list);
        V(out)
    }

    /// Positions node `p`, whose row `i` belongs to haystack row `owner[i]`.
    fn gather_at(&mut self, p: usize, owner: &[usize], ends: &[usize], e: usize) -> usize {
        self.flat_node(p);
        match self.hdrs[p].kind {
            NodeKind::Leaf { .. } => {
                let pos = self.ints(&V(p)).into_owned();
                let abs: Vec<usize> = pos.iter().zip(owner).map(|(&q, &r)| {
                    let (a, z) = (if r == 0 { 0 } else { ends[r - 1] }, ends[r]);
                    if q >= 0 && (q as usize) < z - a { a + q as usize } else { MISS }
                }).collect();
                let g = self.gather(&[&V(e)], &vec![0; abs.len()], &abs);
                g.0
            }
            NodeKind::Prod { start, n } => {
                let mut fs = Vec::with_capacity(n);
                for i in 0..n { let k = self.kids[start + i]; fs.push(V(self.gather_at(k, owner, ends, e))); }
                if fs.is_empty() { self.unit(owner.len()).0 } else { self.prod(fs).0 }
            }
            NodeKind::List { elems, .. } => {
                let pe = self.ends_of(p);
                let mut inner = Vec::with_capacity(*pe.last().unwrap_or(&0));
                let mut a = 0;
                for (i, &z) in pe.iter().enumerate() { inner.extend(std::iter::repeat_n(owner[i], z - a)); a = z; }
                let g = self.gather_at(elems, &inner, ends, e);
                self.list_with(pe, V(g)).0
            }
            k => panic!("gather: positions of {k:?}"),
        }
    }

    /// `(X, tags)` → a sum of `n` lanes of `X`: row `i` goes to lane `tags[i]`; a tag past the
    /// last lane, or negative, goes to the last.
    pub fn branch(&mut self, x: V, n: usize) -> V {
        let (data, tags) = self.unpair(x);
        let last = n.saturating_sub(1) as u64;
        let t: Vec<usize> = self.ints(&tags).iter().map(|&t| (t as u64).min(last) as usize).collect();
        self.release(tags);
        // One pass: each row's offset in its lane, and each lane's rows.
        let mut rows_of: Vec<Vec<usize>> = vec![Vec::new(); n];
        let offs: Vec<i64> = t.iter().enumerate().map(|(i, &l)| { rows_of[l].push(i); (rows_of[l].len() - 1) as i64 }).collect();
        let mut lanes = Vec::with_capacity(n);
        for rows in &rows_of { lanes.push(self.gather(&[&data], &vec![0; rows.len()], rows)); }
        self.release(data);
        self.sum(TagsIn::Column { tags: t.iter().map(|&x| x as u8).collect(), offs }, lanes)
    }

    /// A sum whose lanes all have one shape → that shape, each row read from its lane.
    pub fn unwrap(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Sum { start, n, .. } = self.hdrs[x.0].kind else { panic!("unwrap of a non-sum") };
        let lanes: Vec<usize> = self.kids[start..start + n].to_vec();
        // Every row in one lane: the lane is the answer.
        if let Tags::Const { tag } = self.tags_of(x.0) {
            let l = self.handle(lanes[tag]);
            self.release(x);
            return l;
        }
        let (tags, offs) = self.tag_columns(x.0);
        let out = self.gather_nodes(&lanes, &tags, &offs);
        self.release(x);
        V(out)
    }
}
