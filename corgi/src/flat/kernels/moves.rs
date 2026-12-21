//! Family 2: kernels that move rows. Each works out positions from a mask, row ends, or tags,
//! and hands them to the arena's gather ([`Heap::gather`]). Two copy elements of leaves
//! themselves, with no positions written: `append` of lists of leaves, and `gather_in` by rows of
//! positions into a list of leaves.

use crate::flat::col::{ColData, ColRef, IntRef, Ints, Off, Offs};
use crate::flat::heap::{Ends, Heap, Lens, NodeKind, TagsIn, MISS, NONE, V};
use crate::flat::col::with_int_slice;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum MoveOp {
    Filter,
    Append,
    CapList,
    CapSum,
    /// Positions read in each row's list.
    Gather,
    /// `range` then `gather`, without writing the positions.
    GatherRange,
    Branch(usize),
    Unwrap,
}

impl<'a> Heap<'a> {
    /// The shape rule of each op, read from the operand's headers (see `check_wise`).
    pub(crate) fn check_move(&self, op: &MoveOp, x: &V) -> Result<(), crate::flat::heap::TypeError> {
        use crate::flat::heap::{Sh, TypeError as E};
        let s = self.sh(x);
        let ok = |c: bool, who: &str, what: &str| if c { Ok(()) } else { E::expected(who, what, s) };
        let pair = s.is_prod_of(2);
        // Positions: any shape whose leaves are integers.
        fn positions(p: Sh) -> bool {
            if let Some(k) = p.leaf() { return k.is_int(); }
            if let Some(e) = p.elem() { return positions(e); }
            if let Some(n) = p.arity() { return (0..n).all(|i| positions(p.field(i))); }
            p.lanes().is_some_and(|n| (0..n).all(|i| positions(p.lane(i))))
        }
        match op {
            MoveOp::Filter => ok(s.elem().is_some_and(|e| e.is_prod_of(2) && e.field(0).is_int()), "filter", "a list of (Int mask, X)"),
            MoveOp::Append => ok(
                s.arity().is_some_and(|n| n > 0 && s.field(0).elem().is_some_and(|e0| (0..n).all(|i| s.field(i).elem().is_some_and(|e| e.same_type(e0))))),
                "append", "a product of lists of one type"),
            MoveOp::CapList => ok(pair && s.field(1).elem().is_some(), "cap_list", "(X, List<Y>)"),
            MoveOp::CapSum => ok(pair && s.field(1).lanes().is_some(), "cap_sum", "(X, Sum)"),
            MoveOp::Gather => ok(pair && positions(s.field(0)) && s.field(1).elem().is_some(), "gather", "(integer positions, List<T>)"),
            MoveOp::GatherRange => ok(
                pair && s.field(0).is_prod_of(2) && s.field(0).field(0).is_int() && s.field(0).field(1).is_int() && s.field(1).elem().is_some(),
                "gather", "((Int, Int), List<T>)"),
            MoveOp::Branch(n) => {
                if *n == 0 || *n > 256 { return Err(E(format!("branch: {n} lanes"))); }
                ok(pair && s.field(1).is_int(), "branch", "(X, Int tags)")
            }
            MoveOp::Unwrap => ok(s.lanes().is_some_and(|n| n > 0 && (0..n).all(|i| s.lane(i).same_type(s.lane(0)))), "unwrap", "a sum whose lanes have one type"),
        }
    }
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub(crate) fn apply_move(&mut self, op: &MoveOp, x: V) -> V {
        match op {
            MoveOp::Filter => self.filter(x),
            MoveOp::Append => self.append(x),
            MoveOp::CapList => self.cap_list(x),
            MoveOp::CapSum => self.cap_sum(x),
            MoveOp::Gather => self.gather_in(x),
            MoveOp::GatherRange => self.gather_range(x),
            MoveOp::Branch(n) => self.branch(x, *n),
            MoveOp::Unwrap => self.unwrap(x),
        }
    }

    /// `List<(mask, X)>` → `List<X>`: the elements whose mask is set.
    pub(crate) fn filter(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let (keep, out) = {
            let m = self.mask(&mask);
            // Branch-free compress: every position is written, and the count advances only when
            // its mask is set, so a random mask costs no mispredictions.
            let mut keep = vec![0usize; m.len()];
            let mut n = 0;
            for (i, &b) in m.iter().enumerate() { keep[n] = i; n += (b != 0) as usize; }
            keep.truncate(n);
            // Each row's end in `keep`: the running count of set bits at the row's end.
            let ends = self.ends(x.0);
            let mut out = Vec::with_capacity(ends.rows());
            let (mut a, mut c) = (0, 0);
            for z in ends.iter() { c += m[a..z].iter().filter(|&&b| b != 0).count(); out.push(c); a = z; }
            (keep, out)
        };
        self.release(mask);
        let g = self.gather_rows(&vals, &keep);
        self.release(vals);
        self.release(x);
        self.list_with(out, g)
    }

    /// `(List<X>, List<X>, ..)` → `List<X>`: each row the concatenation of the lists' rows.
    pub(crate) fn append(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("append of a non-product") };
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let elems: Vec<usize> = lists.iter().map(|&l| self.elems_of(l)).collect();
        let rows = self.hdrs[x.0].rows;
        // Leaves at one storage: each row's parts copied straight into the output, as slices.
        if let Some((data, out)) = self.append_leaves(&lists, &elems, rows) {
            let g = self.leaf(data);
            self.release(x);
            return self.list_with(out, g);
        }
        let ends: Vec<Ends> = lists.iter().map(|&l| self.ends(l)).collect();
        let spans = rows * n;
        let (mut tags, mut sa, mut sl, mut out) = (Vec::with_capacity(spans), Vec::with_capacity(spans), Vec::with_capacity(spans), Vec::with_capacity(rows));
        let mut acc = 0;
        for r in 0..rows {
            for (f, e) in ends.iter().enumerate() {
                let (a, z) = (e.start(r), e.end(r));
                tags.push(f);
                sa.push(a);
                sl.push(z - a);
                acc += z - a;
            }
            out.push(acc);
        }
        let g = self.gather_runs(&elems, &tags, &sa, Lens::Each(&sl));
        self.release(x);
        self.list_with(out, V(g))
    }

    /// [`Heap::append`] when every part's elements are a leaf at one storage (integers in one
    /// frame, or floats): the elements and the row ends, each row's parts copied in turn as slices.
    fn append_leaves(&mut self, lists: &[usize], elems: &[usize], rows: usize) -> Option<(ColData, Vec<usize>)> {
        fn go<T: Copy>(parts: &[(&[T], Ends)], rows: usize) -> (Vec<T>, Vec<usize>) {
            let (mut out, mut ends) = (Vec::with_capacity(parts.iter().map(|p| p.0.len()).sum()), Vec::with_capacity(rows));
            // Parts of one width per row (an enlisted column has width 1): no ends read per row.
            let widths: Option<Vec<usize>> = parts.iter().map(|(_, e)| e.width()).collect();
            if let Some(w) = widths {
                for r in 0..rows {
                    for ((v, _), &k) in parts.iter().zip(&w) {
                        if k == 1 { out.push(v[r]) } else { out.extend_from_slice(&v[r * k..(r + 1) * k]) }
                    }
                    ends.push(out.len());
                }
                return (out, ends);
            }
            for r in 0..rows {
                for (v, e) in parts { out.extend_from_slice(&v[e.start(r)..e.end(r)]); }
                ends.push(out.len());
            }
            (out, ends)
        }
        for &e in elems { if !matches!(self.hdrs[e].kind, NodeKind::Leaf { col, .. } if col != NONE) { return None; } }
        let cols: Vec<ColRef> = elems.iter().map(|&e| { let NodeKind::Leaf { col, .. } = self.hdrs[e].kind else { unreachable!() }; self.col(col) }).collect();
        let ends: Vec<Ends> = lists.iter().map(|&l| self.ends(l)).collect();
        // Integers in one frame: their offsets.
        if let ColRef::Int(r0) = cols[0] {
            if cols.iter().all(|c| matches!(c, ColRef::Int(r) if r.same_frame(r0))) {
                let (lo, hi) = cols.iter().map(|c| c.int_bounds()).fold((i64::MAX, i64::MIN), |(l, h), (a, b)| (l.min(a), h.max(b)));
                fn offs<W: Off>(cols: &[ColRef], ends: Vec<Ends>, rows: usize) -> (Offs, Vec<usize>) {
                    let v: Vec<&[W]> = cols.iter().map(|c| c.ints_ref().offs_as::<W>().unwrap()).collect();
                    let (o, e) = go(&v.into_iter().zip(ends).collect::<Vec<_>>(), rows);
                    (W::wrap(o), e)
                }
                let (o, e) = crate::flat::col::by_width!(r0.offs.width(), W => offs::<W>(&cols, ends, rows));
                return Some((ColData::ints(Ints { base: r0.base, lo, hi, offs: o }), e));
            }
            return None;
        }
        let v: Option<Vec<&[f64]>> = cols.iter().map(|c| if let ColRef::F64(s) = c { Some(*s) } else { None }).collect();
        let (o, e) = go(&v?.into_iter().zip(ends).collect::<Vec<_>>(), rows);
        Some((ColData::f64(o), e))
    }

    /// `(X, List<Y>)` → `List<(X, Y)>`: each element paired with its row's `X`, which is routed
    /// rather than copied when it is not a leaf.
    pub(crate) fn cap_list(&mut self, x: V) -> V {
        let (ctx, list) = self.unpair(x);
        let e = self.elems_of(list.0);
        let owner = owners(self.ends(list.0));
        let c = self.gather_rows(&ctx, &owner);
        self.release(ctx);
        let e = self.handle(e);
        let p = self.prod([c, e]);
        let out = self.list_like(list.0, p);
        self.release(list);
        out
    }

    /// `(X, {A | B | ..})` → `{(X, A) | (X, B) | ..}`: each lane paired with its rows' `X`, which
    /// is routed rather than copied when it is not a leaf. The tags are shared, unchanged.
    pub(crate) fn cap_sum(&mut self, x: V) -> V {
        let (ctx, sum) = self.unpair(x);
        self.flat(&sum);
        let NodeKind::Sum { start, n, .. } = self.hdrs[sum.0].kind else { panic!("cap_sum of a non-sum") };
        let lanes: Vec<usize> = self.kids[start..start + n].to_vec();
        // Lane `l`'s row `o` is the row tagged `l` at offset `o`; a lane row no row reaches is a miss.
        let (tags, offs) = self.tag_columns(sum.0);
        let mut at: Vec<Vec<usize>> = lanes.iter().map(|&l| vec![MISS; self.hdrs[l].rows]).collect();
        for (i, (&t, &o)) in tags.iter().zip(&offs).enumerate() { at[t][o] = i; }
        let mut out = Vec::with_capacity(n);
        for (&l, at) in lanes.iter().zip(&at) {
            let c = self.gather_rows(&ctx, at);
            let lane = self.handle(l);
            out.push(self.prod([c, lane]));
        }
        self.release(ctx);
        let s = self.sum_like(sum.0, out);
        self.release(sum);
        s
    }

    /// Each row's positions `p` (any shape whose leaves are integers) read in that row's list:
    /// the result has `p`'s shape with each position replaced by its element. A position outside
    /// its row is a miss.
    pub(crate) fn gather_in(&mut self, x: V) -> V {
        let (p, list) = self.unpair(x);
        let (e, spans) = self.row_spans(list.0);
        let rows: Vec<usize> = (0..spans.len()).collect();
        let out = self.gather_at(p.0, &rows, &spans, e);
        self.release(p);
        self.release(list);
        V(out)
    }

    /// `((lo, hi), List<X>)` → `List<X>`: each row's elements at positions `lo .. hi` of its row
    /// (empty when `hi <= lo`); a position outside the row is a miss. Without misses the rows are
    /// copied as spans; with them, position by position.
    pub(crate) fn gather_range(&mut self, x: V) -> V {
        let (range, list) = self.unpair(x);
        let (lo, hi) = self.unpair(range);
        // Rows read through a route over the list, so a captured list is not copied.
        let (e, rows) = self.row_spans(list.0);
        // Each row's range, relative to its row and empty when `hi <= lo`, and each row's end in
        // the result.
        let ranges: Vec<(i64, i64)> = {
            let (l, h) = (self.ints(&lo), self.ints(&hi));
            l.iter().zip(h.iter()).map(|(&a, &z)| (a, z.max(a))).collect()
        };
        self.release(lo);
        self.release(hi);
        // A range's width can exceed `i64` (from `i64::MIN` to `i64::MAX`), so it is taken in `i128`.
        let width = |a: i64, z: i64| (z as i128 - a as i128) as usize;
        let mut total = 0;
        let out: Vec<usize> = ranges.iter().map(|&(a, z)| { total += width(a, z); total }).collect();
        let inside = ranges.iter().zip(&rows).all(|(&(a, z), &(s, t))| a >= 0 && z as usize <= t - s);
        let g = if inside {
            let (sa, sl): (Vec<usize>, Vec<usize>) = ranges.iter().zip(&rows).map(|(&(a, z), &(s, _))| (s + a as usize, (z - a) as usize)).unzip();
            V(self.gather_runs(&[e], &vec![0; sa.len()], &sa, Lens::Each(&sl)))
        } else {
            let mut at = Vec::with_capacity(total);
            for (&(a, z), &(s, t)) in ranges.iter().zip(&rows) {
                // Positions relative to the row, so that nothing is added to a value near the edge.
                let len = (t - s) as i64;
                at.extend((a..z).map(|r| if r >= 0 && r < len { s + r as usize } else { MISS }));
            }
            let eh = self.handle(e);
            let g = self.gather_rows(&eh, &at);
            self.release(eh);
            g
        };
        self.release(list);
        self.list_with(out, g)
    }

    /// Positions node `p`, whose row `i` belongs to row `owner[i]` of the haystack: elements `e`,
    /// row `r` at `spans[r]`.
    fn gather_at(&mut self, p: usize, owner: &[usize], spans: &[(usize, usize)], e: usize) -> usize {
        self.flat_node(p);
        match self.hdrs[p].kind {
            NodeKind::Leaf { .. } => {
                let pos = self.ints(&V(p));
                let abs: Vec<usize> = pos.iter().zip(owner).map(|(&q, &r)| {
                    let (a, z) = spans[r];
                    if q >= 0 && (q as usize) < z - a { a + q as usize } else { MISS }
                }).collect();
                let g = self.gather_rows(&V(e), &abs);
                g.0
            }
            NodeKind::Prod { start, n } => {
                let mut fs = Vec::with_capacity(n);
                for i in 0..n { let k = self.kids[start + i]; fs.push(V(self.gather_at(k, owner, spans, e))); }
                if fs.is_empty() { self.unit(owner.len()).0 } else { self.prod(fs).0 }
            }
            NodeKind::List { elems, .. } => {
                self.flat_node(elems);
                if let NodeKind::Leaf { col, .. } = self.hdrs[elems].kind {
                    // Rows of positions: each row's positions into its owner's span, in one loop
                    // over the rows and their positions; no owner column for the elements.
                    let pspans = self.spans(p);
                    // Into a leaf: the values themselves, in the same loop, with no position column.
                    if let Some(vals) = self.pick_from_leaf(col, e, &pspans, owner, spans) {
                        let g = self.leaf(vals);
                        return self.list_like(p, g).0;
                    }
                    let abs: Vec<usize> = if col == NONE { Vec::new() } else {
                        with_int_slice!(self.col(col), |pos, v| {
                            let mut abs = Vec::with_capacity(pos.len());
                            for (&(pa, pz), &r) in pspans.iter().zip(owner) {
                                let (a, z) = spans[r];
                                abs.extend(pos[pa..pz].iter().map(|&q| { let q = v(q); if q >= 0 && (q as usize) < z - a { a + q as usize } else { MISS } }));
                            }
                            abs
                        })
                    };
                    let g = self.gather_rows(&V(e), &abs);
                    return self.list_like(p, g).0;
                }
                let inner: Vec<usize> = owners(self.ends(p)).into_iter().map(|i| owner[i]).collect();
                let g = self.gather_at(elems, &inner, spans, e);
                self.list_like(p, V(g)).0
            }
            NodeKind::Sum { start, n, .. } => {
                // Each lane's rows keep their owners: lane row `o` of lane `t` is the row tagged
                // `t` at offset `o`. A lane row no row reaches is read against row 0's haystack,
                // and nothing reads it.
                let (tags, offs) = self.tag_columns(p);
                let mut owners: Vec<Vec<usize>> = (0..n).map(|l| vec![0; self.hdrs[self.kids[start + l]].rows]).collect();
                for (i, (&t, &o)) in tags.iter().zip(&offs).enumerate() { owners[t][o] = owner[i]; }
                let mut lanes = Vec::with_capacity(n);
                for (l, owners) in owners.iter().enumerate() { lanes.push(V(self.gather_at(self.kids[start + l], owners, spans, e))); }
                self.sum_like(p, lanes).0
            }
            k => panic!("gather: positions of {k:?}"),
        }
    }

    /// [`Heap::gather_at`] for rows of positions, leaf column `pos` with rows `pspans`, into
    /// elements `e`: the values themselves, when `e` is a leaf stored as a slice and `pos` has a
    /// column (`None` otherwise).
    fn pick_from_leaf(&self, pos: usize, e: usize, pspans: &[(usize, usize)], owner: &[usize], spans: &[(usize, usize)]) -> Option<ColData> {
        let NodeKind::Leaf { col: ec, .. } = self.hdrs[e].kind else { return None };
        if pos == NONE || ec == NONE { return None; }
        let pos = self.col(pos);
        Some(match self.col(ec) {
            // A miss reads zero: a frame that does not hold zero is read another way.
            ColRef::Int(r) if r.base == 0 => {
                fn go<W: Off>(r: IntRef, pos: ColRef, pspans: &[(usize, usize)], owner: &[usize], spans: &[(usize, usize)]) -> Offs {
                    W::wrap(with_int_slice!(pos, |pos, v| pick_rows(r.offs_as::<W>().unwrap(), pos, v, pspans, owner, spans)))
                }
                let offs = crate::flat::col::by_width!(r.offs.width(), W => go::<W>(r, pos, pspans, owner, spans));
                ColData::ints(Ints { base: 0, lo: r.lo.min(0), hi: r.hi.max(0), offs })
            }
            ColRef::F64(v) => ColData::f64(with_int_slice!(pos, |pos, p| pick_rows(v, pos, p, pspans, owner, spans))),
            _ => return None,
        })
    }

    /// `(X, tags)` → a sum of `n` lanes of `X`: row `i` goes to lane `tags[i]`; a tag past the
    /// last lane, or negative, goes to the last.
    pub(crate) fn branch(&mut self, x: V, n: usize) -> V {
        let (data, tags) = self.unpair(x);
        let last = n.saturating_sub(1) as u64;
        let t: Vec<usize> = self.ints(&tags).iter().map(|&t| (t as u64).min(last) as usize).collect();
        self.release(tags);
        // Each lane's rows, and each row's offset in its lane.
        let by = crate::flat::kernels::by_lane(t.len(), n, |i| t[i], |i| i, true);
        let mut lanes = Vec::with_capacity(n);
        for l in 0..n { lanes.push(self.gather_rows(&data, by.lane(l))); }
        self.release(data);
        // Every row in one lane is a constant tag, as a gather makes it, so that `unwrap` and
        // others read the lane as it is.
        if let Some(l) = (0..n).find(|&l| by.lane(l).len() == t.len()) {
            return self.sum(TagsIn::Const { tag: l, rows: t.len() }, lanes);
        }
        self.sum(TagsIn::Column { tags: t.iter().map(|&x| x as u8).collect(), offs: by.places }, lanes)
    }

    /// A sum whose lanes all have one shape → that shape, each row read from its lane.
    pub(crate) fn unwrap(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Sum { start, n, .. } = self.hdrs[x.0].kind else { panic!("unwrap of a non-sum") };
        let lanes: Vec<usize> = self.kids[start..start + n].to_vec();
        // Every row in one lane: the lane is the answer.
        if let Some(tag) = self.const_tag(x.0) {
            let l = self.handle(lanes[tag]);
            self.release(x);
            return l;
        }
        let (tags, offs) = self.tag_columns(x.0);
        let out = self.gather_runs(&lanes, &tags, &offs, Lens::All(1));
        self.release(x);
        V(out)
    }
}

/// Each element's row.
fn owners(ends: Ends) -> Vec<usize> {
    let mut out = Vec::with_capacity(ends.total());
    let mut a = 0;
    for (r, z) in ends.iter().enumerate() { out.extend(std::iter::repeat_n(r, z - a)); a = z; }
    out
}

/// Values of `vals` at row-relative positions: row `i` of the positions (`pspans[i]` of `pos`)
/// reads its owner's span (`spans[owner[i]]`) of `vals`; a position outside the span reads the
/// default. One loop over the rows and their positions.
fn pick_rows<T: Copy + Default, P: Copy>(vals: &[T], pos: &[P], p: impl Fn(P) -> i64, pspans: &[(usize, usize)], owner: &[usize], spans: &[(usize, usize)]) -> Vec<T> {
    let mut out = Vec::with_capacity(pos.len());
    for (&(pa, pz), &r) in pspans.iter().zip(owner) {
        let (a, z) = spans[r];
        out.extend(pos[pa..pz].iter().map(|&q| { let q = p(q); if q >= 0 && (q as usize) < z - a { vals[a + q as usize] } else { T::default() } }));
    }
    out
}
