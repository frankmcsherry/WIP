//! Routes: a node that names rows of another node instead of holding them
//! ([`NodeKind::Select`]). A gather from one non-leaf source makes one; ops that do not look
//! through routes resolve them in place with [`Heap::flat`], one level deep: leaves are copied,
//! and everything else becomes a route.

use crate::flat::col::{ColData, ColRef, IntWriter, Ints, Kind, Off, BLOCK};
use crate::flat::col::{with_int_slice, with_ints};
use crate::flat::heap::{BoundsIn, Ends, Header, Heap, Lens, NodeKind, Slot, SumOffs, EMPTY_INTS, MISS, NONE, V};
use crate::flat::heap::gather::{places_ints, pos, positions_ints};

/// A column lies in an interval when its bounds do; otherwise it needs a scan.
fn positions_in(at: ColRef<'_>, range: std::ops::Range<i64>) -> bool {
    match at {
        ColRef::Int(r) if r.len() == 0 || (range.contains(&r.lo) && range.contains(&r.hi)) => true,
        _ => with_ints!(at, |q| (0..at.len()).all(|i| range.contains(&q(i)))),
    }
}

/// Rows in runs that share something: the first row of each run, and the run each row is in.
pub(crate) struct Runs {
    pub(crate) firsts: Vec<usize>,
    pub(crate) run: V,
}

impl<'a> Heap<'a> {
    /// The route `v` is, if it is one: its base and its positions, both indices into `hdrs`.
    /// For ops that can work through a route rather than have it resolved.
    pub(crate) fn peek(&self, v: &V) -> Option<(usize, usize)> {
        match self.hdrs[v.0].kind { NodeKind::Select { base, positions } => Some((base, positions)), _ => None }
    }

    /// Make `v` a plain node, resolving a route into the rows it names, one level deep (see
    /// `one_level`): leaves are copied, and what is below a non-leaf stays routed. The result
    /// replaces the route's header in place, so every holder of `v` sees it and later reads
    /// do not resolve again. Ops that do not look through routes call this first.
    pub(crate) fn flat(&mut self, v: &V) { self.flat_node(v.0) }

    /// [`Heap::flat`] at every node of `v`, so that no route remains anywhere in it: for reading out
    /// columns as plain slices at any depth.
    #[cfg(test)]
    pub(crate) fn flat_all(&mut self, v: &V) { self.flat_all_node(v.0) }

    #[cfg(test)]
    fn flat_all_node(&mut self, n: usize) {
        self.flat_node(n);
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => (),
            NodeKind::Prod { start, n: k } | NodeKind::Sum { start, n: k, .. } => {
                for i in start..start + k { let kid = self.kids[i]; self.flat_all_node(kid); }
            }
            NodeKind::List { elems, .. } => self.flat_all_node(elems),
            NodeKind::Leaf { .. } | NodeKind::Select { .. } => {}
        }
    }

    pub(crate) fn flat_node(&mut self, n: usize) {
        let NodeKind::Select { base, positions } = self.hdrs[n].kind else { return };
        let m = match self.one_level(base, positions) {
            Some(m) => m,
            None if matches!(self.hdrs[base].kind, NodeKind::Leaf { .. }) => self.route_leaf(base, positions),
            None => {
                let offs = self.positions_of(positions, self.hdrs[base].rows);
                self.gather_runs(&[base], &vec![0; offs.len()], &offs, Lens::All(1))
            }
        };
        // The copy's header moves into the route's slot; its own slot is left unreachable.
        self.hdrs[n].kind = self.hdrs[m].kind;
        self.hdrs[m] = Header { rows: 0, refs: 0, kind: NodeKind::Prod { start: 0, n: 0 } };
        self.release_node(base);
        self.release_node(positions);
    }

    /// The rows a route names, resolved one level: a product's fields, a list's elements and a
    /// sum's lanes become routes into the base's, unless they are leaves, which are copied.
    /// So resolving never copies what lies below a non-leaf, which may be large and shared.
    /// `None` for a leaf, or a list of leaves, which [`Heap::gather_runs`] copies by spans.
    /// The positions are read as `usize` only where a list or a sum needs them so; a product's
    /// fields share them as they are.
    fn one_level(&mut self, base: usize, positions: usize) -> Option<usize> {
        let rows = self.hdrs[positions].rows;
        match self.hdrs[base].kind {
            NodeKind::Prod { start, n } => {
                // Every field that is not a leaf shares `positions`.
                let kids: Vec<usize> = (start..start + n).map(|i| self.kids[i]).collect();
                let out: Vec<usize> = kids.into_iter().map(|k| self.route(k, positions)).collect();
                let (start, n) = self.push_kids(out);
                Some(self.push(rows, NodeKind::Prod { start, n }))
            }
            NodeKind::List { elems, .. } if !matches!(self.hdrs[elems].kind, NodeKind::Leaf { .. }) => {
                // A miss is an empty row.
                let offs = self.positions_of(positions, self.hdrs[base].rows);
                let be = self.ends(base);
                let stride = be.width().filter(|_| offs.iter().all(|&p| p < be.rows()));
                let mut ends = Vec::with_capacity(if stride.is_some() { 0 } else { rows });
                let mut at = Vec::new();
                for &p in &offs {
                    let (a, z) = be.span(p);
                    at.extend(a..z);
                    if stride.is_none() { ends.push(at.len()); }
                }
                let pos = self.push_positions(&at, self.hdrs[elems].rows);
                let e = self.route(elems, pos);
                self.release_node(pos);
                Some(match stride {
                    Some(k) => self.list(BoundsIn::Stride { k, rows }, V(e)),
                    None => self.list_with(ends, V(e)),
                }.0)
            }
            NodeKind::Sum { start, n, .. } => {
                // Each row's lane and offset; a miss is lane 0 at a miss, which reads its default.
                let offs = self.positions_of(positions, self.hdrs[base].rows);
                let (lane_of, within) = self.lanes_of(base, &offs);
                let by = crate::flat::kernels::by_lane(rows, n, |i| lane_of[i], |i| within[i], true);
                let one_lane = (0..n).find(|&l| by.lane(l).len() == rows);
                let lanes: Vec<usize> = (start..start + n).map(|i| self.kids[i]).collect();
                let mut out = Vec::with_capacity(n);
                for (l, k) in lanes.into_iter().enumerate() {
                    let pos = self.push_positions(by.lane(l), self.hdrs[k].rows);
                    out.push(self.route(k, pos));
                    self.release_node(pos);
                }
                // Every row in one lane is a constant tag, at the row numbers, as a gather makes it.
                let (t, o) = match one_lane {
                    Some(l) => (self.push_const(l as i64, rows), SumOffs::IOTA),
                    None => (
                        self.push_col(Slot::Local(ColData::ints(Ints::bytes(lane_of.iter().map(|&l| l as u8).collect(), 0, n as i64 - 1)))),
                        SumOffs::of(self.push_col(Slot::Local(ColData::ints(places_ints(&by.places, rows))))),
                    ),
                };
                let (start, n) = self.push_kids(out);
                Some(self.push(rows, NodeKind::Sum { tags: t, offs: o, start, n, in_order: true }))
            }
            _ => None,
        }
    }

    /// Rows `positions` of node `base`, as a new node (count 1): a route, or for a leaf a copy.
    /// A route of a route composes, so routes never chain. `positions` is an integer leaf; the
    /// new route takes its own reference to it, and to `base`.
    pub(crate) fn route(&mut self, base: usize, positions: usize) -> usize {
        let rows = self.hdrs[positions].rows;
        match self.hdrs[base].kind {
            NodeKind::Leaf { .. } => self.route_leaf(base, positions),
            NodeKind::Select { base: b, positions: inner } => {
                // The composed positions: the inner route's positions, read in place at these
                // only. A miss in either stays a miss.
                let outer = self.positions_of(positions, self.hdrs[inner].rows);
                let inner_at = self.positions(inner);
                let len = inner_at.len();
                let at: Vec<usize> = with_ints!(inner_at, |q| outer.iter().map(|&p| if p < len { pos(q(p)) } else { MISS }).collect());
                let composed = self.push_positions(&at, self.hdrs[b].rows);
                self.hdrs[b].refs += 1;
                self.push(rows, NodeKind::Select { base: b, positions: composed })
            }
            _ => {
                self.hdrs[base].refs += 1;
                self.hdrs[positions].refs += 1;
                self.push(rows, NodeKind::Select { base, positions })
            }
        }
    }

    /// Rows `positions` (an integer leaf; a negative position, or one past the rows, is a miss)
    /// of `base`: a route, or for a leaf a copy.
    pub(crate) fn route_to(&mut self, base: &V, positions: &V) -> V {
        // A negative position is written as the miss gather writes, the number of the base's
        // rows: every position is then a row or past the rows, and a read through the route takes
        // a position past the rows as a miss.
        let rows = self.hdrs[base.0].rows;
        if !positions_in(self.positions(positions.0), 0..i64::MAX) {
            let at = self.positions_of(positions.0, rows);
            let fixed = V(self.push_positions(&at, rows));
            let out = self.route_to(base, &fixed);
            self.release(fixed);
            return out;
        }
        if !self.routes {
            let offs = self.positions_of(positions.0, rows);
            return self.gather_copy(&[base], &vec![0; offs.len()], &offs);
        }
        V(self.route(base.0, positions.0))
    }

    /// All the rows of `v` as one run.
    pub(crate) fn one_run(&mut self, v: &V) -> Runs {
        let rows = self.hdrs[v.0].rows;
        Runs { firsts: vec![0], run: self.leaf(ColData::constant(0, rows)) }
    }

    /// The runs of rows that name one stored row for the field of a field of `v` at `path`, if
    /// that is a route and the runs hold two rows or more on average. A field without a list is left
    /// out: to copy a number to every row costs about as much as to work it out there.
    pub(crate) fn runs(&mut self, v: &V, path: &[usize]) -> Option<Runs> {
        // The routes on the way to the field, from the outside in.
        let (mut n, mut routes) = (v.0, vec![]);
        for step in 0..=path.len() {
            if let NodeKind::Select { base, .. } = self.hdrs[n].kind { routes.push(n); n = base; }
            if let Some(&field) = path.get(step) {
                let NodeKind::Prod { start, .. } = self.hdrs[n].kind else { return None };
                n = self.kids[start + field];
            }
        }
        if routes.is_empty() || !self.holds_list(n) { return None; }
        // A route within a route is composed with it, as reading the field would.
        let mut routes = routes.into_iter();
        let first = routes.next().expect("not empty");
        let mut route = self.handle(first);
        for inner in routes {
            let (_, positions) = self.peek(&route).expect("a route of what is not a leaf");
            let composed = V(self.route(inner, positions));
            self.release(std::mem::replace(&mut route, composed));
        }
        let (_, positions) = self.peek(&route).expect("a route of what is not a leaf");
        let found = self.runs_of(positions);
        self.release(route);
        let (firsts, run) = found?;
        let run = V(self.push_positions(&run, firsts.len()));
        Some(Runs { firsts, run })
    }

    /// The first of each run of equal positions, and the run each is in, if there are two or more
    /// to a run on average.
    fn runs_of(&self, positions: usize) -> Option<(Vec<usize>, Vec<usize>)> {
        let at = self.positions(positions);
        if at.constant().is_some() { return Some((vec![0], vec![0; at.len()])); }
        with_int_slice!(at, |ps, _v| {
            let runs = 1 + ps.windows(2).filter(|w| w[0] != w[1]).count();
            if runs * 2 > ps.len() { return None; }
            let (mut firsts, mut run) = (Vec::with_capacity(runs), Vec::with_capacity(ps.len()));
            for (i, p) in ps.iter().enumerate() {
                if i == 0 || *p != ps[i - 1] { firsts.push(i); }
                run.push(firsts.len() - 1);
            }
            Some((firsts, run))
        })
    }

    /// A leaf of `kind` over a new column.
    pub(crate) fn routed_leaf(&mut self, kind: Kind, data: ColData) -> V {
        let rows = data.len();
        let col = self.push_col(Slot::Local(data));
        V(self.push(rows, NodeKind::Leaf { col, kind }))
    }

    /// Rows `positions` of leaf `base`, as a copy (count 1). The positions are read in place, at
    /// their own storage: resolving a route over a product copies each leaf field this way, and
    /// a `usize` copy of the positions, or a column of tags naming the one source, would be
    /// written once per field, as much again as the data. A miss (negative, or past the base's
    /// rows) reads as the default, as [`Heap::gather`] reads it. Integers keep their frame where
    /// it holds zero or nothing misses, and copy their offsets.
    fn route_leaf(&mut self, base: usize, positions: usize) -> usize {
        let rows = self.hdrs[positions].rows;
        let len = self.hdrs[base].rows;
        let NodeKind::Leaf { col, kind } = self.hdrs[base].kind else { unreachable!("a leaf") };
        if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
        let at = self.positions(positions);
        let inside = positions_in(at, 0..len as i64);
        // A one-row leaf and a constant column both read the same value
        // everywhere, unless there is a miss (which reads zero).
        if (len == 1 || self.const_int(&V(base)).is_some()) && inside {
            return self.routed_leaf(kind, self.col(col).repeat_first(rows)).0;
        }
        /// `src` at the positions, a miss as `miss`: positions held as a slice are read by
        /// iterating it, which needs no bound check per position.
        fn pick<T: Copy>(src: &[T], at: ColRef, miss: T) -> Vec<T> {
            with_int_slice!(at, |ps, v| ps.iter().map(|&p| src.get(pos(v(p))).copied().unwrap_or(miss)).collect())
        }
        let data = match (col != NONE).then(|| self.col(col)) {
            None if kind == Kind::F64 => ColData::f64(vec![0.0; rows]),
            None => ColData::constant(0, rows),
            Some(ColRef::F64(src)) => ColData::f64(pick(src, at, 0.0)),
            // A frame that holds zero, or no miss: the offsets copy.
            Some(ColRef::Int(r)) if inside || (r.base <= 0 && (0i64.wrapping_sub(r.base) as u64) <= r.offs.width().max()) => {
                let zero = 0i64.wrapping_sub(r.base) as u64;
                fn go<W: Off>(r: crate::flat::col::IntRef, at: ColRef, zero: u64) -> crate::flat::col::Offs { W::wrap(pick(r.offs_as::<W>().unwrap(), at, W::new(zero))) }
                let offs = crate::flat::col::by_width!(r.offs.width(), W => go::<W>(r, at, zero));
                let (lo, hi) = if inside { (r.lo, r.hi) } else { (r.lo.min(0), r.hi.max(0)) };
                ColData::ints(Ints { base: r.base, lo, hi, offs })
            }
            // A frame without zero must widen for a miss: the values are read, and written at the width their bounds and zero need.
            Some(c) => {
                let (lo, hi) = c.int_bounds();
                let (lo, hi) = if inside { (lo, hi) } else { (lo.min(0), hi.max(0)) };
                let mut w = IntWriter::new(lo, hi, rows);
                let mut buf = crate::flat::col::block_buf(rows);
                with_ints!(c, |f| with_int_slice!(at, |ps, v| for chunk in ps.chunks(BLOCK) {
                    for (b, &p) in buf.iter_mut().zip(chunk) { let o = pos(v(p)); *b = if o < len { f(o) } else { 0 }; }
                    w.extend(&buf[..chunk.len()]);
                }));
                ColData::ints(w.finish())
            }
        };
        self.routed_leaf(kind, data).0
    }

    /// A positions leaf over `at`, into a node of `rows` rows (a position past them is a miss).
    fn push_positions(&mut self, at: &[usize], rows: usize) -> usize {
        let n = at.len();
        let col = self.push_col(Slot::Local(ColData::ints(positions_ints(at, rows))));
        self.push(n, NodeKind::Leaf { col, kind: Kind::Int })
    }

    /// Route `positions` as rows of a node of `rows` rows: a negative position, or one past the
    /// rows, is [`MISS`].
    pub(crate) fn positions_of(&self, positions: usize, rows: usize) -> Vec<usize> {
        let NodeKind::Leaf { col, .. } = self.hdrs[positions].kind else { unreachable!("positions are a leaf") };
        if col == NONE { return Vec::new(); }
        self.col(col).map_ints(|p| if (p as u64) < rows as u64 { p as usize } else { MISS })
    }

    /// Route `positions`, as stored (width zero for a constant row): a miss is past the base's rows,
    /// or negative.
    pub(crate) fn positions(&self, positions: usize) -> ColRef<'_> {
        match self.hdrs[positions].kind {
            NodeKind::Leaf { col, .. } if col != NONE => self.col(col),
            _ => EMPTY_INTS,
        }
    }

    /// A list's rows as spans of an elements node, read through a route rather than resolving
    /// it: the elements, and each row's `(start, end)` in them. A routed list's rows are its
    /// base's rows at the route's positions (a miss is an empty row), so no element moves.
    pub(crate) fn row_spans(&mut self, list: usize) -> (usize, Vec<(usize, usize)>) {
        if let NodeKind::Select { base, positions } = self.hdrs[list].kind {
            let NodeKind::List { elems, .. } = self.hdrs[base].kind else { panic!("a list expected") };
            // The positions and the base's ends each matched once, outside the loop; a miss is an
            // empty row.
            let (b, at) = (self.ends(base), self.positions(positions));
            let rows = b.rows();
            let spans = with_ints!(at, |p| match b {
                Ends::Col(e) => with_ints!(ColRef::Int(e), |end| (0..at.len()).map(|i| { let q = pos(p(i)); if q < rows { (if q == 0 { 0 } else { end(q - 1) as usize }, end(q) as usize) } else { (0, 0) } }).collect()),
                Ends::Stride { .. } => (0..at.len()).map(|i| { let q = pos(p(i)); if q < rows { (b.start(q), b.end(q)) } else { (0, 0) } }).collect(),
            });
            return (elems, spans);
        }
        let e = self.elems_of(list);
        (e, self.spans(list))
    }
}
