//! Routes: a node that names rows of another node instead of holding them
//! ([`NodeKind::Select`]). A gather from one non-leaf source makes one; ops that do not look
//! through routes resolve them in place with [`Heap::flat`], one level deep: leaves are copied,
//! and everything else becomes a route.

use crate::flat::col::{Affine, ColData, ColRef, Kind};
use crate::flat::col::{by_kind, with_ints};
use crate::flat::heap::{Ends, Header, Heap, Lens, NodeKind, Slot, MISS, NONE, V};

impl<'a> Heap<'a> {
    /// The route `v` is, if it is one: its base and its positions, both indices into `hdrs`.
    /// For ops that can work through a route rather than have it resolved.
    pub fn peek(&self, v: &V) -> Option<(usize, usize)> {
        match self.hdrs[v.0].kind { NodeKind::Select { base, positions } => Some((base, positions)), _ => None }
    }

    /// Whether a deep clone of this value has any borrowed references to expand.
    pub(crate) fn holds_ref_route(&self, n: usize) -> bool {
        if self.ref_routes.is_empty() { return false; }
        match self.hdrs[n].kind {
            NodeKind::Select { base, .. } => self.ref_routes.contains_key(&n) || self.holds_ref_route(base),
            NodeKind::List { elems, .. } => self.holds_ref_route(elems),
            NodeKind::Prod { start, n } | NodeKind::Sum { start, n, .. } =>
                self.kids[start..start + n].iter().any(|&kid| self.holds_ref_route(kid)),
            NodeKind::Leaf { .. } => false,
        }
    }

    /// Make `v` a plain node, resolving a route into the rows it names, one level deep (see
    /// `one_level`): leaves are copied, and what is below a non-leaf stays routed. The result
    /// replaces the route's header in place, so every holder of `v` sees it and later reads
    /// do not resolve again. Ops that do not look through routes call this first.
    pub fn flat(&mut self, v: &V) { self.flat_node(v.0) }

    /// [`Heap::flat`] at every node of `v`, so that no route remains anywhere in it: for a host
    /// kernel, which reads columns as plain slices at any depth.
    pub fn flat_all(&mut self, v: &V) { self.flat_all_node(v.0) }

    fn flat_all_node(&mut self, n: usize) {
        self.flat_node(n);
        match self.hdrs[n].kind {
            NodeKind::Prod { start, n: k } | NodeKind::Sum { start, n: k, .. } => {
                for i in start..start + k { let kid = self.kids[i]; self.flat_all_node(kid); }
            }
            NodeKind::List { elems, .. } => self.flat_all_node(elems),
            NodeKind::Leaf { .. } | NodeKind::Select { .. } => {}
        }
    }

    pub(crate) fn flat_node(&mut self, n: usize) {
        let NodeKind::Select { base, positions } = self.hdrs[n].kind else { return };
        self.ref_routes.remove(&n);
        let m = match self.one_level(base, positions) {
            Some(m) => m,
            None if matches!(self.hdrs[base].kind, NodeKind::Leaf { .. }) => self.route_leaf(base, positions),
            None => {
                let offs = self.positions_of(positions);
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
                let offs = self.positions_of(positions);
                let be = self.ends(base);
                let (mut ends, mut at, mut acc) = (Vec::with_capacity(rows), Vec::new(), 0);
                for &p in &offs {
                    let (a, z) = be.span(p);
                    at.extend(a as i64..z as i64);
                    acc += z - a;
                    ends.push(acc);
                }
                let pos = self.push_leaf_i64(at);
                let e = self.route(elems, pos);
                self.release_node(pos);
                Some(self.list_with(ends, V(e)).0)
            }
            NodeKind::Sum { start, n, .. } => {
                // Each row's lane and offset; a miss is lane 0 at a miss, which reads its default.
                let offs = self.positions_of(positions);
                let (lane_of, within) = self.lanes_of(base, &offs);
                let by = crate::flat::kernels::by_lane(rows, n, |i| lane_of[i], |i| if within[i] == MISS { -1 } else { within[i] as i64 }, true);
                let one_lane = (0..n).find(|&l| by.lane(l).len() == rows);
                let lanes: Vec<usize> = (start..start + n).map(|i| self.kids[i]).collect();
                let mut out = Vec::with_capacity(n);
                for (l, k) in lanes.into_iter().enumerate() {
                    let pos = self.push_leaf_i64(by.lane(l).to_vec());
                    out.push(self.route(k, pos));
                    self.release_node(pos);
                }
                // Every row in one lane is a constant tag, at the row numbers, as a gather makes it.
                let (t, o) = match one_lane {
                    Some(l) => (self.push_affine(Affine::constant(l as i64, rows)), self.push_affine(Affine::iota(rows))),
                    None => (
                        self.push_col(Slot::Local(ColData::u8(lane_of.iter().map(|&l| l as u8).collect()))),
                        self.push_col(Slot::Local(ColData::i64(by.places))),
                    ),
                };
                let (start, n) = self.push_kids(out);
                Some(self.push(rows, NodeKind::Sum { tags: t, offs: o, start, n, in_order: true }))
            }
            _ => None,
        }
    }

    /// Rows `positions` of node `base`, as a new node (count 1): a route, or for a leaf a copy.
    /// A route of a route composes, so routes never chain. `positions` is an `i64` leaf; the
    /// new route takes its own reference to it, and to `base`.
    pub(crate) fn route(&mut self, base: usize, positions: usize) -> usize {
        let rows = self.hdrs[positions].rows;
        match self.hdrs[base].kind {
            NodeKind::Leaf { .. } => self.route_leaf(base, positions),
            NodeKind::Select { base: b, positions: inner } => {
                // The composed positions: the inner route's positions, read in place at these
                // only. A miss in either stays a miss.
                let outer = self.positions_of(positions);
                let inner_at = self.positions(inner);
                let len = inner_at.len();
                let at: Vec<i64> = with_ints!(inner_at, |q| outer.iter().map(|&p| if p < len { q(p) } else { -1 }).collect());
                let composed = self.push_leaf_i64(at);
                self.hdrs[b].refs += 1;
                let out = self.push(rows, NodeKind::Select { base: b, positions: composed });
                if let Some(&arena) = self.ref_routes.get(&base) { self.ref_routes.insert(out, arena); }
                out
            }
            _ => {
                self.hdrs[base].refs += 1;
                self.hdrs[positions].refs += 1;
                self.push(rows, NodeKind::Select { base, positions })
            }
        }
    }

    /// Rows `positions` (an integer leaf, a miss -1) of `base`: a route, or for a leaf a copy.
    pub fn route_to(&mut self, base: &V, positions: &V) -> V {
        // A position past the base's rows is a miss, stored as -1, as gather stores it: reads
        // through the route then need not know the base's rows.
        let rows = self.hdrs[base.0].rows;
        let past = with_ints!(self.positions(positions.0), |q| (0..self.hdrs[positions.0].rows).any(|i| q(i) >= rows as i64));
        if past {
            let at: Vec<i64> = self.positions_of(positions.0).into_iter().map(|p| if p < rows { p as i64 } else { -1 }).collect();
            let fixed = V(self.push_leaf_i64(at));
            let out = self.route_to(base, &fixed);
            self.release(fixed);
            return out;
        }
        if !self.routes {
            let offs = self.positions_of(positions.0);
            return self.gather_copy(&[base], &vec![0; offs.len()], &offs);
        }
        V(self.route(base.0, positions.0))
    }

    /// Rows `positions` of leaf `base`, as a copy (count 1). The positions are read in place, at
    /// their own storage: resolving a route over a product copies each leaf field this way, and
    /// a `usize` copy of the positions, or a column of tags naming the one source, would be
    /// written once per field, as much again as the data. A miss (-1, or past the base's rows)
    /// reads as the default, as [`Heap::gather`] reads it.
    fn route_leaf(&mut self, base: usize, positions: usize) -> usize {
        let rows = self.hdrs[positions].rows;
        let len = self.hdrs[base].rows;
        let NodeKind::Leaf { col, kind } = self.hdrs[base].kind else { unreachable!("a leaf") };
        if rows == 0 { return self.push(0, NodeKind::Leaf { col: NONE, kind }); }
        let at = self.positions(positions);
        // A constant, read anywhere in its rows, is the same constant (a miss reads zero).
        if let Some(k) = self.const_int(&V(base)) {
            if with_ints!(at, |q| (0..rows).all(|i| (q(i) as usize) < len)) { return self.affine_leaf(Affine::constant(k, rows), kind).0; }
        }
        let data = match (col != NONE).then(|| self.col(col)) {
            // An affine column has no slice to read: its rows are computed, and written at its
            // storage (`i64`, or bytes for a byte constant read with misses).
            Some(ColRef::Affine(f)) => {
                let xs: Vec<i64> = with_ints!(at, |q| (0..rows).map(|i| { let o = q(i) as usize; if o < len { f.at(o) } else { 0 } }).collect());
                match kind { Kind::U8 => ColData::u8(xs.into_iter().map(|x| x as u8).collect()), _ => ColData::i64(xs) }
            }
            c => by_kind!(kind, T => {
                let src: &[T] = c.map_or(&[], |c| c.get::<T>());
                // Positions held as a slice are read by iterating it, which needs no bound check
                // per position; through `with_ints!` each read is an index, checked.
                let pick = |p: usize| src.get(p).copied().unwrap_or_default();
                ColData::new(match at {
                    ColRef::I64(ps) => ps.iter().map(|&p| pick(p as usize)).collect::<Vec<T>>(),
                    ColRef::U8(ps) => ps.iter().map(|&p| pick(p as usize)).collect(),
                    at => with_ints!(at, |q| (0..rows).map(|i| pick(q(i) as usize)).collect()),
                })
            }),
        };
        let col = self.push_col(Slot::Local(data));
        self.push(rows, NodeKind::Leaf { col, kind })
    }

    fn push_leaf_i64(&mut self, xs: Vec<i64>) -> usize {
        let rows = xs.len();
        let col = self.push_col(Slot::Local(ColData::i64(xs)));
        self.push(rows, NodeKind::Leaf { col, kind: Kind::I64 })
    }

    pub(crate) fn positions_of(&self, positions: usize) -> Vec<usize> {
        let NodeKind::Leaf { col, .. } = self.hdrs[positions].kind else { unreachable!("positions are a leaf") };
        if col == NONE { return Vec::new(); }
        self.col(col).map_ints(|p| p as usize)
    }

    /// Route `positions`, as stored (affine for a constant row): a miss is -1, which reads back
    /// as `MISS` through `as usize`.
    pub(crate) fn positions(&self, positions: usize) -> ColRef<'_> {
        match self.hdrs[positions].kind {
            NodeKind::Leaf { col, .. } if col != NONE => self.col(col),
            _ => ColRef::I64(&[]),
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
                Ends::Col(e) => (0..at.len()).map(|i| { let q = p(i) as usize; if q < rows { (if q == 0 { 0 } else { e[q - 1] as usize }, e[q] as usize) } else { (0, 0) } }).collect(),
                Ends::Affine(_) => (0..at.len()).map(|i| { let q = p(i) as usize; if q < rows { (b.start(q), b.end(q)) } else { (0, 0) } }).collect(),
            });
            return (elems, spans);
        }
        let e = self.elems_of(list);
        (e, self.spans(list))
    }
}
