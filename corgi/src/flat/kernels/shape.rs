//! Family 1: kernels that rebuild structure from headers and row ends. The elements stay where
//! they are; `zip`, `chunk` and `unweave` copy them only when rows disagree in length, leave a
//! remainder, or hold a lane's rows out of element order.

use crate::flat::col::{ColData, ColRef};
use crate::flat::heap::{BoundsIn, Ends, Heap, Lens, NodeKind, TagsIn, V};
use crate::Shape;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum ShapeOp {
    /// Each list row's length.
    Len,
    Enlist,
    Zip,
    Transpose,
    Flatten,
    Chunk(usize),
    Cut,
    /// A list of sums as its tags and a list per lane, and back.
    Unweave,
    Weave,
}

impl<'a> Heap<'a> {
    pub(crate) fn check_inject(&self, x: &V, t: usize, lanes: &[Option<Shape>]) -> Result<(), crate::flat::heap::TypeError> {
        use crate::flat::heap::TypeError as E;
        let s = self.sh(x);
        if t >= lanes.len() || lanes.len() > 256 { return Err(E(format!("inject: lane {t} of {}", lanes.len()))); }
        // The lane the payload fills may be undeclared, and takes the payload's shape; any
        // other lane must be declared, as it is built empty.
        for (l, lane) in lanes.iter().enumerate() {
            match lane {
                Some(d) if !d.is_concrete() => return Err(E(format!("inject: lane {l} needs a concrete declaration, got {d}"))),
                Some(d) if l == t && !s.is_type(d) => return Err(E(format!("Inject: lane {t} is declared {d}, got {s}"))),
                None if l != t => return Err(E(format!("inject: lane {l} has no shape"))),
                _ => {}
            }
        }
        Ok(())
    }

    /// The shape rule of each op, read from the operand's headers (see `check_wise`).
    pub(crate) fn check_shape(&self, op: &ShapeOp, x: &V) -> Result<(), crate::flat::heap::TypeError> {
        use crate::flat::heap::TypeError as E;
        let s = self.sh(x);
        let ok = |c: bool, who: &str, what: &str| if c { Ok(()) } else { E::expected(who, what, s) };
        let all_fields = |f: &dyn Fn(crate::flat::heap::Sh) -> bool| s.arity().is_some_and(|n| n > 0 && (0..n).all(|i| f(s.field(i))));
        match op {
            ShapeOp::Len => ok(s.elem().is_some(), "len", "a list"),
            ShapeOp::Enlist => Ok(()),
            ShapeOp::Zip => ok(all_fields(&|f| f.elem().is_some()), "zip", "a product of lists"),
            ShapeOp::Transpose => ok(s.elem().and_then(|e| e.arity()).is_some_and(|n| n > 0), "transpose", "a list of products"),
            ShapeOp::Flatten => ok(s.elem().and_then(|e| e.elem()).is_some(), "flatten", "a list of lists"),
            ShapeOp::Chunk(k) => { ok(s.elem().is_some(), "chunk", "a list")?; if *k == 0 { Err(E("chunk: the width must be positive".into())) } else { Ok(()) } }
            ShapeOp::Cut => ok(s.elem().is_some_and(|e| e.is_prod_of(2) && e.field(0).is_int()), "cut", "a list of (Int mask, X)"),
            ShapeOp::Unweave => ok(s.elem().and_then(|e| e.lanes()).is_some(), "unweave", "a list of sums"),
            ShapeOp::Weave => ok(
                s.arity().is_some_and(|n| (2..=257).contains(&n) && s.field(0).elem().is_some_and(|t| t.is_int()) && (1..n).all(|i| s.field(i).elem().is_some())),
                "weave", "(List<Int> tags, List<A>, ..)"),
        }
    }
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub(crate) fn apply_shape(&mut self, op: &ShapeOp, x: V) -> V {
        match op {
            ShapeOp::Len => self.len(x),
            ShapeOp::Enlist => self.enlist(x),
            ShapeOp::Zip => self.zip(x),
            ShapeOp::Transpose => self.transpose(x),
            ShapeOp::Flatten => self.flatten(x),
            ShapeOp::Chunk(k) => self.chunk(x, *k),
            ShapeOp::Cut => self.cut(x),
            ShapeOp::Unweave => self.unweave(x),
            ShapeOp::Weave => self.weave(x),
        }
    }

    /// Each list row's length, as an integer leaf, consuming the list.
    pub(crate) fn len(&mut self, v: V) -> V {
        // Through a route: the base's lengths, read at the route's positions. No element moves.
        if let Some((base, positions)) = self.peek(&v) {
            let at = self.positions_of(positions, self.hdrs[base].rows);
            let e = self.ends(base);
            let out: Vec<i64> = at.iter().map(|&r| { let (a, z) = e.span(r); (z - a) as i64 }).collect();
            self.release(v);
            return self.leaf(ColData::i64(out));
        }
        self.flat(&v);
        let out = match self.ends(v.0) {
            // Rows of one length: that length, as a constant.
            Ends::Stride { k, rows } => ColData::constant(k as i64, rows),
            // Each length is the difference of adjacent ends, a block at a time: the ends before
            // each block's are the block shifted by one, so no running value is carried through
            // memory (a closure holding it did that, 10x slower). Lengths lie from zero to the
            // last end, and are written at that width.
            Ends::Col(e) => {
                let (c, n) = (ColRef::Int(e), e.len());
                let mut w = crate::flat::col::IntWriter::new(0, e.hi.max(0), n);
                let (mut buf, mut prev) = (vec![0i64; n.min(crate::flat::col::BLOCK) + 1], crate::flat::col::block_buf(n));
                for a in (0..n).step_by(crate::flat::col::BLOCK) {
                    let k = (n - a).min(crate::flat::col::BLOCK);
                    let xs = c.block(a, &mut buf[1..k + 1]);
                    prev[0] = if a == 0 { 0 } else { e.at(a - 1) };
                    prev[1..k].copy_from_slice(&xs[..k - 1]);
                    w.extend_zip(xs, &prev[..k], |x, p| x - p);
                }
                ColData::ints(w.finish())
            }
        };
        self.release(v);
        self.leaf(out)
    }

    /// Each row a one-element list.
    pub(crate) fn enlist(&mut self, x: V) -> V {
        let rows = self.rows(&x);
        self.list(BoundsIn::Stride { k: 1, rows }, x)
    }

    /// `(List<X>, List<Y>, ..)` → `List<(X, Y, ..)>`. Lists of equal row lengths are rewrapped
    /// with nothing moved, under the first list's row ends; a row whose lists differ in length
    /// keeps the shortest.
    pub(crate) fn zip(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("zip of a non-product") };
        let rows = self.hdrs[x.0].rows;
        if n == 0 {
            self.release(x);
            let u = self.unit(0);
            return self.list_with(vec![0; rows], u);
        }
        // The lists resolved first, so that what follows only reads them: each by its index in
        // the child table, with nothing collected.
        for i in 0..n { let l = self.kids[start + i]; self.flat_node(l); }
        let elems = |h: &Self, i: usize| match h.hdrs[h.kids[start + i]].kind { NodeKind::List { elems, .. } => elems, _ => panic!("zip of a non-list") };
        if (1..n).all(|i| self.ends(self.kids[start + i - 1]).same(&self.ends(self.kids[start + i]))) {
            // The elements under the first list's row ends: one header, and a child entry each.
            let mark = self.kids_mark();
            for i in 0..n { let e = elems(self, i); self.push_kid(e); }
            let p = self.prod_since(mark);
            let out = self.list_like(self.kids[start], p);
            self.release(x);
            return out;
        }
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let elems: Vec<usize> = (0..n).map(|i| elems(self, i)).collect();
        // Each row keeps its shortest list's length; every field's elements are copied.
        let keep: Vec<usize> = {
            let mut keep = vec![usize::MAX; rows];
            for &l in &lists {
                let mut a = 0;
                for (k, z) in keep.iter_mut().zip(self.ends(l).iter()) { *k = (*k).min(z - a); a = z; }
            }
            keep
        };
        let mut fields = Vec::with_capacity(n);
        for (&l, &e) in lists.iter().zip(&elems) {
            let sa: Vec<usize> = std::iter::once(0).chain(self.ends(l).iter()).take(rows).collect();
            fields.push(V(self.gather_runs(&[e], &vec![0; rows], &sa, Lens::Each(&keep))));
        }
        self.release(x);
        let p = self.prod(fields);
        let mut acc = 0;
        self.list_with(keep.iter().map(|k| { acc += k; acc }).collect(), p)
    }

    /// `List<(X, Y, ..)>` → `(List<X>, List<Y>, ..)`: each list shares the input's row ends.
    pub(crate) fn transpose(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        self.flat_node(e);
        let NodeKind::Prod { n, .. } = self.hdrs[e].kind else { panic!("transpose of a list of non-products") };
        let rows = self.hdrs[x.0].rows;
        if n == 0 { self.release(x); return self.unit(rows); }
        // Each field as a list under the input's row ends, its header written and its number
        // added as the next child: nothing collected.
        self.flat_node(x.0);
        let mark = self.kids_mark();
        for f in 0..n {
            let NodeKind::Prod { start, .. } = self.hdrs[e].kind else { unreachable!() };
            let field = self.kids[start + f];
            self.hdrs[field].refs += 1;
            let l = self.list_like(x.0, V(field));
            // The list's header takes the field's reference; the product takes the list's.
            self.kids.push(l.0);
        }
        self.release(x);
        self.prod_since(mark)
    }

    /// `List<List<X>>` → `List<X>`: the inner elements, under new row ends.
    pub(crate) fn flatten(&mut self, x: V) -> V {
        let inner_list = self.elems_of(x.0);
        let e = self.elems_of(inner_list);
        let ends = {
            let (outer, inner) = (self.ends(x.0), self.ends(inner_list));
            outer.iter().map(|o| if o == 0 { 0 } else { inner.end(o - 1) }).collect()
        };
        let e = self.handle(e);
        self.release(x);
        self.list_with(ends, e)
    }

    /// Each row cut into pieces of `k` elements; a remainder is dropped.
    pub(crate) fn chunk(&mut self, x: V, k: usize) -> V {
        let e = self.elems_of(x.0);
        let ends = self.ends(x.0);
        let rows = ends.rows();
        let pieces: Vec<usize> = (0..rows).map(|r| (ends.end(r) - ends.start(r)).checked_div(k).unwrap_or(0)).collect();
        let exact = (0..rows).all(|r| pieces[r] * k == ends.end(r) - ends.start(r));
        let elems = if exact { self.handle(e) } else {
            let (sa, sl): (Vec<usize>, Vec<usize>) = (0..rows).map(|r| (ends.start(r), pieces[r] * k)).unzip();
            V(self.gather_runs(&[e], &vec![0; rows], &sa, Lens::Each(&sl)))
        };
        self.release(x);
        let total: usize = pieces.iter().sum();
        let inner = self.list(BoundsIn::Stride { k, rows: total }, elems);
        let mut acc = 0;
        let outer = pieces.iter().map(|p| { acc += p; acc }).collect();
        self.list_with(outer, inner)
    }

    /// `List<(mask, X)>` → `List<List<X>>`: a piece starts at each marked element and at each
    /// row's first. Only row ends are written.
    pub(crate) fn cut(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let (inner, outer) = {
            let m = self.mask(&mask);
            let ends = self.ends(x.0);
            // Each piece's end, without a branch on the data: every position is written, and the
            // count advances past it only where a piece ends there.
            let (mut inner, mut outer) = (vec![0usize; m.len() + ends.rows()], Vec::with_capacity(ends.rows()));
            let (mut a, mut n) = (0, 0);
            for z in ends.iter() {
                for (i, &b) in m.iter().enumerate().take(z).skip(a + 1) { inner[n] = i; n += (b != 0) as usize; }
                inner[n] = z;
                n += (z > a) as usize;
                outer.push(n);
                a = z;
            }
            inner.truncate(n);
            (inner, outer)
        };
        self.release(mask);
        self.release(x);
        let inner = self.list_with(inner, vals);
        self.list_with(outer, inner)
    }

    /// `X` → a sum whose rows are all in lane `tag`; the other lanes are empty of their shapes.
    pub(crate) fn inject(&mut self, x: V, tag: usize, lanes: &[Option<Shape>]) -> V {
        let rows = self.rows(&x);
        let mut x = Some(x);
        let vs: Vec<V> = lanes.iter().enumerate().map(|(l, s)| if l == tag { x.take().unwrap() } else { self.empty(s.as_ref().expect("a lane the payload does not fill is declared")) }).collect();
        self.sum(TagsIn::Const { tag, rows }, vs)
    }

    /// `List<{A | B | ..}>` → `(List<Byte>, List<A>, List<B>, ..)`: the tags under the list's rows
    /// (sharing the sum's tag column), and each lane's payloads under per-row counts of its tag.
    /// A lane whose rows already lie in element order is kept as it is; otherwise its rows are
    /// gathered into that order.
    pub(crate) fn unweave(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        self.flat_node(e);
        let NodeKind::Sum { tags: t, start, n, .. } = self.hdrs[e].kind else { panic!("unweave of a list of non-sums") };
        let lanes: Vec<usize> = self.kids[start..start + n].to_vec();
        let (tags, offs) = self.tag_columns(e);
        // For each of `len` places, how many of `marks` are at or below it.
        let counts = |marks: &[usize], len: usize| { let mut c = vec![0usize; len]; for &m in marks { c[m] += 1; } for i in 1..len { c[i] += c[i - 1]; } c };
        // Each element's row (the row ends at or before it), and each lane's (row, offset) pairs.
        let ends: Vec<usize> = self.ends(x.0).iter().collect();
        let row = counts(&ends, tags.len() + 1);
        let by = crate::flat::kernels::by_lane(tags.len(), n, |i| tags[i], |i| (row[i], offs[i]), false);
        let tag_leaf = self.leaf_on(t);
        let mut out = vec![self.list_like(x.0, tag_leaf)];
        for (k, &l) in lanes.iter().enumerate() {
            let (rs, at): (Vec<usize>, Vec<usize>) = by.lane(k).iter().copied().unzip();
            // Under each row, the count of the lane's elements up to the row's end.
            let ends = counts(&rs, ends.len());
            let in_order = at.len() == self.hdrs[l].rows && at.iter().enumerate().all(|(i, &p)| i == p);
            let lane = if in_order { self.handle(l) } else { self.gather_rows(&V(l), &at) };
            out.push(self.list_with(ends, lane));
        }
        self.release(x);
        self.prod(out)
    }

    /// `(List<tag>, List<A>, List<B>, ..)` → `List<{A | B | ..}>`, the inverse of `unweave`: each
    /// element takes its tag's lane's next payload. The lanes' elements are the sum's lanes.
    pub(crate) fn weave(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("weave of a non-product") };
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let elems: Vec<usize> = lists.iter().map(|&l| self.elems_of(l)).collect();
        let tags: Vec<u8> = self.ints(&V(elems[0])).iter().map(|&t| t as u8).collect();
        let mut counts = vec![0i64; n - 1];
        let offs: Vec<i64> = tags.iter().map(|&t| { counts[t as usize] += 1; counts[t as usize] - 1 }).collect();
        let rows = tags.len();
        let tags_in = match tags.first() {
            Some(&t) if tags.iter().all(|&u| u == t) => TagsIn::Const { tag: t as usize, rows },
            _ => TagsIn::Column { tags, offs },
        };
        let lanes: Vec<V> = elems[1..].iter().map(|&e| self.handle(e)).collect();
        let sum = self.sum(tags_in, lanes);
        let out = self.list_like(lists[0], sum);
        self.release(x);
        out
    }
}
