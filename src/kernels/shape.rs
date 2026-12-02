//! Family 1: kernels that rebuild structure from headers and row ends. The elements stay where
//! they are; `zip` and `chunk` copy them only when rows disagree in length or leave a remainder.

use crate::col::ColData;
use crate::heap::{Bounds, BoundsIn, Ends, Heap, NodeKind, Shape, Tags, TagsIn, V};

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
    /// Into lane `t` of a sum whose lanes have these shapes.
    Inject(usize, Vec<Shape>),
    /// A list of sums as its tags and a list per lane, and back.
    Unweave,
    Weave,
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub fn apply_shape(&mut self, op: &ShapeOp, x: V) -> V {
        match op {
            ShapeOp::Len => self.len(x),
            ShapeOp::Enlist => self.enlist(x),
            ShapeOp::Zip => self.zip(x),
            ShapeOp::Transpose => self.transpose(x),
            ShapeOp::Flatten => self.flatten(x),
            ShapeOp::Chunk(k) => self.chunk(x, *k),
            ShapeOp::Cut => self.cut(x),
            ShapeOp::Inject(t, lanes) => self.inject(x, *t, lanes),
            ShapeOp::Unweave => self.unweave(x),
            ShapeOp::Weave => self.weave(x),
        }
    }

    /// Each list row's length, as an `i64` leaf, consuming the list.
    pub fn len(&mut self, v: V) -> V {
        // Through a route: the base's lengths, read at the route's positions. No element moves.
        if let Some((base, positions)) = self.peek(&v) {
            let NodeKind::List { bounds, .. } = self.hdrs[base].kind else { panic!("len of a non-list") };
            let at = self.positions_of(positions);
            let base_rows = self.hdrs[base].rows;
            let out: Vec<i64> = match bounds {
                Bounds::Stride { k } => at.iter().map(|&r| if r < base_rows { k as i64 } else { 0 }).collect(),
                Bounds::Ends { col } => {
                    let e = self.col(col).i64s();
                    at.iter().map(|&r| if r >= base_rows { 0 } else { e[r] - if r == 0 { 0 } else { e[r - 1] } }).collect()
                }
            };
            self.release(v);
            return self.leaf(ColData::i64(out));
        }
        self.flat(&v);
        let NodeKind::List { bounds, .. } = self.hdrs[v.0].kind else { panic!("len of a non-list") };
        let rows = self.hdrs[v.0].rows;
        let out: Vec<i64> = match bounds {
            Bounds::Stride { k } => vec![k as i64; rows],
            Bounds::Ends { col } => {
                let e = self.col(col).i64s();
                let mut prev = 0;
                e.iter().map(|&x| { let d = x - prev; prev = x; d }).collect()
            }
        };
        self.release(v);
        self.leaf(ColData::i64(out))
    }

    /// Each row a one-element list.
    pub fn enlist(&mut self, x: V) -> V {
        let rows = self.rows(&x);
        self.list(BoundsIn::Stride { k: 1, rows }, x)
    }

    /// `(List<X>, List<Y>, ..)` → `List<(X, Y, ..)>`. Lists of equal row lengths are rewrapped
    /// with nothing moved, under the first list's row ends; a row whose lists differ in length
    /// keeps the shortest.
    pub fn zip(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("zip of a non-product") };
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let rows = self.hdrs[x.0].rows;
        let elems: Vec<usize> = lists.iter().map(|&l| self.elems_of(l)).collect();
        if lists.is_empty() {
            self.release(x);
            let u = self.unit(0);
            return self.list_with(vec![0; rows], u);
        }
        if lists.windows(2).all(|w| self.ends(w[0]).same(&self.ends(w[1]))) {
            let fields: Vec<V> = elems.iter().map(|&e| self.handle(e)).collect();
            let p = self.prod(fields);
            let out = self.list_like(lists[0], p);
            self.release(x);
            return out;
        }
        // Each row keeps its shortest list's length; every field's elements are copied.
        let keep: Vec<usize> = {
            let ends: Vec<Ends> = lists.iter().map(|&l| self.ends(l)).collect();
            (0..rows).map(|r| ends.iter().map(|e| e.end(r) - e.start(r)).min().unwrap_or(0)).collect()
        };
        let mut fields = Vec::with_capacity(n);
        for (&l, &e) in lists.iter().zip(&elems) {
            let (sa, sz): (Vec<usize>, Vec<usize>) = {
                let ends = self.ends(l);
                (0..rows).map(|r| { let a = ends.start(r); (a, a + keep[r]) }).unzip()
            };
            fields.push(V(self.gather_spans(&[e], &vec![0; rows], &sa, &sz)));
        }
        self.release(x);
        let p = self.prod(fields);
        let mut acc = 0;
        self.list_with(keep.iter().map(|k| { acc += k; acc }).collect(), p)
    }

    /// `List<(X, Y, ..)>` → `(List<X>, List<Y>, ..)`: each list shares the input's row ends.
    pub fn transpose(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        self.flat_node(e);
        let NodeKind::Prod { n, .. } = self.hdrs[e].kind else { panic!("transpose of a list of non-products") };
        let mut out = Vec::with_capacity(n);
        for f in 0..n {
            let eh = self.handle(e);
            let field = self.field(eh, f);
            out.push(self.list_like(x.0, field));
        }
        let rows = self.hdrs[x.0].rows;
        self.release(x);
        if out.is_empty() { self.unit(rows) } else { self.prod(out) }
    }

    /// `List<List<X>>` → `List<X>`: the inner elements, under new row ends.
    pub fn flatten(&mut self, x: V) -> V {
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
    pub fn chunk(&mut self, x: V, k: usize) -> V {
        let e = self.elems_of(x.0);
        let ends = self.ends(x.0);
        let rows = ends.rows();
        let pieces: Vec<usize> = (0..rows).map(|r| (ends.end(r) - ends.start(r)).checked_div(k).unwrap_or(0)).collect();
        let exact = (0..rows).all(|r| pieces[r] * k == ends.end(r) - ends.start(r));
        let elems = if exact { self.handle(e) } else {
            let (sa, sz): (Vec<usize>, Vec<usize>) = (0..rows).map(|r| { let a = ends.start(r); (a, a + pieces[r] * k) }).unzip();
            V(self.gather_spans(&[e], &vec![0; rows], &sa, &sz))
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
    pub fn cut(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let m = self.mask(&mask);
        self.release(mask);
        let ends = self.ends(x.0);
        let (mut inner, mut outer) = (Vec::new(), Vec::with_capacity(ends.rows()));
        let mut a = 0;
        for z in ends.iter() {
            #[allow(clippy::needless_range_loop)]
            for i in a..z { if i > a && m[i] { inner.push(i); } }
            if z > a { inner.push(z); }
            outer.push(inner.len());
            a = z;
        }
        self.release(x);
        let inner = self.list_with(inner, vals);
        self.list_with(outer, inner)
    }

    /// `X` → a sum whose rows are all in lane `tag`; the other lanes are empty of their shapes.
    pub fn inject(&mut self, x: V, tag: usize, lanes: &[Shape]) -> V {
        let rows = self.rows(&x);
        let mut x = Some(x);
        let vs: Vec<V> = lanes.iter().enumerate().map(|(l, s)| if l == tag { x.take().unwrap() } else { self.empty(s) }).collect();
        self.sum(TagsIn::Const { tag, rows }, vs)
    }

    /// `List<{A | B | ..}>` → `(List<Byte>, List<A>, List<B>, ..)`: the tags under the list's rows
    /// (sharing the sum's tag column), and each lane's payloads under per-row counts of its tag.
    /// A lane whose rows already lie in element order is kept as it is; otherwise its rows are
    /// gathered into that order.
    pub fn unweave(&mut self, x: V) -> V {
        let e = self.elems_of(x.0);
        self.flat_node(e);
        let NodeKind::Sum { tags: t, start, n } = self.hdrs[e].kind else { panic!("unweave of a list of non-sums") };
        let lanes: Vec<usize> = self.kids[start..start + n].to_vec();
        let (tags, offs) = self.tag_columns(e);
        let (mut at, mut lane_ends) = (vec![Vec::new(); n], vec![Vec::new(); n]);
        let mut a = 0;
        for z in self.ends(x.0).iter() {
            for i in a..z { at[tags[i]].push(offs[i]); }
            for (l, ends) in lane_ends.iter_mut().enumerate() { ends.push(at[l].len()); }
            a = z;
        }
        let tag_leaf = match t {
            Tags::Column { tags: c, .. } => self.leaf_on(c),
            Tags::Const { tag } => self.leaf(ColData::u8(vec![tag as u8; tags.len()])),
        };
        let mut out = vec![self.list_like(x.0, tag_leaf)];
        for ((&l, at), ends) in lanes.iter().zip(&at).zip(lane_ends) {
            let in_order = at.len() == self.hdrs[l].rows && at.iter().enumerate().all(|(i, &p)| i == p);
            let lane = if in_order { self.handle(l) } else { self.gather(&[&V(l)], &vec![0; at.len()], at) };
            out.push(self.list_with(ends, lane));
        }
        self.release(x);
        self.prod(out)
    }

    /// `(List<tag>, List<A>, List<B>, ..)` → `List<{A | B | ..}>`, the inverse of `unweave`: each
    /// element takes its tag's lane's next payload. The lanes' elements are the sum's lanes.
    pub fn weave(&mut self, x: V) -> V {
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
