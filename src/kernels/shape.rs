//! Family 1: kernels that rebuild structure from headers and row ends. The elements stay where
//! they are; `zip` and `chunk` copy them only when rows disagree in length or leave a remainder.

use crate::col::ColData;
use crate::heap::{Bounds, BoundsIn, Heap, NodeKind, Shape, TagsIn, V};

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
    /// with nothing moved; a row whose lists differ in length keeps the shortest.
    pub fn zip(&mut self, x: V) -> V {
        self.flat(&x);
        let NodeKind::Prod { start, n } = self.hdrs[x.0].kind else { panic!("zip of a non-product") };
        let lists: Vec<usize> = self.kids[start..start + n].to_vec();
        let ends: Vec<Vec<usize>> = lists.iter().map(|&l| self.ends_of(l)).collect();
        let rows = self.hdrs[x.0].rows;
        let agree = ends.windows(2).all(|w| w[0] == w[1]);
        let mut fields = Vec::with_capacity(n);
        let out_ends: Vec<usize> = if agree {
            for &l in &lists { let e = self.elems_of(l); fields.push(self.handle(e)); }
            ends.first().cloned().unwrap_or_else(|| vec![0; rows])
        } else {
            // Each row keeps its shortest list's length; every field's elements are copied.
            let start_of = |e: &[usize], r: usize| if r == 0 { 0 } else { e[r - 1] };
            let keep: Vec<usize> = (0..rows).map(|r| ends.iter().map(|e| e[r] - start_of(e, r)).min().unwrap_or(0)).collect();
            for (f, &l) in lists.iter().enumerate() {
                let (sa, sz): (Vec<usize>, Vec<usize>) = (0..rows).map(|r| { let a = start_of(&ends[f], r); (a, a + keep[r]) }).unzip();
                let e = self.elems_of(l);
                let g = self.gather_spans(&[e], &vec![0; rows], &sa, &sz);
                fields.push(V(g));
            }
            let mut acc = 0;
            keep.iter().map(|k| { acc += k; acc }).collect()
        };
        self.release(x);
        let elems = if fields.is_empty() { self.unit(*out_ends.last().unwrap_or(&0)) } else { self.prod(fields) };
        self.list_with(out_ends, elems)
    }

    /// `List<(X, Y, ..)>` → `(List<X>, List<Y>, ..)`: each list has the same row ends.
    pub fn transpose(&mut self, x: V) -> V {
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        self.flat_node(e);
        let NodeKind::Prod { n, .. } = self.hdrs[e].kind else { panic!("transpose of a list of non-products") };
        let mut out = Vec::with_capacity(n);
        for f in 0..n {
            let eh = self.handle(e);
            let field = self.field(eh, f);
            out.push(self.list_with(ends.clone(), field));
        }
        self.release(x);
        if out.is_empty() { let rows = ends.len(); self.unit(rows) } else { self.prod(out) }
    }

    /// `List<List<X>>` → `List<X>`: the inner elements, under new row ends.
    pub fn flatten(&mut self, x: V) -> V {
        let outer = self.ends_of(x.0);
        let inner_list = self.elems_of(x.0);
        let inner = self.ends_of(inner_list);
        let ends = outer.iter().map(|&o| if o == 0 { 0 } else { inner[o - 1] }).collect();
        let e = self.elems_of(inner_list);
        let e = self.handle(e);
        self.release(x);
        self.list_with(ends, e)
    }

    /// Each row cut into pieces of `k` elements; a remainder is dropped.
    pub fn chunk(&mut self, x: V, k: usize) -> V {
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        let rows = ends.len();
        let starts: Vec<usize> = (0..rows).map(|r| if r == 0 { 0 } else { ends[r - 1] }).collect();
        let pieces: Vec<usize> = (0..rows).map(|r| (ends[r] - starts[r]).checked_div(k).unwrap_or(0)).collect();
        let exact = (0..rows).all(|r| pieces[r] * k == ends[r] - starts[r]);
        let elems = if exact { self.handle(e) } else {
            let sz: Vec<usize> = (0..rows).map(|r| starts[r] + pieces[r] * k).collect();
            V(self.gather_spans(&[e], &vec![0; rows], &starts, &sz))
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
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let m = self.mask(&mask);
        self.release(mask);
        let (mut inner, mut outer) = (Vec::new(), Vec::with_capacity(ends.len()));
        let mut a = 0;
        for &z in &ends {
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
}
