//! Families 1, 2 and the list generators of family 4: kernels that rebuild structure. Most of
//! them write only headers and row ends, and leave the elements where they are; the ones that
//! move elements gather them (a route when the elements are not a leaf).

use crate::col::ColData;
use crate::heap::{Bounds, BoundsIn, Heap, NodeKind, Shape, Tags, TagsIn, MISS, V};

fn tags_of(h: &Heap, n: usize) -> Tags {
    match h.hdrs[n].kind { NodeKind::Sum { tags, .. } => tags, k => panic!("a sum expected, found {k:?}") }
}

impl<'a> Heap<'a> {
    /// A list's row ends, as positions in its elements.
    pub fn ends_of(&mut self, list: usize) -> Vec<usize> {
        self.flat_node(list);
        let rows = self.hdrs[list].rows;
        match self.hdrs[list].kind {
            NodeKind::List { bounds: Bounds::Stride { k }, .. } => (1..=rows).map(|r| r * k).collect(),
            NodeKind::List { bounds: Bounds::Ends { col }, .. } => self.col(col).i64s().iter().map(|&e| e as usize).collect(),
            k => panic!("a list expected, found {k:?}"),
        }
    }

    /// A list's elements node (after resolving a route).
    pub fn elems_of(&mut self, list: usize) -> usize {
        self.flat_node(list);
        match self.hdrs[list].kind {
            NodeKind::List { elems, .. } => elems,
            k => panic!("a list expected, found {k:?}"),
        }
    }

    /// A list over `elems` (moved in) with row ends `ends`.
    pub fn list_with(&mut self, ends: Vec<usize>, elems: V) -> V {
        self.list(BoundsIn::Ends(ColData::i64(ends.into_iter().map(|e| e as i64).collect()).into()), elems)
    }

    /// A new handle to node `n`.
    fn handle(&mut self, n: usize) -> V { self.hdrs[n].refs += 1; V(n) }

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
        let pieces: Vec<usize> = (0..rows).map(|r| if k == 0 { 0 } else { (ends[r] - starts[r]) / k }).collect();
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
            for i in a..z { if i > a && m[i] { inner.push(i); } }
            if z > a { inner.push(z); }
            outer.push(inner.len());
            a = z;
        }
        self.release(x);
        let inner = self.list_with(inner, vals);
        self.list_with(outer, inner)
    }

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

    /// Per row the integers `lo .. hi`, empty when `lo >= hi`.
    pub fn range(&mut self, x: V) -> V {
        let (lo, hi) = self.unpair(x);
        let (l, h) = (self.ints(&lo).into_owned(), self.ints(&hi).into_owned());
        self.release(lo);
        self.release(hi);
        let (mut ends, mut xs) = (Vec::with_capacity(l.len()), Vec::new());
        for (&a, &b) in l.iter().zip(&h) {
            if b > a { xs.extend(a..b); }
            ends.push(xs.len());
        }
        let e = self.leaf(ColData::i64(xs));
        self.list_with(ends, e)
    }

    /// Per row the integers `0 .. n`.
    pub fn iota(&mut self, x: V) -> V {
        let rows = self.rows(&x);
        let zeros = self.leaf(ColData::i64(vec![0; rows]));
        let p = self.prod([zeros, x]);
        self.range(p)
    }

    /// `X` → a sum whose rows are all in lane `tag`; the other lanes are empty of their shapes.
    pub fn inject(&mut self, x: V, tag: usize, lanes: &[Shape]) -> V {
        let rows = self.rows(&x);
        let mut x = Some(x);
        let vs: Vec<V> = lanes.iter().enumerate().map(|(l, s)| if l == tag { x.take().unwrap() } else { self.empty(s) }).collect();
        self.sum(TagsIn::Const { tag, rows }, vs)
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
        if let Tags::Const { tag } = tags_of(self, x.0) {
            let l = self.handle(lanes[tag]);
            self.release(x);
            return l;
        }
        let (tags, offs) = self.tag_columns(x.0);
        let out = self.gather_nodes(&lanes, &tags, &offs);
        self.release(x);
        V(out)
    }

    /// A sum with `f` applied to the lanes in `arms` (lane `arms[i]` gets `f(i, lane)`); the
    /// tags and the other lanes are kept. A sum held alone is rewritten in place.
    pub fn map_lanes(&mut self, x: V, arms: &[usize], mut f: impl FnMut(&mut Self, usize, V) -> V) -> V {
        self.flat(&x);
        let NodeKind::Sum { tags, start, n } = self.hdrs[x.0].kind else { panic!("match on a non-sum") };
        let rows = self.hdrs[x.0].rows;
        if self.hdrs[x.0].refs == 1 {
            for (i, &k) in arms.iter().enumerate() {
                // The sum's slot hands its count to the lane's handle, and takes the result's.
                let out = f(self, i, V(self.kids[start + k]));
                self.kids[start + k] = out.0;
            }
            return x;
        }
        let tags_in = match tags {
            crate::heap::Tags::Const { tag } => TagsIn::Const { tag, rows },
            crate::heap::Tags::Column { tags, offs } => TagsIn::Column {
                tags: self.col(tags).get::<u8>().to_vec(),
                offs: self.col(offs).i64s().to_vec(),
            },
        };
        let mut lanes = Vec::with_capacity(n);
        for l in 0..n {
            let h = self.handle(self.kids[start + l]);
            lanes.push(match arms.iter().position(|&k| k == l) { Some(i) => f(self, i, h), None => h });
        }
        self.release(x);
        self.sum(tags_in, lanes)
    }

    /// A sum's tag and lane offset for every row, as columns.
    pub fn tag_columns(&self, n: usize) -> (Vec<usize>, Vec<usize>) {
        let rows = self.hdrs[n].rows;
        match tags_of(self, n) {
            Tags::Const { tag } => (vec![tag; rows], (0..rows).collect()),
            Tags::Column { tags, offs } => (
                self.col(tags).get::<u8>().iter().map(|&t| t as usize).collect(),
                self.col(offs).i64s().iter().map(|&o| o as usize).collect(),
            ),
        }
    }
}
