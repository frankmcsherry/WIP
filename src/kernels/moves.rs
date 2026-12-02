//! Family 2: kernels that move rows. Each works out positions from a mask, row ends, or tags,
//! and hands them to the arena's gather ([`Heap::gather`]).

use crate::heap::{Heap, NodeKind, Tags, TagsIn, MISS, V};

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum MoveOp {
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
    pub fn apply_move(&mut self, op: &MoveOp, x: V) -> V {
        match op {
            MoveOp::Filter => self.filter(x),
            MoveOp::Append => self.append(x),
            MoveOp::CapList => self.cap_list(x),
            MoveOp::Gather => self.gather_in(x),
            MoveOp::Branch(n) => self.branch(x, *n),
            MoveOp::Unwrap => self.unwrap(x),
        }
    }

    /// `List<(mask, X)>` → `List<X>`: the elements whose mask is set.
    pub fn filter(&mut self, x: V) -> V {
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        let pair = self.handle(e);
        let (mask, vals) = self.unpair(pair);
        let m = self.mask(&mask);
        self.release(mask);
        // Branch-free compress: every position is written, and the count advances only when
        // its mask is set, so a random mask costs no mispredictions.
        let mut keep = vec![0usize; m.len()];
        let mut n = 0;
        for (i, &b) in m.iter().enumerate() { keep[n] = i; n += b as usize; }
        keep.truncate(n);
        // Each row's end in `keep`: the running count of set bits at the row's end.
        let mut out = Vec::with_capacity(ends.len());
        let (mut a, mut c) = (0, 0);
        for &z in &ends { c += m[a..z].iter().filter(|&&b| b).count(); out.push(c); a = z; }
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
