//! The flat header: an append-only arena of value headers.
//!
//! A value is a handle `V`, the index of its root header. Headers are `Copy` records in one
//! `Vec<Node>`; a product's or sum's children are a contiguous range of one `Vec<u32>` of header
//! indices. Columns (leaf data, list row ends, sum tags and offsets) are the only other storage,
//! in one `Vec<Slot>`. Only columns that arrive as `Arc`s, or leave through [`Heap::extract`], are
//! behind an `Arc`; columns borrowed from an input buffer ([`Lane`]) live as long as the arena's
//! lifetime `'a` allows, and `extract` copies the ones it reaches into owned storage.
//!
//! Sharing inside the arena is counted per header with a plain `u32` (`refs`): handles and child
//! slots both count. `share` is an increment, `release` a decrement that releases children when a
//! count reaches zero. Nothing is freed until [`Heap::reset`]; a released column's `Vec` goes back
//! to a pool, so a warm arena allocates nothing to build headers and little to gather.
//!
//! A leaf may be written in place when its header's count is one (no other handle or parent reaches
//! it) and its column is local, borrowed from an input, or shared with an `Arc` that `get_mut`
//! finds unique. This is the
//! same rule corgi applies today with `Arc::get_mut` on leaves, moved to the header counts.

use crate::col::{Col, ColData, Kind, Lane};
use std::sync::Arc;

/// A column index meaning "no column": an empty leaf, which needs no buffer.
pub const NONE: u32 = u32::MAX;

/// How a list's rows partition its elements.
#[derive(Clone, Copy, Debug)]
pub enum Bounds {
    /// Row `i` is elements `i*k .. (i+1)*k`.
    Stride { k: usize },
    /// Row `i` ends at element `ends[i]`, an `i64` column.
    Ends { col: u32 },
}

/// How a sum's rows are assigned to its lanes.
#[derive(Clone, Copy, Debug)]
pub enum Tags {
    /// Every row is in lane `tag`, at its own row number.
    Const { tag: u32 },
    /// Row `i` is in lane `tags[i]` (a `u8` column) at offset `offs[i]` (an `i64` column).
    Column { tags: u32, offs: u32 },
}

/// One header. Every field is an index or a count; a header owns nothing.
#[derive(Clone, Copy, Debug)]
pub enum Node {
    Unit { rows: usize },
    /// `col` is an index into the column slots, or [`NONE`] for an empty leaf.
    Leaf { col: u32, kind: Kind },
    /// Children `kids[start .. start + n]`.
    Prod { rows: usize, start: u32, n: u32 },
    List { rows: usize, bounds: Bounds, elems: u32 },
    /// Lanes `kids[start .. start + n]`.
    Sum { rows: usize, tags: Tags, start: u32, n: u32 },
}

/// A column slot.
enum Slot<'a> {
    /// Made in this arena: no `Arc` until it leaves.
    Local(ColData),
    /// Arrived from outside, or left through `extract`.
    Shared(Col),
    /// A range of an input buffer, writable while the arena holds it.
    Borrowed(Lane<'a>),
    /// Released; its `Vec`, if it had one, went to the pool.
    Dead,
}

/// A column's elements, read-only, wherever they live.
#[derive(Clone, Copy)]
pub enum ColRef<'s> {
    I64(&'s [i64]),
    U8(&'s [u8]),
}

impl<'s> ColRef<'s> {
    pub fn i64s(self) -> &'s [i64] { match self { ColRef::I64(s) => s, _ => panic!("column is not i64") } }
    pub fn u8s(self) -> &'s [u8] { match self { ColRef::U8(s) => s, _ => panic!("column is not u8") } }
    pub fn len(self) -> usize { match self { ColRef::I64(s) => s.len(), ColRef::U8(s) => s.len() } }
    pub fn is_empty(self) -> bool { self.len() == 0 }
}

fn col_ref(d: &ColData) -> ColRef<'_> {
    match d.kind() { Kind::I64 => ColRef::I64(d.i64s()), Kind::U8 => ColRef::U8(d.u8s()) }
}

/// A column as handed to [`Heap::leaf`] or as list ends: owned, shared, or borrowed.
pub enum ColIn<'a> {
    Owned(ColData),
    Shared(Col),
    Borrowed(Lane<'a>),
}
impl From<ColData> for ColIn<'_> { fn from(d: ColData) -> Self { ColIn::Owned(d) } }
impl From<Col> for ColIn<'_> { fn from(c: Col) -> Self { ColIn::Shared(c) } }
impl<'a> From<Lane<'a>> for ColIn<'a> { fn from(l: Lane<'a>) -> Self { ColIn::Borrowed(l) } }
impl ColIn<'_> {
    fn kind(&self) -> Kind {
        match self { ColIn::Owned(d) => d.kind(), ColIn::Shared(c) => c.kind(), ColIn::Borrowed(l) => l.kind() }
    }
    fn len(&self) -> usize {
        match self { ColIn::Owned(d) => d.len(), ColIn::Shared(c) => c.len(), ColIn::Borrowed(l) => l.len() }
    }
}
impl<'a> From<ColIn<'a>> for Slot<'a> {
    fn from(c: ColIn<'a>) -> Self {
        match c { ColIn::Owned(d) => Slot::Local(d), ColIn::Shared(a) => Slot::Shared(a), ColIn::Borrowed(l) => Slot::Borrowed(l) }
    }
}

/// A handle to a value in a [`Heap`]. Not `Copy`: a handle is used once (moved into a parent, or
/// released); `Heap::share` makes another. Dropping one without releasing it only keeps its
/// headers counted, which costs in-place writes, never correctness.
#[derive(Debug, PartialEq, Eq)]
pub struct V(u32);

impl V {
    pub fn id(&self) -> u32 { self.0 }
}

/// A list's bounds as handed to [`Heap::list`].
pub enum BoundsIn<'a> {
    Stride { k: usize, rows: usize },
    Ends(ColIn<'a>),
}

/// A sum's tags as handed to [`Heap::sum`].
pub enum TagsIn {
    Const { tag: u32, rows: usize },
    Column { tags: Vec<u8>, offs: Vec<i64> },
}

/// The arena. `'a` is how long the input buffers it borrows from live.
#[derive(Default)]
pub struct Heap<'a> {
    nodes: Vec<Node>,
    refs: Vec<u32>,
    kids: Vec<u32>,
    cols: Vec<Slot<'a>>,
    // Pools: buffers returned by released columns and finished scratch, reused by later work.
    pool_i64: Vec<Vec<i64>>,
    pool_u8: Vec<Vec<u8>>,
    pool_u32: Vec<Vec<u32>>,
    pool_usize: Vec<Vec<usize>>,
    /// Off: released buffers go back to the allocator, and every buffer is a fresh allocation.
    /// For measuring what the pools are worth.
    no_pools: bool,
}

/// A value outside any arena: its reachable headers, renumbered from zero, and its columns.
/// This is the storage form (what a chunk would keep); `Heap::import` brings it back in.
#[derive(Clone, Debug)]
pub struct Term {
    pub nodes: Vec<Node>,
    pub kids: Vec<u32>,
    pub cols: Vec<Col>,
    pub root: u32,
}

impl std::fmt::Debug for ColData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Col({:?}, {} rows)", self.kind(), self.len())
    }
}

impl<'a> Heap<'a> {
    pub fn new() -> Self { Self::default() }

    /// An arena that hands released buffers back to the allocator instead of pooling them.
    pub fn without_pools() -> Self { Heap { no_pools: true, ..Self::default() } }

    // ---- pools -------------------------------------------------------------------------------

    fn take_i64(&mut self) -> Vec<i64> { self.pool_i64.pop().unwrap_or_default() }
    fn take_u8(&mut self) -> Vec<u8> { self.pool_u8.pop().unwrap_or_default() }
    fn take_u32(&mut self) -> Vec<u32> { self.pool_u32.pop().unwrap_or_default() }
    fn take_usize(&mut self) -> Vec<usize> { self.pool_usize.pop().unwrap_or_default() }
    fn give_u32(&mut self, mut v: Vec<u32>) { if self.no_pools { return; } v.clear(); self.pool_u32.push(v); }
    fn give_usize(&mut self, mut v: Vec<usize>) { if self.no_pools { return; } v.clear(); self.pool_usize.push(v); }
    fn give_col(&mut self, c: ColData) {
        if self.no_pools { return; }
        match c.store {
            crate::col::Store::I64(mut v) => { v.clear(); if v.capacity() > 0 { self.pool_i64.push(v) } }
            crate::col::Store::U8(mut v) => { v.clear(); if v.capacity() > 0 { self.pool_u8.push(v) } }
        }
    }

    // ---- reading ----------------------------------------------------------------------------

    pub fn node(&self, v: &V) -> Node { self.nodes[v.0 as usize] }
    pub fn refs(&self, v: &V) -> u32 { self.refs[v.0 as usize] }
    pub fn headers(&self) -> usize { self.nodes.len() }

    pub fn rows(&self, v: &V) -> usize { self.rows_of(v.0) }
    fn rows_of(&self, n: u32) -> usize {
        match self.nodes[n as usize] {
            Node::Unit { rows } | Node::Prod { rows, .. } | Node::List { rows, .. } | Node::Sum { rows, .. } => rows,
            Node::Leaf { col, .. } => if col == NONE { 0 } else { self.col(col).len() },
        }
    }

    pub fn col(&self, c: u32) -> ColRef<'_> {
        match &self.cols[c as usize] {
            Slot::Local(d) => col_ref(d),
            Slot::Shared(a) => col_ref(a),
            Slot::Borrowed(Lane::I64(s)) => ColRef::I64(s),
            Slot::Borrowed(Lane::U8(s)) => ColRef::U8(s),
            Slot::Dead => panic!("read of a released column"),
        }
    }

    fn kids_of(&self, start: u32, n: u32) -> &[u32] { &self.kids[start as usize..(start + n) as usize] }

    /// A leaf's elements, empty for an empty leaf.
    pub fn leaf_i64s(&self, v: &V) -> &[i64] {
        match self.nodes[v.0 as usize] {
            Node::Leaf { col, .. } => if col == NONE { &[] } else { self.col(col).i64s() },
            n => panic!("not a leaf: {n:?}"),
        }
    }

    // ---- building ---------------------------------------------------------------------------

    fn push(&mut self, n: Node) -> u32 {
        self.nodes.push(n);
        self.refs.push(1);
        (self.nodes.len() - 1) as u32
    }

    fn push_col(&mut self, s: Slot<'a>) -> u32 {
        self.cols.push(s);
        (self.cols.len() - 1) as u32
    }

    pub fn unit(&mut self, rows: usize) -> V { V(self.push(Node::Unit { rows })) }

    /// A leaf over a column: owned (`ColData`), shared (`Col`), or borrowed from an input (`Lane`).
    pub fn leaf(&mut self, c: impl Into<ColIn<'a>>) -> V {
        let c = c.into();
        let kind = c.kind();
        let col = self.push_col(c.into());
        V(self.push(Node::Leaf { col, kind }))
    }

    pub fn empty_leaf(&mut self, kind: Kind) -> V { V(self.push(Node::Leaf { col: NONE, kind })) }

    /// A product of `fields`, which move into it. At least one field (a fieldless product is `unit`).
    pub fn prod(&mut self, fields: impl IntoIterator<Item = V>) -> V {
        let start = self.kids.len() as u32;
        self.kids.extend(fields.into_iter().map(|f| f.0));
        let n = self.kids.len() as u32 - start;
        assert!(n > 0, "a product needs a field");
        let rows = self.rows_of(self.kids[start as usize]);
        V(self.push(Node::Prod { rows, start, n }))
    }

    pub fn list(&mut self, bounds: BoundsIn<'a>, elems: V) -> V {
        let (rows, bounds) = match bounds {
            BoundsIn::Stride { k, rows } => (rows, Bounds::Stride { k }),
            BoundsIn::Ends(d) => (d.len(), Bounds::Ends { col: self.push_col(d.into()) }),
        };
        V(self.push(Node::List { rows, bounds, elems: elems.0 }))
    }

    pub fn sum(&mut self, tags: TagsIn, lanes: impl IntoIterator<Item = V>) -> V {
        let (rows, tags) = match tags {
            TagsIn::Const { tag, rows } => (rows, Tags::Const { tag }),
            TagsIn::Column { tags, offs } => {
                let rows = tags.len();
                let t = self.push_col(Slot::Local(ColData::u8(tags)));
                let o = self.push_col(Slot::Local(ColData::i64(offs)));
                (rows, Tags::Column { tags: t, offs: o })
            }
        };
        let start = self.kids.len() as u32;
        self.kids.extend(lanes.into_iter().map(|l| l.0));
        let n = self.kids.len() as u32 - start;
        V(self.push(Node::Sum { rows, tags, start, n }))
    }

    /// A zero-row value of `shape`: headers only, no column, no allocation in a warm arena.
    pub fn empty(&mut self, shape: &Shape) -> V {
        V(self.empty_of(shape))
    }
    fn empty_of(&mut self, shape: &Shape) -> u32 {
        match shape {
            Shape::Unit => self.push(Node::Unit { rows: 0 }),
            Shape::Int => self.push(Node::Leaf { col: NONE, kind: Kind::I64 }),
            Shape::Byte => self.push(Node::Leaf { col: NONE, kind: Kind::U8 }),
            Shape::List(s) => {
                let elems = self.empty_of(s);
                self.push(Node::List { rows: 0, bounds: Bounds::Stride { k: 0 }, elems })
            }
            Shape::Prod(ss) | Shape::Sum(ss) => {
                let mut tmp = self.take_u32();
                for s in ss { let k = self.empty_of(s); tmp.push(k); }
                let start = self.kids.len() as u32;
                self.kids.extend_from_slice(&tmp);
                let n = tmp.len() as u32;
                self.give_u32(tmp);
                match shape {
                    Shape::Prod(_) => self.push(Node::Prod { rows: 0, start, n }),
                    _ => self.push(Node::Sum { rows: 0, tags: Tags::Const { tag: 0 }, start, n }),
                }
            }
        }
    }

    // ---- sharing ----------------------------------------------------------------------------

    /// Another handle to the same value: one increment, no allocation.
    pub fn share(&mut self, v: &V) -> V {
        self.refs[v.0 as usize] += 1;
        V(v.0)
    }

    /// Give up a handle. Headers whose count reaches zero release their children and columns.
    pub fn release(&mut self, v: V) {
        let mut stack = self.take_u32();
        stack.push(v.0);
        while let Some(n) = stack.pop() {
            let r = &mut self.refs[n as usize];
            *r -= 1;
            if *r > 0 { continue; }
            match self.nodes[n as usize] {
                Node::Unit { .. } => {}
                Node::Leaf { col, .. } => self.release_col(col),
                Node::Prod { start, n, .. } => stack.extend_from_slice(&self.kids[start as usize..(start + n) as usize]),
                Node::List { bounds, elems, .. } => {
                    if let Bounds::Ends { col } = bounds { self.release_col(col); }
                    stack.push(elems);
                }
                Node::Sum { tags, start, n, .. } => {
                    if let Tags::Column { tags, offs } = tags { self.release_col(tags); self.release_col(offs); }
                    stack.extend_from_slice(&self.kids[start as usize..(start + n) as usize]);
                }
            }
        }
        self.give_u32(stack);
    }

    fn release_col(&mut self, c: u32) {
        if c == NONE { return; }
        if let Slot::Local(d) = std::mem::replace(&mut self.cols[c as usize], Slot::Dead) {
            self.give_col(d);
        }
    }

    /// Field `i` of a product, consuming the product's handle. If the handle was the only
    /// reference, the field's count is unchanged and it stays writable.
    pub fn field(&mut self, v: V, i: usize) -> V {
        let Node::Prod { start, n, .. } = self.nodes[v.0 as usize] else { panic!("field of a non-product") };
        assert!((i as u32) < n);
        let k = self.kids[(start as usize) + i];
        self.refs[k as usize] += 1;
        self.release(v);
        V(k)
    }

    /// A list's elements, consuming the list's handle.
    pub fn elems(&mut self, v: V) -> V {
        let Node::List { elems, .. } = self.nodes[v.0 as usize] else { panic!("elems of a non-list") };
        self.refs[elems as usize] += 1;
        self.release(v);
        V(elems)
    }

    /// A leaf's `i64` elements, writable, if no one else can see them: the handle is the only
    /// reference to its header, and the column is local, borrowed, or uniquely held.
    pub fn leaf_i64s_mut(&mut self, v: &V) -> Option<&mut [i64]> {
        if self.refs[v.0 as usize] != 1 { return None; }
        let Node::Leaf { col, kind: Kind::I64 } = self.nodes[v.0 as usize] else { return None };
        if col == NONE { return None; }
        match &mut self.cols[col as usize] {
            Slot::Local(d) => Some(d.i64s_mut()),
            Slot::Shared(a) => Arc::get_mut(a).map(|d| d.i64s_mut()),
            Slot::Borrowed(Lane::I64(s)) => Some(&mut **s),
            Slot::Borrowed(Lane::U8(_)) | Slot::Dead => None,
        }
    }

    /// `v + k` on an `i64` leaf: in place when [`Heap::leaf_i64s_mut`] allows, else into a new
    /// column. Returns whether it wrote in place, for tests and the probe.
    pub fn add_scalar(&mut self, v: V, k: i64) -> (V, bool) {
        if let Some(xs) = self.leaf_i64s_mut(&v) {
            for x in xs.iter_mut() { *x += k; }
            return (v, true);
        }
        let mut out = self.take_i64();
        out.extend(self.leaf_i64s(&v).iter().map(|x| x + k));
        self.release(v);
        (self.leaf(ColData::i64(out)), false)
    }

    // ---- gather -----------------------------------------------------------------------------

    /// Row `i` of the result is row `offs[i]` of source `srcs[tags[i]]`. All sources have one
    /// shape. Sources are borrowed; the result is new headers over new columns. In a warm arena
    /// the scratch and the output columns come from the pools.
    pub fn gather(&mut self, srcs: &[&V], tags: &[u32], offs: &[usize]) -> V {
        assert_eq!(tags.len(), offs.len());
        let mut ids = self.take_u32();
        ids.extend(srcs.iter().map(|v| v.0));
        let out = self.gather_nodes(&ids, tags, offs);
        self.give_u32(ids);
        V(out)
    }

    fn gather_nodes(&mut self, ids: &[u32], tags: &[u32], offs: &[usize]) -> u32 {
        let rows = tags.len();
        match self.nodes[ids[0] as usize] {
            Node::Unit { .. } => self.push(Node::Unit { rows }),
            Node::Leaf { kind, .. } => {
                if rows == 0 { return self.push(Node::Leaf { col: NONE, kind }); }
                let d = match kind {
                    Kind::I64 => {
                        let mut out = self.take_i64();
                        out.reserve(rows);
                        self.with_leaves(ids, |c| c.i64s(), |srcs| {
                            out.extend(tags.iter().zip(offs).map(|(&t, &o)| srcs[t as usize][o]));
                        });
                        ColData::i64(out)
                    }
                    Kind::U8 => {
                        let mut out = self.take_u8();
                        out.reserve(rows);
                        self.with_leaves(ids, |c| c.u8s(), |srcs| {
                            out.extend(tags.iter().zip(offs).map(|(&t, &o)| srcs[t as usize][o]));
                        });
                        ColData::u8(out)
                    }
                };
                let col = self.push_col(Slot::Local(d));
                self.push(Node::Leaf { col, kind })
            }
            Node::Prod { n, .. } => {
                let mut out = self.take_u32();
                let mut fids = self.take_u32();
                for f in 0..n {
                    fids.clear();
                    for &s in ids {
                        let Node::Prod { start, .. } = self.nodes[s as usize] else { panic!("gather: shape mismatch") };
                        fids.push(self.kids[(start + f) as usize]);
                    }
                    let g = self.gather_nodes(&fids, tags, offs);
                    out.push(g);
                }
                let start = self.kids.len() as u32;
                self.kids.extend_from_slice(&out);
                self.give_u32(fids);
                self.give_u32(out);
                self.push(Node::Prod { rows, start, n })
            }
            Node::List { .. } => {
                // Each picked row is a span of one row; lists gather spans, so that a row's
                // elements are copied as one range at every level below.
                let mut sa = self.take_usize();
                let mut sz = self.take_usize();
                sa.extend_from_slice(offs);
                sz.extend(offs.iter().map(|o| o + 1));
                let out = self.gather_spans(ids, tags, &sa, &sz);
                self.give_usize(sa);
                self.give_usize(sz);
                out
            }
            Node::Sum { n, .. } => {
                // Each row's lane and offset in its source, then rows grouped by lane (a counting
                // sort, stable), so each lane gathers one contiguous run of picks.
                let mut lane_of = self.take_u32();
                let mut within = self.take_usize();
                for (&t, &o) in tags.iter().zip(offs) {
                    let (l, w) = self.lane_at(ids[t as usize], o);
                    lane_of.push(l);
                    within.push(w);
                }
                let mut starts = self.take_usize();
                starts.resize(n as usize + 1, 0);
                for &l in &lane_of { starts[l as usize + 1] += 1; }
                for l in 0..n as usize { starts[l + 1] += starts[l]; }
                let (mut ptags, mut poffs) = (self.take_u32(), self.take_usize());
                ptags.resize(rows, 0);
                poffs.resize(rows, 0);
                let mut new_offs = self.take_i64();
                let mut fill = self.take_usize();
                fill.extend_from_slice(&starts[..n as usize]);
                for i in 0..rows {
                    let l = lane_of[i] as usize;
                    let at = fill[l];
                    fill[l] += 1;
                    ptags[at] = tags[i];
                    poffs[at] = within[i];
                    new_offs.push((at - starts[l]) as i64);
                }
                let mut out = self.take_u32();
                let mut lids = self.take_u32();
                for l in 0..n {
                    lids.clear();
                    for &s in ids {
                        let Node::Sum { start, .. } = self.nodes[s as usize] else { panic!("gather: shape mismatch") };
                        lids.push(self.kids[(start + l) as usize]);
                    }
                    let (a, z) = (starts[l as usize], starts[l as usize + 1]);
                    let g = self.gather_nodes(&lids, &ptags[a..z], &poffs[a..z]);
                    out.push(g);
                }
                let one_lane = (0..n as usize).find(|&l| starts[l + 1] - starts[l] == rows);
                let tags_out = match one_lane {
                    Some(l) => {
                        self.give_col(ColData::i64(new_offs));
                        Tags::Const { tag: l as u32 }
                    }
                    None => {
                        let mut t8 = self.take_u8();
                        t8.extend(lane_of.iter().map(|&l| l as u8));
                        let t = self.push_col(Slot::Local(ColData::u8(t8)));
                        let o = self.push_col(Slot::Local(ColData::i64(new_offs)));
                        Tags::Column { tags: t, offs: o }
                    }
                };
                let start = self.kids.len() as u32;
                self.kids.extend_from_slice(&out);
                for v in [lane_of, out, lids, ptags] { self.give_u32(v); }
                for v in [within, starts, poffs, fill] { self.give_usize(v); }
                self.push(Node::Sum { rows, tags: tags_out, start, n })
            }
        }
    }

    /// [`Heap::gather`] by spans: the result is rows `sa[i] .. sz[i]` of source `tags[i]`, for each
    /// `i` in order. Leaves copy each span as one range; lists turn a span of rows into one span of
    /// elements; sums, which route rows one at a time, expand their spans into rows.
    fn gather_spans(&mut self, ids: &[u32], tags: &[u32], sa: &[usize], sz: &[usize]) -> u32 {
        let rows: usize = sa.iter().zip(sz).map(|(a, z)| z - a).sum();
        match self.nodes[ids[0] as usize] {
            Node::Unit { .. } => self.push(Node::Unit { rows }),
            Node::Leaf { kind, .. } => {
                if rows == 0 { return self.push(Node::Leaf { col: NONE, kind }); }
                let d = match kind {
                    Kind::I64 => {
                        let mut out = self.take_i64();
                        out.reserve(rows);
                        self.with_leaves(ids, |c| c.i64s(), |srcs| {
                            for i in 0..tags.len() { out.extend_from_slice(&srcs[tags[i] as usize][sa[i]..sz[i]]); }
                        });
                        ColData::i64(out)
                    }
                    Kind::U8 => {
                        let mut out = self.take_u8();
                        out.reserve(rows);
                        self.with_leaves(ids, |c| c.u8s(), |srcs| {
                            for i in 0..tags.len() { out.extend_from_slice(&srcs[tags[i] as usize][sa[i]..sz[i]]); }
                        });
                        ColData::u8(out)
                    }
                };
                let col = self.push_col(Slot::Local(d));
                self.push(Node::Leaf { col, kind })
            }
            Node::Prod { n, .. } => {
                let mut out = self.take_u32();
                let mut fids = self.take_u32();
                for f in 0..n {
                    fids.clear();
                    for &s in ids {
                        let Node::Prod { start, .. } = self.nodes[s as usize] else { panic!("gather: shape mismatch") };
                        fids.push(self.kids[(start + f) as usize]);
                    }
                    let g = self.gather_spans(&fids, tags, sa, sz);
                    out.push(g);
                }
                let start = self.kids.len() as u32;
                self.kids.extend_from_slice(&out);
                self.give_u32(fids);
                self.give_u32(out);
                self.push(Node::Prod { rows, start, n })
            }
            Node::List { .. } => {
                let mut eids = self.take_u32();
                let mut stride: Option<usize> = None;
                let mut uniform = true;
                for &s in ids {
                    let Node::List { rows: srows, bounds, elems } = self.nodes[s as usize] else { panic!("gather: shape mismatch") };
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
                let (mut ea, mut ez) = (self.take_usize(), self.take_usize());
                let mut ends = self.take_i64();
                ends.reserve(rows);
                {
                    // Each source's bounds, read once: a stride, or its row ends.
                    let view = |s: u32| -> (usize, &[i64]) {
                        match self.nodes[s as usize] {
                            Node::List { bounds: Bounds::Stride { k }, .. } => (k, &[][..]),
                            Node::List { bounds: Bounds::Ends { col }, .. } => (0, self.col(col).i64s()),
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
                        let (k, e) = views[tags[i] as usize];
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
                self.give_u32(eids);
                self.give_usize(ea);
                self.give_usize(ez);
                let bounds = match (uniform, stride) {
                    (true, Some(k)) => { self.give_col(ColData::i64(ends)); Bounds::Stride { k } }
                    (true, None) => { self.give_col(ColData::i64(ends)); Bounds::Stride { k: 0 } }
                    _ => Bounds::Ends { col: self.push_col(Slot::Local(ColData::i64(ends))) },
                };
                self.push(Node::List { rows, bounds, elems })
            }
            Node::Sum { .. } => {
                // A sum routes rows one at a time: expand the spans into rows.
                let (mut rt, mut ro) = (self.take_u32(), self.take_usize());
                for i in 0..tags.len() {
                    rt.extend(std::iter::repeat_n(tags[i], sz[i] - sa[i]));
                    ro.extend(sa[i]..sz[i]);
                }
                let out = self.gather_nodes(ids, &rt, &ro);
                self.give_u32(rt);
                self.give_usize(ro);
                out
            }
        }
    }

    /// Call `f` with the leaves of `ids` as slices: on the stack for up to 16 sources.
    fn with_leaves<'s, T: 's>(&'s self, ids: &[u32], get: impl Fn(ColRef<'s>) -> &'s [T], f: impl FnOnce(&[&'s [T]])) {
        let slice = |id: u32| -> &'s [T] {
            match self.nodes[id as usize] {
                Node::Leaf { col, .. } => if col == NONE { &[] } else { get(self.col(col)) },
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

    /// Row `o` of list header `n`, as an element range.
    fn span(&self, n: u32, o: usize) -> (usize, usize) {
        let Node::List { bounds, .. } = self.nodes[n as usize] else { panic!("gather: shape mismatch") };
        match bounds {
            Bounds::Stride { k } => (o * k, (o + 1) * k),
            Bounds::Ends { col } => {
                let ends = self.col(col).i64s();
                (if o == 0 { 0 } else { ends[o - 1] as usize }, ends[o] as usize)
            }
        }
    }

    /// Row `o` of sum header `n`: its lane and its offset in that lane.
    fn lane_at(&self, n: u32, o: usize) -> (u32, usize) {
        let Node::Sum { tags, .. } = self.nodes[n as usize] else { panic!("gather: shape mismatch") };
        match tags {
            Tags::Const { tag } => (tag, o),
            Tags::Column { tags, offs } => (self.col(tags).u8s()[o] as u32, self.col(offs).i64s()[o] as usize),
        }
    }

    // ---- leaving and entering ----------------------------------------------------------------

    /// The value as a [`Term`], consuming the handle: its reachable headers renumbered, children
    /// before parents, and its columns as `Arc`s. A local column gets its `Arc` here, the only
    /// place one is made. Shared headers are copied once.
    pub fn extract(&mut self, v: V) -> Term {
        let mut term = Term { nodes: Vec::new(), kids: Vec::new(), cols: Vec::new(), root: 0 };
        let mut memo: std::collections::HashMap<u32, u32> = std::collections::HashMap::new();
        term.root = self.extract_node(v.0, &mut term, &mut memo);
        self.release(v);
        term
    }

    fn extract_col(&mut self, c: u32, term: &mut Term) -> u32 {
        if c == NONE { return NONE; }
        let arc = match std::mem::replace(&mut self.cols[c as usize], Slot::Dead) {
            Slot::Local(d) => Arc::new(d),
            Slot::Shared(a) => a,
            // A borrowed lane cannot outlive the arena: its elements are copied, once.
            Slot::Borrowed(Lane::I64(s)) => Arc::new(ColData::i64(s.to_vec())),
            Slot::Borrowed(Lane::U8(s)) => Arc::new(ColData::u8(s.to_vec())),
            Slot::Dead => panic!("extract of a released column"),
        };
        term.cols.push(arc.clone());
        self.cols[c as usize] = Slot::Shared(arc);
        (term.cols.len() - 1) as u32
    }

    fn extract_node(&mut self, n: u32, term: &mut Term, memo: &mut std::collections::HashMap<u32, u32>) -> u32 {
        if let Some(&m) = memo.get(&n) { return m; }
        let node = match self.nodes[n as usize] {
            Node::Unit { rows } => Node::Unit { rows },
            Node::Leaf { col, kind } => Node::Leaf { col: self.extract_col(col, term), kind },
            Node::Prod { rows, start, n: k } => {
                let mut tmp = self.take_u32();
                for i in 0..k { let c = self.kids[(start + i) as usize]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len() as u32;
                term.kids.extend_from_slice(&tmp);
                self.give_u32(tmp);
                Node::Prod { rows, start: s, n: k }
            }
            Node::List { rows, bounds, elems } => {
                let bounds = match bounds { Bounds::Ends { col } => Bounds::Ends { col: self.extract_col(col, term) }, b => b };
                let elems = self.extract_node(elems, term, memo);
                Node::List { rows, bounds, elems }
            }
            Node::Sum { rows, tags, start, n: k } => {
                let tags = match tags {
                    Tags::Column { tags, offs } => Tags::Column { tags: self.extract_col(tags, term), offs: self.extract_col(offs, term) },
                    t => t,
                };
                let mut tmp = self.take_u32();
                for i in 0..k { let c = self.kids[(start + i) as usize]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len() as u32;
                term.kids.extend_from_slice(&tmp);
                self.give_u32(tmp);
                Node::Sum { rows, tags, start: s, n: k }
            }
        };
        term.nodes.push(node);
        let m = (term.nodes.len() - 1) as u32;
        memo.insert(n, m);
        m
    }

    /// Bring a term in by reference: its headers are appended (renumbered), its columns cloned
    /// as `Arc`s. No allocation in a warm arena beyond the `Arc` increments.
    pub fn import(&mut self, t: &Term) -> V {
        self.import_with(t, |c| c.clone())
    }

    /// Bring a term in by value: its columns move in, so a column the term held alone stays
    /// writable in place.
    pub fn import_owned(&mut self, t: Term) -> V {
        let ncols = t.cols.len();
        let mut cols = t.cols.into_iter();
        let t = Term { nodes: t.nodes, kids: t.kids, cols: Vec::new(), root: t.root };
        self.import_inner(&t, ncols, |_| cols.next().expect("a term's columns, in order"))
    }

    fn import_with(&mut self, t: &Term, col: impl Fn(&Col) -> Col) -> V {
        self.import_inner(t, t.cols.len(), |i| col(&t.cols[i]))
    }

    fn import_inner(&mut self, t: &Term, ncols: usize, mut col: impl FnMut(usize) -> Col) -> V {
        let (nbase, kbase, cbase) = (self.nodes.len() as u32, self.kids.len() as u32, self.cols.len() as u32);
        for i in 0..ncols { let c = col(i); self.cols.push(Slot::Shared(c)); }
        let cmap = |c: u32| if c == NONE { NONE } else { c + cbase };
        self.kids.extend(t.kids.iter().map(|k| k + nbase));
        for node in &t.nodes {
            let n = match *node {
                Node::Unit { rows } => Node::Unit { rows },
                Node::Leaf { col, kind } => Node::Leaf { col: cmap(col), kind },
                Node::Prod { rows, start, n } => Node::Prod { rows, start: start + kbase, n },
                Node::List { rows, bounds, elems } => Node::List {
                    rows,
                    bounds: match bounds { Bounds::Ends { col } => Bounds::Ends { col: cmap(col) }, b => b },
                    elems: elems + nbase,
                },
                Node::Sum { rows, tags, start, n } => Node::Sum {
                    rows,
                    tags: match tags { Tags::Column { tags, offs } => Tags::Column { tags: cmap(tags), offs: cmap(offs) }, t => t },
                    start: start + kbase,
                    n,
                },
            };
            self.nodes.push(n);
            self.refs.push(0);
        }
        // Counts: one per parent slot, one for the handle returned.
        for k in &t.kids { self.refs[(k + nbase) as usize] += 1; }
        for node in &t.nodes { if let Node::List { elems, .. } = node { self.refs[(elems + nbase) as usize] += 1; } }
        self.refs[(t.root + nbase) as usize] += 1;
        V(t.root + nbase)
    }

    /// Release everything. Handles from before are invalid after. Capacity and pools are kept.
    pub fn reset(&mut self) {
        let cols = std::mem::take(&mut self.cols);
        let mut cols = cols;
        for s in cols.drain(..) { if let Slot::Local(d) = s { self.give_col(d); } }
        self.cols = cols;
        self.nodes.clear();
        self.refs.clear();
        self.kids.clear();
    }

    // ---- inspection, for tests -----------------------------------------------------------------

    /// Row `i` of `v`, as text.
    pub fn show_row(&self, v: &V, i: usize) -> String {
        let mut s = String::new();
        self.show_node(v.0, i, &mut s);
        s
    }
    fn show_node(&self, n: u32, i: usize, s: &mut String) {
        use std::fmt::Write;
        match self.nodes[n as usize] {
            Node::Unit { .. } => s.push_str("()"),
            Node::Leaf { col, kind } => match kind {
                Kind::I64 => write!(s, "{}", self.col(col).i64s()[i]).unwrap(),
                Kind::U8 => write!(s, "b{}", self.col(col).u8s()[i]).unwrap(),
            },
            Node::Prod { start, n: k, .. } => {
                s.push('(');
                for (j, &c) in self.kids_of(start, k).iter().enumerate() { if j > 0 { s.push_str(", ") } self.show_node(c, i, s); }
                s.push(')');
            }
            Node::List { elems, .. } => {
                let (a, z) = self.span(n, i);
                s.push('[');
                for (j, e) in (a..z).enumerate() { if j > 0 { s.push_str(", ") } self.show_node(elems, e, s); }
                s.push(']');
            }
            Node::Sum { start, .. } => {
                let (l, w) = self.lane_at(n, i);
                write!(s, "#{l} ").unwrap();
                self.show_node(self.kids[(start + l) as usize], w, s);
            }
        }
    }
}

/// The shapes the spike needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Shape {
    Unit,
    Int,
    Byte,
    Prod(Vec<Shape>),
    Sum(Vec<Shape>),
    List(Box<Shape>),
}

impl Shape {
    /// The number of headers a value of this shape has.
    pub fn headers(&self) -> usize {
        match self {
            Shape::Prod(v) | Shape::Sum(v) => 1 + v.iter().map(Shape::headers).sum::<usize>(),
            Shape::List(s) => 1 + s.headers(),
            _ => 1,
        }
    }
}
