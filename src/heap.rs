//! The flat header: an append-only arena of value headers.
//!
//! Three vectors hold everything:
//! - `hdrs`: one [`Header`] per node: its row count, its reference count, and its [`NodeKind`].
//! - `kids`: the children of products and sums, as contiguous ranges of indices into `hdrs`.
//! - `cols`: the columns (leaf data, list row ends, sum tags and offsets), one [`Slot`] each.
//!
//! A value is a handle `V`, the index of its root header. Only columns that arrive as `Arc`s, or
//! leave through [`Heap::extract`], are behind an `Arc`; columns borrowed from an input buffer
//! ([`Lane`]) live as long as the arena's lifetime `'a` allows, and `extract` copies the ones it
//! reaches into owned storage.
//!
//! Sharing inside the arena is counted per header (`refs`): handles and parent slots both count.
//! `share` is an increment, `release` a decrement that releases children when a count reaches zero,
//! dropping their columns. Headers are not reclaimed until [`Heap::reset`], so a warm arena
//! allocates nothing to build headers; gather allocates its output columns and scratch.
//!
//! A leaf may be written in place when its header's count is one (no other handle or parent reaches
//! it) and its column is local, borrowed from an input, or shared with an `Arc` that `get_mut`
//! finds unique. This is the same rule corgi applies today with `Arc::get_mut` on leaves, moved to
//! the header counts.

use crate::by_kind;
use crate::col::{Col, ColData, ColRef, Elem, Kind, Lane};
use std::sync::Arc;

/// A column index meaning "no column": an empty leaf, which needs no buffer.
pub const NONE: usize = usize::MAX;

/// A gather position that names no row: a miss. Any position past a source's rows is one, and
/// reads as the default: zero for a leaf, the empty list, lane 0's default for a sum. Misses
/// survive routes and their composition. Stored in a positions column as -1.
pub const MISS: usize = usize::MAX;

/// How a list's rows partition its elements.
#[derive(Clone, Copy, Debug)]
pub enum Bounds {
    /// Row `i` is elements `i*k .. (i+1)*k`.
    Stride { k: usize },
    /// Row `i` ends at element `ends[i]`, an `i64` column.
    Ends { col: usize },
}

/// How a sum's rows are assigned to its lanes.
#[derive(Clone, Copy, Debug)]
pub enum Tags {
    /// Every row is in lane `tag`, at its own row number.
    Const { tag: usize },
    /// Row `i` is in lane `tags[i]` (a `u8` column) at offset `offs[i]` (an `i64` column).
    Column { tags: usize, offs: usize },
}

/// One node: its row count, how many things point at it, and what kind of node it is.
#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub rows: usize,
    /// Handles and parent slots that point at this node. In a [`Term`], parent slots only.
    pub refs: usize,
    pub kind: NodeKind,
}

/// What a node is. Every field is an index; a node owns nothing.
#[derive(Clone, Copy, Debug)]
pub enum NodeKind {
    /// `col` is an index into `cols`, or [`NONE`] for an empty leaf.
    Leaf { col: usize, kind: Kind },
    /// Children `kids[start .. start + n]`, indices into `hdrs`. `n = 0` is the unit column.
    Prod { start: usize, n: usize },
    /// `elems` is an index into `hdrs`.
    List { bounds: Bounds, elems: usize },
    /// Lanes `kids[start .. start + n]`, indices into `hdrs`.
    Sum { tags: Tags, start: usize, n: usize },
    /// A route: row `i` is row `positions[i]` of `base`. Both are indices into `hdrs`: `base` is
    /// a product, list or sum (never a leaf, never another route), and `positions` is an `i64`
    /// leaf, which routes into different fields of one product share. The route holds a
    /// reference to each. Most ops see it resolved into a plain node ([`Heap::flat`]); a few,
    /// such as [`Heap::field`], look through it with [`Heap::peek`].
    Select { base: usize, positions: usize },
}

/// A column slot.
pub(crate) enum Slot<'a> {
    /// Made in this arena: no `Arc` until it leaves.
    Local(ColData),
    /// Arrived from outside, or left through `extract`.
    Shared(Col),
    /// A range of an input buffer, writable while the arena holds it.
    Borrowed(Lane<'a>),
    /// Released; its buffer, if it owned one, was dropped.
    Dead,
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
    pub(crate) fn kind(&self) -> Kind {
        match self { ColIn::Owned(d) => d.kind(), ColIn::Shared(c) => c.kind(), ColIn::Borrowed(l) => l.kind() }
    }
    pub(crate) fn len(&self) -> usize {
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
pub struct V(pub(crate) usize);

impl V {
    pub fn id(&self) -> usize { self.0 }
}

/// A list's bounds as handed to [`Heap::list`].
pub enum BoundsIn<'a> {
    Stride { k: usize, rows: usize },
    Ends(ColIn<'a>),
}

/// A sum's tags as handed to [`Heap::sum`].
pub enum TagsIn {
    Const { tag: usize, rows: usize },
    Column { tags: Vec<u8>, offs: Vec<i64> },
}

/// The arena. `'a` is how long the input buffers it borrows from live.
#[derive(Default)]
pub struct Heap<'a> {
    /// Whether a gather from one source makes a route rather than a copy (on unless turned off,
    /// for comparing the two).
    pub(crate) routes: bool,
    pub(crate) hdrs: Vec<Header>,
    /// Children of products and sums: indices into `hdrs`.
    pub(crate) kids: Vec<usize>,
    pub(crate) cols: Vec<Slot<'a>>,
}

/// A value outside any arena: its reachable headers, renumbered from zero, and its columns.
/// This is the storage form (what a chunk would keep); `Heap::import` brings it back in.
#[derive(Clone, Debug)]
pub struct Term {
    pub hdrs: Vec<Header>,
    pub kids: Vec<usize>,
    pub cols: Vec<Col>,
    pub root: usize,
}

impl std::fmt::Debug for ColData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Col({:?}, {} rows)", self.kind(), self.len())
    }
}

impl<'a> Heap<'a> {
    pub fn new() -> Self { Heap { routes: true, ..Self::default() } }

    /// An arena whose gathers always copy.
    pub fn without_routes() -> Self { Self::default() }

    // ---- reading ----------------------------------------------------------------------------

    pub fn header(&self, v: &V) -> Header { self.hdrs[v.0] }
    pub fn refs(&self, v: &V) -> usize { self.hdrs[v.0].refs }
    pub fn headers(&self) -> usize { self.hdrs.len() }

    pub fn rows(&self, v: &V) -> usize { self.hdrs[v.0].rows }

    pub fn col(&self, c: usize) -> ColRef<'_> {
        match &self.cols[c] {
            Slot::Local(d) => d.view(),
            Slot::Shared(a) => a.view(),
            Slot::Borrowed(l) => l.view(),
            Slot::Dead => panic!("read of a released column"),
        }
    }

    pub(crate) fn kids_of(&self, start: usize, n: usize) -> &[usize] { &self.kids[start..(start + n)] }

    /// A leaf's elements, empty for an empty leaf.
    pub fn leaf_i64s(&self, v: &V) -> &[i64] {
        match self.hdrs[v.0].kind {
            NodeKind::Leaf { col, .. } => if col == NONE { &[] } else { self.col(col).i64s() },
            n => panic!("not a leaf: {n:?}"),
        }
    }

    // ---- building ---------------------------------------------------------------------------

    pub(crate) fn push(&mut self, rows: usize, kind: NodeKind) -> usize {
        self.hdrs.push(Header { rows, refs: 1, kind });
        self.hdrs.len() - 1
    }

    pub(crate) fn push_col(&mut self, s: Slot<'a>) -> usize {
        self.cols.push(s);
        self.cols.len() - 1
    }

    /// The unit column: a product of no fields, which carries only its row count.
    pub fn unit(&mut self, rows: usize) -> V { V(self.push(rows, NodeKind::Prod { start: 0, n: 0 })) }

    /// A leaf over a column: owned (`ColData`), shared (`Col`), or borrowed from an input (`Lane`).
    pub fn leaf(&mut self, c: impl Into<ColIn<'a>>) -> V {
        let c = c.into();
        let (kind, rows) = (c.kind(), c.len());
        let col = self.push_col(c.into());
        V(self.push(rows, NodeKind::Leaf { col, kind }))
    }

    pub fn empty_leaf(&mut self, kind: Kind) -> V { V(self.push(0, NodeKind::Leaf { col: NONE, kind })) }

    /// A product of `fields`, which move into it. At least one field (a fieldless product is `unit`).
    pub fn prod(&mut self, fields: impl IntoIterator<Item = V>) -> V {
        let start = self.kids.len();
        self.kids.extend(fields.into_iter().map(|f| f.0));
        let n = self.kids.len() - start;
        assert!(n > 0, "a product needs a field");
        let rows = self.hdrs[self.kids[start]].rows;
        V(self.push(rows, NodeKind::Prod { start, n }))
    }

    pub fn list(&mut self, bounds: BoundsIn<'a>, elems: V) -> V {
        let (rows, bounds) = match bounds {
            BoundsIn::Stride { k, rows } => (rows, Bounds::Stride { k }),
            BoundsIn::Ends(d) => (d.len(), Bounds::Ends { col: self.push_col(d.into()) }),
        };
        V(self.push(rows, NodeKind::List { bounds, elems: elems.0 }))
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
        let start = self.kids.len();
        self.kids.extend(lanes.into_iter().map(|l| l.0));
        let n = self.kids.len() - start;
        V(self.push(rows, NodeKind::Sum { tags, start, n }))
    }

    /// A zero-row value of `shape`: headers only, no column, no allocation in a warm arena.
    pub fn empty(&mut self, shape: &Shape) -> V {
        V(self.empty_of(shape))
    }
    pub(crate) fn empty_of(&mut self, shape: &Shape) -> usize {
        match shape {
            Shape::Leaf(kind) => self.push(0, NodeKind::Leaf { col: NONE, kind: *kind }),
            Shape::List(s) => {
                let elems = self.empty_of(s);
                self.push(0, NodeKind::List { bounds: Bounds::Stride { k: 0 }, elems })
            }
            Shape::Prod(ss) | Shape::Sum(ss) => {
                let mut tmp = Vec::new();
                for s in ss { let k = self.empty_of(s); tmp.push(k); }
                let start = self.kids.len();
                self.kids.extend_from_slice(&tmp);
                let n = tmp.len();
                match shape {
                    Shape::Prod(_) => self.push(0, NodeKind::Prod { start, n }),
                    _ => self.push(0, NodeKind::Sum { tags: Tags::Const { tag: 0 }, start, n }),
                }
            }
        }
    }

    // ---- sharing ----------------------------------------------------------------------------

    /// Another handle to the same value: one increment, no allocation.
    pub fn share(&mut self, v: &V) -> V {
        self.hdrs[v.0].refs += 1;
        V(v.0)
    }

    /// Give up a handle. Headers whose count reaches zero release their children and columns.
    pub fn release(&mut self, v: V) { self.release_node(v.0) }

    /// One decrement; at zero, release the node's columns and children. Recursion is as deep as
    /// the value's type, so it needs no stack of its own.
    pub(crate) fn release_node(&mut self, n: usize) {
        let r = &mut self.hdrs[n].refs;
        *r -= 1;
        if *r > 0 { return; }
        match self.hdrs[n].kind {
            NodeKind::Leaf { col, .. } => self.release_col(col),
            NodeKind::Prod { start, n } => for i in start..start + n { self.release_node(self.kids[i]) },
            NodeKind::List { bounds, elems } => {
                if let Bounds::Ends { col } = bounds { self.release_col(col); }
                self.release_node(elems);
            }
            NodeKind::Sum { tags, start, n } => {
                if let Tags::Column { tags, offs } = tags { self.release_col(tags); self.release_col(offs); }
                for i in start..start + n { self.release_node(self.kids[i]) }
            }
            NodeKind::Select { base, positions } => { self.release_node(base); self.release_node(positions); }
        }
    }

    // ---- routes -----------------------------------------------------------------------------

    /// The route `v` is, if it is one: its base and its positions, both indices into `hdrs`.
    /// For ops that can work through a route rather than have it resolved.
    pub fn peek(&self, v: &V) -> Option<(usize, usize)> {
        match self.hdrs[v.0].kind { NodeKind::Select { base, positions } => Some((base, positions)), _ => None }
    }

    /// `v` as a route over itself (every row, in order): `ref`, a no-op on the value. A leaf
    /// stays as it is, since leaves are never routed.
    pub fn route_all(&mut self, v: V) -> V {
        if matches!(self.hdrs[v.0].kind, NodeKind::Leaf { .. } | NodeKind::Select { .. }) { return v; }
        let rows = self.hdrs[v.0].rows;
        let positions = self.push_leaf_i64((0..rows as i64).collect());
        let out = self.route(v.0, positions);
        self.release_node(positions);
        self.release(v);
        V(out)
    }

    /// Make `v` a plain node, resolving a route into a copy of the rows it names. The copy
    /// replaces the route's header in place, so every holder of `v` sees it and later reads
    /// do not resolve again. Ops that do not look through routes call this first.
    pub fn flat(&mut self, v: &V) { self.flat_node(v.0) }

    pub(crate) fn flat_node(&mut self, n: usize) {
        let NodeKind::Select { base, positions } = self.hdrs[n].kind else { return };
        let offs = self.positions_of(positions);
        let m = self.gather_nodes(&[base], &vec![0; offs.len()], &offs);
        // The copy's header moves into the route's slot; its own slot is left unreachable.
        self.hdrs[n].kind = self.hdrs[m].kind;
        self.hdrs[m] = Header { rows: 0, refs: 0, kind: NodeKind::Prod { start: 0, n: 0 } };
        self.release_node(base);
        self.release_node(positions);
    }

    pub(crate) fn push_leaf_i64(&mut self, xs: Vec<i64>) -> usize {
        let rows = xs.len();
        let col = self.push_col(Slot::Local(ColData::i64(xs)));
        self.push(rows, NodeKind::Leaf { col, kind: Kind::I64 })
    }

    pub(crate) fn positions_of(&self, positions: usize) -> Vec<usize> {
        let NodeKind::Leaf { col, .. } = self.hdrs[positions].kind else { unreachable!("positions are a leaf") };
        if col == NONE { Vec::new() } else { self.col(col).i64s().iter().map(|&p| p as usize).collect() }
    }

    /// Rows `positions` of node `base`, as a new node (count 1): a route, or for a leaf a copy.
    /// A route of a route composes, so routes never chain. `positions` is an `i64` leaf; the
    /// new route takes its own reference to it, and to `base`.
    pub(crate) fn route(&mut self, base: usize, positions: usize) -> usize {
        let rows = self.hdrs[positions].rows;
        match self.hdrs[base].kind {
            NodeKind::Leaf { .. } => {
                let offs = self.positions_of(positions);
                self.gather_nodes(&[base], &vec![0; rows], &offs)
            }
            NodeKind::Select { base: b, positions: inner } => {
                // The composed positions: the inner route's positions, read at these. A miss in
                // either stays a miss.
                let (outer, inner_at) = (self.positions_of(positions), self.positions_of(inner));
                let at: Vec<i64> = outer.iter().map(|&p| inner_at.get(p).map_or(-1, |&q| q as i64)).collect();
                let composed = self.push_leaf_i64(at);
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

    pub(crate) fn release_col(&mut self, c: usize) {
        if c == NONE { return; }
        self.cols[c] = Slot::Dead;
    }

    /// Field `i` of a product, consuming the product's handle. If the handle was the only
    /// reference, the field's count is unchanged and it stays writable.
    pub fn field(&mut self, v: V, i: usize) -> V {
        // Through a route: the field, routed by the same positions, which the two routes share.
        if let Some((base, positions)) = self.peek(&v) {
            let NodeKind::Prod { start, n } = self.hdrs[base].kind else { panic!("field of a non-product") };
            assert!(i < n);
            let out = self.route(self.kids[start + i], positions);
            self.release(v);
            return V(out);
        }
        let NodeKind::Prod { start, n, .. } = self.hdrs[v.0].kind else { panic!("field of a non-product") };
        assert!(i < n);
        let k = self.kids[start + i];
        self.hdrs[k].refs += 1;
        self.release(v);
        V(k)
    }

    /// Field `i` of a product, leaving the product's handle in place (a new handle to the field).
    pub fn field_of(&mut self, v: &V, i: usize) -> V {
        let w = self.share(v);
        self.field(w, i)
    }

    /// One row of a constant.
    pub fn constant(&mut self, c: &crate::eval::Const) -> V {
        use crate::eval::Const;
        match c {
            Const::Int(x) => self.leaf(ColData::i64(vec![*x])),
            Const::Float(x) => self.leaf(ColData::f64(vec![*x])),
            Const::Tuple(fs) if fs.is_empty() => self.unit(1),
            Const::Tuple(fs) => { let fs: Vec<V> = fs.iter().map(|f| self.constant(f)).collect(); self.prod(fs) }
            Const::List(es) => {
                let elems = if es.is_empty() {
                    self.leaf(ColData::i64(Vec::new()))
                } else if es.iter().all(|e| matches!(e, Const::Int(_))) {
                    self.leaf(ColData::i64(es.iter().map(|e| if let Const::Int(x) = e { *x } else { 0 }).collect()))
                } else {
                    let parts: Vec<V> = es.iter().map(|e| self.constant(e)).collect();
                    let refs: Vec<&V> = parts.iter().collect();
                    let tags: Vec<usize> = (0..parts.len()).collect();
                    let out = self.gather_copy(&refs, &tags, &vec![0; parts.len()]);
                    for p in parts { self.release(p); }
                    out
                };
                self.list(BoundsIn::Ends(ColData::i64(vec![es.len() as i64]).into()), elems)
            }
        }
    }

    /// A list's elements, consuming the list's handle.
    pub fn elems(&mut self, v: V) -> V {
        self.flat(&v);
        let NodeKind::List { elems, .. } = self.hdrs[v.0].kind else { panic!("elems of a non-list") };
        self.hdrs[elems].refs += 1;
        self.release(v);
        V(elems)
    }

    /// A leaf's `i64` elements, writable, if no one else can see them: the handle is the only
    /// reference to its header, and the column is local, borrowed, or uniquely held.
    pub fn leaf_i64s_mut(&mut self, v: &V) -> Option<&mut [i64]> {
        if self.hdrs[v.0].refs != 1 { return None; }
        let NodeKind::Leaf { col, kind: Kind::I64 } = self.hdrs[v.0].kind else { return None };
        if col == NONE { return None; }
        match &mut self.cols[col] {
            Slot::Local(d) => Some(d.i64s_mut()),
            Slot::Shared(a) => Arc::get_mut(a).map(|d| d.i64s_mut()),
            Slot::Borrowed(l) => i64::of_lane_mut(l),
            Slot::Dead => None,
        }
    }

    /// `v + k` on an `i64` leaf: in place when [`Heap::leaf_i64s_mut`] allows, else into a new
    /// column. Returns whether it wrote in place, for tests and the probe.
    pub fn add_scalar(&mut self, v: V, k: i64) -> (V, bool) {
        if let Some(xs) = self.leaf_i64s_mut(&v) {
            for x in xs.iter_mut() { *x += k; }
            return (v, true);
        }
        let mut out = Vec::new();
        out.extend(self.leaf_i64s(&v).iter().map(|x| x + k));
        self.release(v);
        (self.leaf(ColData::i64(out)), false)
    }

    // ---- kernels for the evaluator -----------------------------------------------------------

    /// A pair's two fields, consuming the pair's handle. Each field keeps the pair's uniqueness.
    pub fn unpair(&mut self, v: V) -> (V, V) {
        if let Some((base, positions)) = self.peek(&v) {
            let NodeKind::Prod { start, n: 2 } = self.hdrs[base].kind else { panic!("unpair of a non-pair") };
            let a = self.route(self.kids[start], positions);
            let b = self.route(self.kids[start + 1], positions);
            self.release(v);
            return (V(a), V(b));
        }
        let NodeKind::Prod { start, n: 2 } = self.hdrs[v.0].kind else { panic!("unpair of a non-pair") };
        let (a, b) = (self.kids[start], self.kids[start + 1]);
        self.hdrs[a].refs += 1;
        self.hdrs[b].refs += 1;
        self.release(v);
        (V(a), V(b))
    }

    /// `f(x)` for each element of an `i64` leaf: in place when the leaf is unique, else into a
    /// new column.
    pub fn map_i64(&mut self, v: V, f: impl Fn(i64) -> i64) -> V {
        if let Some(xs) = self.leaf_i64s_mut(&v) {
            for x in xs.iter_mut() { *x = f(*x); }
            return v;
        }
        let out: Vec<i64> = self.leaf_i64s(&v).iter().map(|&x| f(x)).collect();
        self.release(v);
        self.leaf(ColData::i64(out))
    }

    /// `f(x, y)` element by element over two `i64` leaves of one length: into `x` in place when
    /// it is unique and not the same column as `y`, else into a new column.
    pub fn zip_i64(&mut self, x: V, y: V, f: impl Fn(i64, i64) -> i64) -> V {
        let (cx, cy) = (self.leaf_col(&x), self.leaf_col(&y));
        if cx != NONE && cx != cy && self.leaf_i64s_mut(&x).is_some() {
            // Lift x's slot out of the vector, so y's column can be read while x's is written.
            let mut slot = std::mem::replace(&mut self.cols[cx], Slot::Dead);
            {
                let ys = self.leaf_i64s(&y);
                let xs: &mut [i64] = match &mut slot {
                    Slot::Local(d) => d.i64s_mut(),
                    Slot::Shared(a) => Arc::get_mut(a).expect("checked unique").i64s_mut(),
                    Slot::Borrowed(Lane::I64(s)) => s,
                    _ => unreachable!("checked writable"),
                };
                for (a, &b) in xs.iter_mut().zip(ys) { *a = f(*a, b); }
            }
            self.cols[cx] = slot;
            self.release(y);
            return x;
        }
        let out: Vec<i64> = self.leaf_i64s(&x).iter().zip(self.leaf_i64s(&y)).map(|(&a, &b)| f(a, b)).collect();
        self.release(x);
        self.release(y);
        self.leaf(ColData::i64(out))
    }

    pub(crate) fn leaf_col(&self, v: &V) -> usize {
        match self.hdrs[v.0].kind { NodeKind::Leaf { col, .. } => col, k => panic!("not a leaf: {k:?}") }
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

    /// Each list row's sum, for a list of `i64`, as an `i64` leaf, consuming the list.
    pub fn fold_add(&mut self, v: V) -> V {
        self.flat(&v);
        let NodeKind::List { bounds, elems } = self.hdrs[v.0].kind else { panic!("fold_add of a non-list") };
        let rows = self.hdrs[v.0].rows;
        let xs = match self.hdrs[elems].kind {
            NodeKind::Leaf { col, kind: Kind::I64 } => if col == NONE { &[][..] } else { self.col(col).i64s() },
            k => panic!("fold_add of a list of {k:?}"),
        };
        let out: Vec<i64> = match bounds {
            Bounds::Stride { k } if k > 0 => xs.chunks_exact(k).map(|c| c.iter().sum()).collect(),
            Bounds::Stride { .. } => vec![0; rows],
            Bounds::Ends { col } => {
                let e = self.col(col).i64s();
                let mut lo = 0;
                e.iter().map(|&hi| { let s = xs[lo..hi as usize].iter().sum(); lo = hi as usize; s }).collect()
            }
        };
        self.release(v);
        self.leaf(ColData::i64(out))
    }

    /// A list with `f` applied to its elements, consuming the list. `f` runs once, on the whole
    /// element column. A unique list is rewritten in place (its bounds stay where they are); a
    /// shared one gets a new header, with its row ends copied.
    pub fn map_elems(&mut self, v: V, f: impl FnOnce(&mut Self, V) -> V) -> V {
        self.flat(&v);
        let NodeKind::List { bounds, elems } = self.hdrs[v.0].kind else { panic!("map_elems of a non-list") };
        let rows = self.hdrs[v.0].rows;
        if self.hdrs[v.0].refs == 1 {
            // The list's slot hands its count to the elements' handle, and takes the result's.
            let out = f(self, V(elems));
            self.hdrs[v.0].kind = NodeKind::List { bounds, elems: out.0 };
            return v;
        }
        let bounds = match bounds {
            Bounds::Stride { k } => BoundsIn::Stride { k, rows },
            Bounds::Ends { col } => BoundsIn::Ends(ColData::i64(self.col(col).i64s().to_vec()).into()),
        };
        self.hdrs[elems].refs += 1;
        let out = f(self, V(elems));
        let w = self.list(bounds, out);
        self.release(v);
        w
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

    /// A left fold of each list row, vectorized across rows as corgi's `Fold` is: round `t` runs
    /// `body` once on `(state, element t)` for every row that has an element `t`. Rows run longest
    /// first, so the running rows are always a prefix; the rows that finish after a round are cut
    /// from its end. `seed` gives each row's starting state; a row with no elements keeps it.
    pub fn fold_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> V) -> V {
        self.fold_core(seed, list, false, body).0
    }

    /// The fold that also emits: the body maps `(state, element)` to `(state, output)`, and the
    /// result is each row's final state and the list of its outputs (corgi's `FoldScan`).
    pub fn fold_scan_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> V) -> V {
        let (state, outs) = self.fold_core(seed, list, true, body);
        let outs = outs.expect("a scan emits its outputs");
        self.prod([state, outs])
    }

    pub(crate) fn fold_core(&mut self, seed: V, list: V, emit: bool, mut body: impl FnMut(&mut Self, V) -> V) -> (V, Option<V>) {
        self.flat(&list);
        let NodeKind::List { bounds, elems } = self.hdrs[list.0].kind else { panic!("fold of a non-list") };
        let rows = self.hdrs[list.0].rows;
        let (mut starts, mut lens) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
        match bounds {
            Bounds::Stride { k } => for r in 0..rows { starts.push(r * k); lens.push(k); },
            Bounds::Ends { col } => {
                let mut lo = 0;
                for &e in self.col(col).i64s() { starts.push(lo); lens.push(e as usize - lo); lo = e as usize; }
            }
        }
        // Rank: longest first, ties in row order.
        let in_order = lens.windows(2).all(|w| w[0] >= w[1]);
        let order: Vec<usize> = if in_order { (0..rows).collect() } else {
            let mut o: Vec<usize> = (0..rows).collect();
            o.sort_by_key(|&r| std::cmp::Reverse(lens[r]));
            o
        };
        let lens: Vec<usize> = order.iter().map(|&r| lens[r]).collect();
        let mut running = lens.partition_point(|&l| l > 0);
        let list_ends: Vec<usize> = { let mut a = 0; lens_in_row_order(&starts, &order, &lens, rows).into_iter().map(|l| { a += l; a }).collect() };
        // No row has an element: every row keeps its seed. A scan's outputs are empty lists, of
        // the shape the body gives on zero rows.
        if running == 0 {
            let outs = emit.then(|| {
                let s0 = self.gather_copy(&[&seed], &[], &[]);
                let e0 = { let e = V(elems); self.hdrs[elems].refs += 1; let g = self.gather_copy(&[&e], &[], &[]); self.release(e); g };
                let p = self.prod([s0, e0]);
                let out = body(self, p);
                let (s, r) = self.unpair(out);
                self.release(s);
                self.list_with(list_ends.clone(), r)
            });
            self.release(list);
            return (seed, outs);
        }
        let mut next: Vec<usize> = order[..running].iter().map(|&r| starts[r]).collect();
        let zeros = vec![0usize; running];
        let elems = { self.hdrs[elems].refs += 1; V(elems) };
        // The running rows' states, by rank. The seed is kept if some row never runs.
        let all_run = in_order && running == rows;
        let (mut state, seed) = if all_run { (Some(seed), None) } else {
            let s = self.gather_copy(&[&seed], &zeros, &order[..running]);
            (Some(s), Some(seed))
        };
        let mut done: Vec<(usize, V)> = Vec::new();
        let mut chunks: Vec<V> = Vec::new();
        let mut t = 0;
        while running > 0 {
            let x = self.gather(&[&elems], &zeros[..running], &next);
            let pair = self.prod([state.take().expect("a running state"), x]);
            let mut after = body(self, pair);
            if emit {
                let (s, r) = self.unpair(after);
                chunks.push(r);
                after = s;
            }
            let alive = lens[..running].partition_point(|&l| l > t + 1);
            if alive == running {
                state = Some(after);
            } else {
                let tail = if alive == 0 { after } else {
                    let ranks: Vec<usize> = (alive..running).collect();
                    let tail = self.gather_copy(&[&after], &zeros[..ranks.len()], &ranks);
                    state = Some(self.prefix(after, alive));
                    tail
                };
                done.push((alive, tail));
                running = alive;
                next.truncate(alive);
            }
            for p in &mut next { *p += 1; }
            t += 1;
        }
        debug_assert!(state.is_none(), "every running row finished");
        self.release(elems);
        self.release(list);
        // Each row's final state, in row order: source 0 is the seed, source 1 + i is piece i.
        // A scan's outputs in list order: row r's t-th output is row rank(r) of round t's.
        let outs = emit.then(|| {
            let mut rank = vec![0; rows];
            for (q, &r) in order.iter().enumerate() { rank[r] = q; }
            let (mut tags, mut offs) = (Vec::new(), Vec::new());
            for r in 0..rows {
                let len = list_ends[r] - if r == 0 { 0 } else { list_ends[r - 1] };
                tags.extend(0..len);
                offs.extend(std::iter::repeat_n(rank[r], len));
            }
            let refs: Vec<&V> = chunks.iter().collect();
            let g = self.gather_copy(&refs, &tags, &offs);
            self.list_with(list_ends.clone(), g)
        });
        for c in chunks { self.release(c); }
        if all_run && done.len() == 1 {
            return (done.pop().unwrap().1, outs);
        }
        let (mut tags, mut offs): (Vec<usize>, Vec<usize>) = (vec![0; rows], (0..rows).collect());
        for (i, (first, piece)) in done.iter().enumerate() {
            for k in 0..self.hdrs[piece.0].rows {
                let r = order[first + k];
                tags[r] = 1 + i;
                offs[r] = k;
            }
        }
        // With no seed kept, no row reads source 0; the first piece holds its place.
        let mut srcs: Vec<&V> = vec![seed.as_ref().unwrap_or(&done[0].1)];
        srcs.extend(done.iter().map(|(_, p)| p));
        let out = self.gather(&srcs, &tags, &offs);
        if let Some(seed) = seed { self.release(seed); }
        for (_, p) in done { self.release(p); }
        (out, outs)
    }

    // ---- gather -----------------------------------------------------------------------------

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

    /// Row `o` of list header `n`, as an element range.
    pub(crate) fn span(&self, n: usize, o: usize) -> (usize, usize) {
        let NodeKind::List { bounds, .. } = self.hdrs[n].kind else { panic!("gather: shape mismatch") };
        match bounds {
            Bounds::Stride { k } => (o * k, (o + 1) * k),
            Bounds::Ends { col } => {
                let ends = self.col(col).i64s();
                (if o == 0 { 0 } else { ends[o - 1] as usize }, ends[o] as usize)
            }
        }
    }

    /// Row `o` of sum header `n`: its lane and its offset in that lane.
    pub(crate) fn lane_at(&self, n: usize, o: usize) -> (usize, usize) {
        let NodeKind::Sum { tags, .. } = self.hdrs[n].kind else { panic!("gather: shape mismatch") };
        // A miss is lane 0, missed again there, so it reads as that lane's default.
        if o >= self.hdrs[n].rows { return (0, MISS); }
        match tags {
            Tags::Const { tag } => (tag, o),
            Tags::Column { tags, offs } => (self.col(tags).u8s()[o] as usize, self.col(offs).i64s()[o] as usize),
        }
    }

    // ---- leaving and entering ----------------------------------------------------------------

    /// The value as a [`Term`], consuming the handle: its reachable headers renumbered, children
    /// before parents, and its columns as `Arc`s. A local column gets its `Arc` here, the only
    /// place one is made. Shared headers are copied once.
    pub fn extract(&mut self, v: V) -> Term {
        let mut term = Term { hdrs: Vec::new(), kids: Vec::new(), cols: Vec::new(), root: 0 };
        let mut memo: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();
        term.root = self.extract_node(v.0, &mut term, &mut memo);
        // A term's counts are its parent slots: children of products and sums, and list elements.
        for i in 0..term.kids.len() { let k = term.kids[i]; term.hdrs[k].refs += 1; }
        for i in 0..term.hdrs.len() {
            if let NodeKind::List { elems, .. } = term.hdrs[i].kind { term.hdrs[elems].refs += 1; }
        }
        self.release(v);
        term
    }

    pub(crate) fn extract_col(&mut self, c: usize, term: &mut Term) -> usize {
        if c == NONE { return NONE; }
        let arc = match std::mem::replace(&mut self.cols[c], Slot::Dead) {
            Slot::Local(d) => Arc::new(d),
            Slot::Shared(a) => a,
            // A borrowed lane cannot outlive the arena: its elements are copied, once.
            Slot::Borrowed(l) => Arc::new(l.view().prefix(l.len())),
            Slot::Dead => panic!("extract of a released column"),
        };
        term.cols.push(arc.clone());
        self.cols[c] = Slot::Shared(arc);
        term.cols.len() - 1
    }

    pub(crate) fn extract_node(&mut self, n: usize, term: &mut Term, memo: &mut std::collections::HashMap<usize, usize>) -> usize {
        if let Some(&m) = memo.get(&n) { return m; }
        // A term holds plain data: a route leaves as the rows it names.
        self.flat_node(n);
        let rows = self.hdrs[n].rows;
        let kind = match self.hdrs[n].kind {
            NodeKind::Select { .. } => unreachable!("resolved above"),
            NodeKind::Leaf { col, kind } => NodeKind::Leaf { col: self.extract_col(col, term), kind },
            NodeKind::Prod { start, n: k } => {
                let mut tmp = Vec::new();
                for i in 0..k { let c = self.kids[start + i]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len();
                term.kids.extend_from_slice(&tmp);
                NodeKind::Prod { start: s, n: k }
            }
            NodeKind::List { bounds, elems } => {
                let bounds = match bounds { Bounds::Ends { col } => Bounds::Ends { col: self.extract_col(col, term) }, b => b };
                let elems = self.extract_node(elems, term, memo);
                NodeKind::List { bounds, elems }
            }
            NodeKind::Sum { tags, start, n: k } => {
                let tags = match tags {
                    Tags::Column { tags, offs } => Tags::Column { tags: self.extract_col(tags, term), offs: self.extract_col(offs, term) },
                    t => t,
                };
                let mut tmp = Vec::new();
                for i in 0..k { let c = self.kids[start + i]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len();
                term.kids.extend_from_slice(&tmp);
                NodeKind::Sum { tags, start: s, n: k }
            }
        };
        term.hdrs.push(Header { rows, refs: 0, kind });
        let m = term.hdrs.len() - 1;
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
        let t = Term { hdrs: t.hdrs, kids: t.kids, cols: Vec::new(), root: t.root };
        self.import_inner(&t, ncols, |_| cols.next().expect("a term's columns, in order"))
    }

    pub(crate) fn import_with(&mut self, t: &Term, col: impl Fn(&Col) -> Col) -> V {
        self.import_inner(t, t.cols.len(), |i| col(&t.cols[i]))
    }

    pub(crate) fn import_inner(&mut self, t: &Term, ncols: usize, mut col: impl FnMut(usize) -> Col) -> V {
        let (nbase, kbase, cbase) = (self.hdrs.len(), self.kids.len(), self.cols.len());
        for i in 0..ncols { let c = col(i); self.cols.push(Slot::Shared(c)); }
        let cmap = |c: usize| if c == NONE { NONE } else { c + cbase };
        self.kids.extend(t.kids.iter().map(|k| k + nbase));
        for h in &t.hdrs {
            let kind = match h.kind {
                NodeKind::Select { .. } => unreachable!("a term holds no routes"),
                NodeKind::Leaf { col, kind } => NodeKind::Leaf { col: cmap(col), kind },
                NodeKind::Prod { start, n } => NodeKind::Prod { start: start + kbase, n },
                NodeKind::List { bounds, elems } => NodeKind::List {
                    bounds: match bounds { Bounds::Ends { col } => Bounds::Ends { col: cmap(col) }, b => b },
                    elems: elems + nbase,
                },
                NodeKind::Sum { tags, start, n } => NodeKind::Sum {
                    tags: match tags { Tags::Column { tags, offs } => Tags::Column { tags: cmap(tags), offs: cmap(offs) }, t => t },
                    start: start + kbase,
                    n,
                },
            };
            // A term's counts are its parent slots; the handle returned adds one to the root.
            self.hdrs.push(Header { rows: h.rows, refs: h.refs, kind });
        }
        self.hdrs[t.root + nbase].refs += 1;
        V(t.root + nbase)
    }

    /// Release everything. Handles from before are invalid after. The arrays keep their capacity.
    pub fn reset(&mut self) {
        self.cols.clear();
        self.hdrs.clear();
        self.kids.clear();
    }

    // ---- inspection, for tests -----------------------------------------------------------------

    /// The whole value as plain vectors, for comparing results.
    pub fn plain(&self, v: &V) -> Plain { self.plain_of(v.0) }
    pub(crate) fn plain_of(&self, n: usize) -> Plain {
        let h = self.hdrs[n];
        match h.kind {
            NodeKind::Leaf { col, kind } => match (col == NONE, kind) {
                (true, Kind::F64) => Plain::Floats(Vec::new()),
                (true, _) => Plain::Ints(Vec::new()),
                (false, _) => match self.col(col) {
                    ColRef::I64(s) => Plain::Ints(s.to_vec()),
                    ColRef::U8(s) => Plain::Ints(s.iter().map(|&b| b as i64).collect()),
                    ColRef::F64(s) => Plain::Floats(s.iter().map(|x| x.to_bits()).collect()),
                },
            },
            NodeKind::Prod { start, n } => Plain::Tuple(self.kids[start..start + n].iter().map(|&k| self.plain_of(k)).collect()),
            NodeKind::List { bounds, elems } => {
                let ends = match bounds {
                    Bounds::Stride { k } => (1..=h.rows).map(|i| i * k).collect(),
                    Bounds::Ends { col } => self.col(col).i64s().iter().map(|&e| e as usize).collect(),
                };
                Plain::List(ends, Box::new(self.plain_of(elems)))
            }
            NodeKind::Sum { start, n: k, .. } => {
                // Canonical form: each row's tag, and each lane's payload rows in row order.
                let at: Vec<(usize, usize)> = (0..h.rows).map(|i| self.lane_at(n, i)).collect();
                let lanes = (0..k).map(|l| {
                    let offs: Vec<usize> = at.iter().filter(|(t, _)| *t == l).map(|&(_, o)| o).collect();
                    self.plain_of(self.kids[start + l]).pick(&offs)
                }).collect();
                Plain::Sum(at.iter().map(|&(t, _)| t).collect(), lanes)
            }
            NodeKind::Select { base, positions } => self.plain_of(base).pick(&self.positions_of(positions)),
        }
    }

    /// Row `i` of `v`, as text.
    pub fn show_row(&self, v: &V, i: usize) -> String {
        let mut s = String::new();
        self.show_node(v.0, i, &mut s);
        s
    }
    pub(crate) fn show_node(&self, n: usize, i: usize, s: &mut String) {
        use std::fmt::Write;
        match self.hdrs[n].kind {
            NodeKind::Select { base, positions } => self.show_node(base, self.positions_of(positions)[i], s),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                ColRef::I64(c) => write!(s, "{}", c[i]).unwrap(),
                ColRef::U8(c) => write!(s, "b{}", c[i]).unwrap(),
                ColRef::F64(c) => write!(s, "{:?}", c[i]).unwrap(),
            },
            NodeKind::Prod { start, n: k, .. } => {
                s.push('(');
                for (j, &c) in self.kids_of(start, k).iter().enumerate() { if j > 0 { s.push_str(", ") } self.show_node(c, i, s); }
                s.push(')');
            }
            NodeKind::List { elems, .. } => {
                let (a, z) = self.span(n, i);
                s.push('[');
                for (j, e) in (a..z).enumerate() { if j > 0 { s.push_str(", ") } self.show_node(elems, e, s); }
                s.push(']');
            }
            NodeKind::Sum { start, .. } => {
                let (l, w) = self.lane_at(n, i);
                write!(s, "#{l} ").unwrap();
                self.show_node(self.kids[start + l], w, s);
            }
        }
    }
}

/// A value as plain vectors: integer columns, lists as row ends and elements, and tuples.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Plain {
    Ints(Vec<i64>),
    /// Floats by their bits, so that equal means identical.
    Floats(Vec<u64>),
    /// Each row's tag, and each lane's payload rows in row order.
    Sum(Vec<usize>, Vec<Plain>),
    List(Vec<usize>, Box<Plain>),
    Tuple(Vec<Plain>),
}

/// Row lengths in row order, from the ranked lengths.
fn lens_in_row_order(_starts: &[usize], order: &[usize], ranked: &[usize], rows: usize) -> Vec<usize> {
    let mut out = vec![0; rows];
    for (q, &r) in order.iter().enumerate() { out[r] = ranked[q]; }
    out
}

impl Plain {
    /// Rows `at` of this value.
    pub(crate) fn pick(&self, at: &[usize]) -> Plain {
        match self {
            Plain::Ints(xs) => Plain::Ints(at.iter().map(|&i| xs.get(i).copied().unwrap_or_default()).collect()),
            Plain::Floats(xs) => Plain::Floats(at.iter().map(|&i| xs.get(i).copied().unwrap_or_default()).collect()),
            Plain::Tuple(fs) => Plain::Tuple(fs.iter().map(|f| f.pick(at)).collect()),
            Plain::Sum(tags, lanes) => {
                // Each lane's rows in row order: a row's place in its lane is its rank among its tag.
                let mut rank = vec![0; tags.len()];
                let mut seen = vec![0; lanes.len()];
                for (i, &t) in tags.iter().enumerate() { rank[i] = seen[t]; seen[t] += 1; }
                let picked: Vec<usize> = at.iter().map(|&i| tags[i]).collect();
                let lanes = (0..lanes.len()).map(|l| {
                    let offs: Vec<usize> = at.iter().filter(|&&i| tags[i] == l).map(|&i| rank[i]).collect();
                    lanes[l].pick(&offs)
                }).collect();
                Plain::Sum(picked, lanes)
            }
            Plain::List(ends, inner) => {
                let (mut out, mut picks) = (Vec::new(), Vec::new());
                for &i in at {
                    // A miss is an empty row.
                    if i < ends.len() {
                        let (a, z) = (if i == 0 { 0 } else { ends[i - 1] }, ends[i]);
                        picks.extend(a..z);
                    }
                    out.push(picks.len());
                }
                Plain::List(out, Box::new(inner.pick(&picks)))
            }
        }
    }
}

/// The shapes the spike needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Shape {
    /// A leaf, by its storage.
    Leaf(Kind),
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
