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

use crate::col::{Col, ColData, ColRef, Elem, Kind, Lane};
use std::borrow::Cow;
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

impl<'a> Heap<'a> {
    pub fn new() -> Self { Heap { routes: true, ..Self::default() } }

    /// An arena whose gathers always copy.
    pub fn without_routes() -> Self { Self::default() }

    // ---- reading -------------------------------------------------------------------------------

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

    pub(crate) fn leaf_col(&self, v: &V) -> usize {
        match self.hdrs[v.0].kind { NodeKind::Leaf { col, .. } => col, k => panic!("not a leaf: {k:?}") }
    }

    /// A leaf's elements, empty for an empty leaf.
    pub fn leaf_i64s(&self, v: &V) -> &[i64] {
        match self.hdrs[v.0].kind {
            NodeKind::Leaf { col, .. } => if col == NONE { &[] } else { self.col(col).i64s() },
            n => panic!("not a leaf: {n:?}"),
        }
    }

    /// A leaf's elements as `i64`: borrowed when stored as `i64`, widened when stored narrower.
    pub fn ints(&self, v: &V) -> Cow<'_, [i64]> {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => Cow::Borrowed(&[]),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                ColRef::I64(s) => Cow::Borrowed(s),
                ColRef::U8(s) => Cow::Owned(s.iter().map(|&x| x as i64).collect()),
                ColRef::F64(_) => panic!("integers expected, found floats"),
            },
            k => panic!("integers expected, found {k:?}"),
        }
    }

    pub fn floats(&self, v: &V) -> &[f64] {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => &[],
            NodeKind::Leaf { col, .. } => self.col(col).get(),
            k => panic!("floats expected, found {k:?}"),
        }
    }

    /// A mask leaf's elements as booleans (nonzero is set), read at their own storage.
    pub fn mask(&self, v: &V) -> Vec<bool> {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => Vec::new(),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                ColRef::U8(s) => s.iter().map(|&x| x != 0).collect(),
                ColRef::I64(s) => s.iter().map(|&x| x != 0).collect(),
                ColRef::F64(_) => panic!("a mask of floats"),
            },
            k => panic!("a mask expected, found {k:?}"),
        }
    }

    pub fn is_float(&self, v: &V) -> bool {
        matches!(self.hdrs[v.id()].kind, NodeKind::Leaf { kind: Kind::F64, .. })
    }

    pub(crate) fn is_i64(&self, v: &V) -> bool {
        matches!(self.hdrs[v.id()].kind, NodeKind::Leaf { kind: Kind::I64, .. })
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

    // ---- building ------------------------------------------------------------------------------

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

    /// A list over `elems` (moved in) with row ends `ends`.
    pub fn list_with(&mut self, ends: Vec<usize>, elems: V) -> V {
        self.list(BoundsIn::Ends(ColData::i64(ends.into_iter().map(|e| e as i64).collect()).into()), elems)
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

    /// One row of a constant.
    pub fn constant(&mut self, c: &Const) -> V {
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

    // ---- sharing -------------------------------------------------------------------------------

    /// Another handle to the same value: one increment, no allocation.
    pub fn share(&mut self, v: &V) -> V {
        self.hdrs[v.0].refs += 1;
        V(v.0)
    }

    /// A new handle to node `n`: one increment.
    pub(crate) fn handle(&mut self, n: usize) -> V { self.hdrs[n].refs += 1; V(n) }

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

    pub(crate) fn release_col(&mut self, c: usize) {
        if c == NONE { return; }
        self.cols[c] = Slot::Dead;
    }

    // ---- routes --------------------------------------------------------------------------------

    /// The route `v` is, if it is one: its base and its positions, both indices into `hdrs`.
    /// For ops that can work through a route rather than have it resolved.
    pub fn peek(&self, v: &V) -> Option<(usize, usize)> {
        match self.hdrs[v.0].kind { NodeKind::Select { base, positions } => Some((base, positions)), _ => None }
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

    pub(crate) fn push_leaf_i64(&mut self, xs: Vec<i64>) -> usize {
        let rows = xs.len();
        let col = self.push_col(Slot::Local(ColData::i64(xs)));
        self.push(rows, NodeKind::Leaf { col, kind: Kind::I64 })
    }

    pub(crate) fn positions_of(&self, positions: usize) -> Vec<usize> {
        let NodeKind::Leaf { col, .. } = self.hdrs[positions].kind else { unreachable!("positions are a leaf") };
        if col == NONE { Vec::new() } else { self.col(col).i64s().iter().map(|&p| p as usize).collect() }
    }

    // ---- taking apart --------------------------------------------------------------------------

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
        let k = self.handle(self.kids[start + i]);
        self.release(v);
        k
    }

    /// Field `i` of a product, leaving the product's handle in place (a new handle to the field).
    pub fn field_of(&mut self, v: &V, i: usize) -> V {
        let w = self.share(v);
        self.field(w, i)
    }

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
        let (a, b) = (self.handle(self.kids[start]), self.handle(self.kids[start + 1]));
        self.release(v);
        (a, b)
    }

    /// A list's elements, consuming the list's handle.
    pub fn elems(&mut self, v: V) -> V {
        self.flat(&v);
        let NodeKind::List { elems, .. } = self.hdrs[v.0].kind else { panic!("elems of a non-list") };
        let e = self.handle(elems);
        self.release(v);
        e
    }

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

    /// A sum's tags.
    pub(crate) fn tags_of(&self, n: usize) -> Tags {
        match self.hdrs[n].kind { NodeKind::Sum { tags, .. } => tags, k => panic!("a sum expected, found {k:?}") }
    }

    /// A sum's tag and lane offset for every row, as columns.
    pub fn tag_columns(&self, n: usize) -> (Vec<usize>, Vec<usize>) {
        let rows = self.hdrs[n].rows;
        match self.tags_of(n) {
            Tags::Const { tag } => (vec![tag; rows], (0..rows).collect()),
            Tags::Column { tags, offs } => (
                self.col(tags).get::<u8>().iter().map(|&t| t as usize).collect(),
                self.col(offs).i64s().iter().map(|&o| o as usize).collect(),
            ),
        }
    }

    // ---- leaving and entering ------------------------------------------------------------------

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

/// A constant value: one row of it.
#[derive(Clone, Debug, PartialEq)]
pub enum Const {
    Int(i64),
    Float(f64),
    Tuple(Vec<Const>),
    List(Vec<Const>),
}
