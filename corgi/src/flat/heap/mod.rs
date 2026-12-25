//! The flat header: an append-only arena of value headers.
//!
//! Three vectors hold everything:
//! - `hdrs`: one [`Header`] per node: its row count, its reference count, and its [`NodeKind`].
//! - `kids`: the children of products and sums, as contiguous ranges of indices into `hdrs`.
//! - `cols`: the columns (leaf data, list row ends, sum tags and offsets), one `Slot` each,
//!   with a count of the headers that hold it (`crefs`): row ends and tags may be shared.
//!   An integer column is held by frame of reference; a constant is width zero and holds no
//!   buffer. Row ends of rows of one length, and a
//!   sum's offsets when they are the row numbers, are no column at all: the node says so
//!   ([`ListEnds`], [`SumOffs`]).
//!
//! A value is a handle `V`, the index of its root header.
//! Columns can arrive as `Arc`s or borrow an input buffer ([`Lane`]) for the arena's lifetime `'a`.
//!
//! Sharing inside the arena is counted per header (`refs`): handles and parent slots both count.
//! `share` is an increment, `release` a decrement that releases children when a count reaches zero,
//! dropping their columns. The arena retains header storage until it is dropped.
//!
//! A leaf may be written in place when its header's count is one (no other handle or parent
//! reaches it), one header holds its column, and the column is local, or shared with an `Arc` that
//! `get_mut` finds unique. A column borrowed from an input is read-only, and is copied instead. This is the same rule corgi applies today with
//! `Arc::get_mut` on leaves, moved to the header counts.

pub(crate) mod gather;
pub use gather::Lens;
mod routes;
pub(crate) use routes::Runs;
pub(crate) mod path;

use crate::flat::col::{Col, ColData, ColRef, IntRef, Ints, IntWriter, Kind, Lane, OffsRef};

use crate::flat::col::with_ints;

/// Bind `$f` to a reader of sum offsets `$offs` (a [`SumOffs`]) of heap `$h`, `$f(r)` the offset
/// of row `r` as `usize`, and evaluate `$body`: the storage is matched once, and the row numbers
/// are read as themselves.
macro_rules! with_sum_offs {
    ($h:expr, $offs:expr, |$f:ident| $body:expr) => {
        match $offs.column() {
            None => { let $f = |r: usize| r; $body }
            Some(c) => $crate::with_ints!($h.col(c), |o| { let $f = |r: usize| o(r) as usize; $body }),
        }
    };
}
pub(crate) use with_sum_offs;
use std::borrow::Cow;
use std::sync::Arc;
use crate::Shape;

/// A column index meaning "no column": an empty leaf, which needs no buffer.
pub const NONE: usize = usize::MAX;

/// A gather position that names no row: a miss. Any position past a source's rows is one, and
/// reads as the default: zero for a leaf, the empty list, lane 0's default for a sum. Misses
/// survive routes and their composition. Stored in a positions column as a position past the source's rows.
pub const MISS: usize = usize::MAX;

/// One node: its row count, how many things point at it, and what kind of node it is.
#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub rows: usize,
    /// Handles and parent slots that point at this node.
    pub refs: usize,
    pub kind: NodeKind,
}

/// What a node is. Every field is an index; a node owns nothing.
#[derive(Clone, Copy, Debug)]
pub enum NodeKind {
    /// A zero-row header for the shape checker. It owns no column or children.
    Opaque(usize),
    /// `col` is an index into `cols`, or [`NONE`] for an empty leaf.
    Leaf { col: usize, kind: Kind },
    /// Children `kids[start .. start + n]`, indices into `hdrs`. `n = 0` is the unit column.
    Prod { start: usize, n: usize },
    /// Row `i` is elements `ends[i-1] .. ends[i]` of `elems`. `ends` is an integer column in `cols`,
    /// or a stride for rows of one length; `elems` an index into `hdrs`.
    List { ends: ListEnds, elems: usize },
    /// Row `i` is in lane `tags[i]` at offset `offs[i]`. `tags` is an index into `cols`, an
    /// integer column (a constant where every row is in one lane), and `offs` an integer column
    /// or the row numbers themselves (where every row is in one lane). Lanes are `kids[start .. start + n]`, indices into `hdrs`. `in_order`, known
    /// when the sum is built: each lane holds exactly the sum's rows of its tag, in row order (a
    /// row's offset is the number of rows before it with its tag), as gather makes sums.
    Sum { tags: usize, offs: SumOffs, start: usize, n: usize, in_order: bool },
    /// A route: row `i` is row `positions[i]` of `base`. Both are indices into `hdrs`: `base` is
    /// a product, list or sum (never a leaf, never another route), and `positions` is an integer
    /// leaf, which routes into different fields of one product share. The route holds a
    /// reference to each. Sort, survey, find, group bounds, `signs` and gather read through it at
    /// the rows they need (`crate::flat::heap::path::Path`, or the positions directly); the other ops
    /// resolve it into a plain node first (`Heap::flat`); a few, such as `Heap::field` and
    /// `len`, look through it with `Heap::peek`.
    Select { base: usize, positions: usize },
}

/// A list's row ends, as its node holds them: control data, never read as a column of values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListEnds {
    /// Every row has this many elements.
    Stride(usize),
    /// An integer column, an index into `cols`.
    Col(usize),
}

/// A sum's lane offsets, as its node holds them: control data, never read as a column of values.
/// Either the row numbers (row `i` is at offset `i`: every row is in one lane, in row order), or
/// an integer column, an index into `cols`. Held as one word, the row numbers as [`NONE`], the
/// index of no column, so that a sum's header is no larger than the others' (a header of 56
/// bytes, not 64, which measured faster where headers are made row by row).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SumOffs(usize);

impl ListEnds {
    /// The column held, or [`NONE`]: what `share_col` and `release_col` count.
    pub(crate) fn held(self) -> usize { match self { ListEnds::Col(c) => c, ListEnds::Stride(_) => NONE } }
}

impl SumOffs {
    /// The row numbers.
    pub const IOTA: SumOffs = SumOffs(NONE);
    /// Offsets in column `c`.
    pub(crate) fn of(c: usize) -> Self { debug_assert_ne!(c, NONE); SumOffs(c) }
    /// The column holding the offsets, or `None` for the row numbers.
    pub(crate) fn column(self) -> Option<usize> { (self.0 != NONE).then_some(self.0) }
    /// The column held, or [`NONE`]: what `share_col` and `release_col` count.
    pub(crate) fn held(self) -> usize { self.0 }
}

impl std::fmt::Debug for SumOffs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.column() { None => write!(f, "Iota"), Some(c) => write!(f, "Col({c})") }
    }
}

/// A column slot.
pub(crate) enum Slot<'a> {
    /// Owned by this arena.
    Local(ColData),
    /// Shared with the caller through an `Arc`.
    Shared(Col),
    /// A range of an input buffer, read-only, for as long as the arena holds it.
    Borrowed(Lane<'a>),
    /// Released; its buffer, if it owned one, was dropped.
    Dead,
}

/// A column as handed to `Heap::leaf` or as list ends: owned, shared, or borrowed.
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
    pub(crate) fn id(&self) -> usize { self.0 }
}

/// A list's bounds as handed to `Heap::list`.
pub enum BoundsIn<'a> {
    Stride { k: usize, rows: usize },
    Ends(ColIn<'a>),
}

/// A list's row ends, read in place: row `r` is elements `start(r) .. end(r)`.
#[derive(Clone, Copy, Debug)]
pub enum Ends<'s> {
    /// Row `r` ends at element `r` of an integer column.
    Col(IntRef<'s>),
    /// `rows` rows of `k` elements each: row `r` ends at `k * (r + 1)`.
    Stride { k: usize, rows: usize },
}

impl<'s> Ends<'s> {
    #[inline]
    pub fn rows(&self) -> usize { match self { Ends::Stride { rows, .. } => *rows, Ends::Col(e) => e.len() } }
    #[inline]
    pub fn end(&self, r: usize) -> usize { match self { Ends::Stride { k, .. } => k * (r + 1), Ends::Col(e) => e.at(r) as usize } }
    /// Ends held as `i64` words.
    pub fn wide(e: &'s [i64]) -> Self { Ends::Col(IntRef::words(e)) }
    #[inline]
    pub fn start(&self, r: usize) -> usize { if r == 0 { 0 } else { self.end(r - 1) } }
    /// Row `r`'s elements as `(start, end)`; a row past the rows (a miss) is empty.
    #[inline]
    pub fn span(&self, r: usize) -> (usize, usize) { if r < self.rows() { (self.start(r), self.end(r)) } else { (0, 0) } }
    /// The length of every row, if the ends say the rows have one length (a stride).
    pub fn width(&self) -> Option<usize> { match self { Ends::Stride { k, .. } => Some(*k), _ => None } }
    /// The number of elements.
    pub fn total(&self) -> usize { if self.rows() == 0 { 0 } else { self.end(self.rows() - 1) } }
    /// Each row's end, in order.
    /// (A range mapped through `end` measured faster than an iterator with a variant per kind of
    /// bounds, in `reduce`: 4.0 against 5.4 ns per row.)
    /// (Now the ends are decoded a block at a time, with one match on their storage per block,
    /// since reading a column end matches on its width too.)
    pub fn iter(&self) -> EndsIter<'s> { EndsIter { ends: *self, buf: [0; ENDS_BLOCK], next: 0, filled: 0, at: 0 } }
    pub fn to_vec(&self) -> Vec<usize> { self.iter().collect() }
    /// Whether two lists have the same rows.
    pub fn same(&self, other: &Ends) -> bool {
        match (self, other) {
            // One column, shared: no element is read.
            (Ends::Col(a), Ends::Col(b)) if a.offs.as_ptr() == b.offs.as_ptr() && a.len() == b.len() && a.same_frame(*b) => true,
            (Ends::Stride { k, rows }, Ends::Stride { k: j, rows: n }) => rows == n && (k == j || *rows == 0),
            _ => self.rows() == other.rows() && self.iter().eq(other.iter()),
        }
    }
}

const ENDS_BLOCK: usize = 256;

/// [`Ends::iter`]: row ends decoded a block at a time.
pub struct EndsIter<'s> { ends: Ends<'s>, buf: [i64; ENDS_BLOCK], next: usize, filled: usize, at: usize }

impl Iterator for EndsIter<'_> {
    type Item = usize;
    #[inline]
    fn next(&mut self) -> Option<usize> {
        if self.next == self.filled && !self.fill() { return None; }
        self.next += 1;
        Some(self.buf[self.next - 1] as usize)
    }
    fn size_hint(&self) -> (usize, Option<usize>) { let n = self.ends.rows() - self.at + self.filled - self.next; (n, Some(n)) }
}

impl ExactSizeIterator for EndsIter<'_> {}

impl EndsIter<'_> {
    /// Decode the next block, if there is one. Out of line, so that `next` is small enough to be
    /// inlined into the loops that call it for every row.
    #[inline(never)]
    fn fill(&mut self) -> bool {
        let k = (self.ends.rows() - self.at).min(ENDS_BLOCK);
        if k == 0 { return false; }
        match self.ends {
            Ends::Stride { k: w, .. } => for (i, x) in self.buf[..k].iter_mut().enumerate() { *x = (w * (self.at + i + 1)) as i64; },
            Ends::Col(e) => ColRef::Int(e).decode(self.at, &mut self.buf[..k]),
        }
        (self.at, self.next, self.filled) = (self.at + k, 0, k);
        true
    }
}

/// A sum's tags as handed to `Heap::sum`.
pub enum TagsIn {
    Const { tag: usize, rows: usize },
    Column { tags: Vec<u8>, offs: Vec<i64> },
}

/// The arena. `'a` is how long the input buffers it borrows from live.
pub struct Heap<'a> {
    /// Whether a gather from one source makes a route rather than a copy (on unless turned off,
    /// for comparing the two).
    pub(crate) routes: bool,
    pub(crate) hdrs: Vec<Header>,
    /// Children of products and sums: indices into `hdrs`.
    pub(crate) kids: Vec<usize>,
    pub(crate) cols: Vec<Slot<'a>>,
    /// How many headers hold each column. A column may be shared, such as one list's row ends
    /// under several lists; it is written in place only when one header holds it.
    pub(crate) crefs: Vec<usize>,
}

impl<'a> Heap<'a> {
    pub fn new() -> Self { Heap { routes: true, hdrs: vec![], kids: vec![], cols: vec![], crefs: vec![] } }

    /// An arena whose gathers always copy.
    #[cfg(test)]
    pub(crate) fn without_routes() -> Self { Self { routes: false, ..Self::new() } }

    // ---- reading -------------------------------------------------------------------------------

    #[cfg(test)]
    pub(crate) fn header(&self, v: &V) -> Header { self.hdrs[v.0] }
    #[cfg(test)]
    pub(crate) fn headers(&self) -> usize { self.hdrs.len() }
    pub fn rows(&self, v: &V) -> usize { self.hdrs[v.0].rows }

    pub(crate) fn col(&self, c: usize) -> ColRef<'_> {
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

    /// An integer leaf's column at its own storage (an empty leaf as no elements).
    pub(crate) fn int_col(&self, v: &V) -> ColRef<'_> {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => EMPTY_INTS,
            NodeKind::Leaf { col, .. } => self.col(col),
            k => panic!("integers expected, found {k:?}"),
        }
    }

    /// Borrow an integer leaf for [`crate::with_ints!`].
    pub fn int_reader(&self, v: &V) -> crate::IntReader<'_> {
        crate::IntReader::from(self.int_col(v))
    }

    /// A leaf's elements as `i64`, borrowed when stored as eight-byte offsets from zero and
    /// widened into a copy otherwise. For sparse reads use [`Self::int_reader`].
    pub fn ints(&self, v: &V) -> Cow<'_, [i64]> {
        self.int_reader(v).into_cow()
    }

    /// The constant an integer leaf holds, if it is held as one (width zero).
    pub(crate) fn const_int(&self, v: &V) -> Option<i64> {
        match self.hdrs[v.0].kind {
            NodeKind::Leaf { col, .. } if col != NONE => self.col(col).constant(),
            _ => None,
        }
    }

    pub fn floats(&self, v: &V) -> &[f64] {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => &[],
            NodeKind::Leaf { col, .. } => self.col(col).f64s(),
            k => panic!("floats expected, found {k:?}"),
        }
    }

    /// A mask leaf's elements as bytes, nonzero set: borrowed when held as bytes, as masks are.
    pub fn mask(&self, v: &V) -> Cow<'_, [u8]> {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => Cow::Borrowed(&[]),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                // Masks are bytes from zero (comparisons make them so): read in place.
                ColRef::Int(r) if r.as_bytes().is_some() => Cow::Borrowed(r.as_bytes().unwrap()),
                ColRef::F64(_) => panic!("a mask of floats"),
                c => Cow::Owned(c.map_ints(|x| (x != 0) as u8)),
            },
            k => panic!("a mask expected, found {k:?}"),
        }
    }


    pub(crate) fn is_float(&self, v: &V) -> bool {
        matches!(self.hdrs[v.id()].kind, NodeKind::Leaf { kind: Kind::F64, .. })
    }

    /// Whether a leaf's column can be written in place: only this handle holds the leaf and only
    /// the leaf holds its column, which is local or uniquely held (a borrowed one never is).
    pub(crate) fn writable(&mut self, v: &V) -> Option<usize> {
        if self.hdrs[v.0].refs != 1 { return None; }
        let NodeKind::Leaf { col, .. } = self.hdrs[v.0].kind else { return None };
        if col == NONE || self.crefs[col] != 1 { return None; }
        slot_data_mut(&mut self.cols[col]).map(|_| col)
    }

    /// A leaf's integers, writable in place (see [`Heap::writable`]).
    pub(crate) fn leaf_ints_mut(&mut self, v: &V) -> Option<&mut Ints> {
        let col = self.writable(v)?;
        slot_data_mut(&mut self.cols[col]).and_then(|d| d.ints_mut())
    }

    /// A leaf's floats, writable in place (see [`Heap::writable`]).
    pub(crate) fn leaf_f64s_mut(&mut self, v: &V) -> Option<&mut [f64]> {
        let col = self.writable(v)?;
        slot_data_mut(&mut self.cols[col]).and_then(|d| d.f64s_mut())
    }

    // ---- building ------------------------------------------------------------------------------

    pub(crate) fn push(&mut self, rows: usize, kind: NodeKind) -> usize {
        self.hdrs.push(Header { rows, refs: 1, kind });
        self.hdrs.len() - 1
    }

    /// Append children of a product or sum to `kids`: where they start, and how many there are.
    pub(crate) fn push_kids(&mut self, kids: impl IntoIterator<Item = usize>) -> (usize, usize) {
        let start = self.kids.len();
        self.kids.extend(kids);
        (start, self.kids.len() - start)
    }

    /// Where the next children will go in the child table: build a product or sum by adding its
    /// children one at a time ([`Heap::push_kid`]) and then its header ([`Heap::prod_since`]), with
    /// no other children added in between, so that no list of them is collected first.
    pub(crate) fn kids_mark(&self) -> usize { self.kids.len() }

    /// Add node `n` as the next child, taking a reference to it.
    pub(crate) fn push_kid(&mut self, n: usize) {
        self.hdrs[n].refs += 1;
        self.kids.push(n);
    }

    /// A product of the children added since `mark`, which it holds (at least one).
    pub(crate) fn prod_since(&mut self, mark: usize) -> V {
        let n = self.kids.len() - mark;
        assert!(n > 0, "a product needs a field");
        let rows = self.hdrs[self.kids[mark]].rows;
        V(self.push(rows, NodeKind::Prod { start: mark, n }))
    }

    pub(crate) fn push_col(&mut self, s: Slot<'a>) -> usize {
        self.cols.push(s);
        self.crefs.push(1);
        self.cols.len() - 1
    }

    /// The unit column: a product of no fields, which carries only its row count.
    pub fn unit(&mut self, rows: usize) -> V { V(self.push(rows, NodeKind::Prod { start: 0, n: 0 })) }

    /// A leaf over a column: owned (`ColData`), shared (`Col`), or borrowed from an input (`Lane`).
    pub(crate) fn leaf(&mut self, c: impl Into<ColIn<'a>>) -> V {
        let c = c.into();
        let (kind, rows) = (c.kind(), c.len());
        let col = self.push_col(c.into());
        V(self.push(rows, NodeKind::Leaf { col, kind }))
    }

    /// A leaf over column `c`, which it shares with the headers already holding it.
    pub(crate) fn leaf_on(&mut self, c: usize) -> V {
        self.share_col(c);
        let (rows, kind) = (self.col(c).len(), self.col(c).kind());
        V(self.push(rows, NodeKind::Leaf { col: c, kind }))
    }

    #[cfg(test)]
    pub(crate) fn empty_leaf(&mut self, kind: Kind) -> V { V(self.push(0, NodeKind::Leaf { col: NONE, kind })) }

    /// A product of `fields`, which move into it. At least one field (a fieldless product is `unit`).
    pub fn prod(&mut self, fields: impl IntoIterator<Item = V>) -> V {
        let (start, n) = self.push_kids(fields.into_iter().map(|f| f.0));
        assert!(n > 0, "a product needs a field");
        let rows = self.hdrs[self.kids[start]].rows;
        V(self.push(rows, NodeKind::Prod { start, n }))
    }

    pub(crate) fn list(&mut self, bounds: BoundsIn<'a>, elems: V) -> V {
        let (rows, ends) = match bounds {
            BoundsIn::Stride { k, rows } => (rows, ListEnds::Stride(k)),
            BoundsIn::Ends(d) => (d.len(), ListEnds::Col(self.push_col(d.into()))),
        };
        V(self.push(rows, NodeKind::List { ends, elems: elems.0 }))
    }

    /// A column of `len` copies of `value`: width zero, no buffer.
    pub(crate) fn push_const(&mut self, value: i64, len: usize) -> usize { self.push_col(Slot::Local(ColData::constant(value, len))) }


    /// A list over `elems` (moved in) with row ends `ends`.
    pub(crate) fn list_with(&mut self, ends: Vec<usize>, elems: V) -> V {
        self.list(BoundsIn::Ends(ColData::ints(ends_ints(&ends)).into()), elems)
    }

    /// A list over `elems` (moved in) with the rows of list `like`: its bounds are shared, not copied.
    pub(crate) fn list_like(&mut self, like: usize, elems: V) -> V {
        self.flat_node(like);
        let NodeKind::List { ends, .. } = self.hdrs[like].kind else { panic!("a list expected") };
        self.share_col(ends.held());
        V(self.push(self.hdrs[like].rows, NodeKind::List { ends, elems: elems.0 }))
    }

    pub(crate) fn sum(&mut self, tags: TagsIn, lanes: impl IntoIterator<Item = V>) -> V {
        let (rows, tags, offs) = match tags {
            TagsIn::Const { tag, rows } => (rows, self.push_const(tag as i64, rows), SumOffs::IOTA),
            TagsIn::Column { tags, offs } => {
                let rows = tags.len();
                // Offsets a caller supplies may be out of range (a writer rejects them), so their
                // bounds come from a scan.
                (rows, self.push_col(Slot::Local(ColData::u8(tags))), SumOffs::of(self.push_col(Slot::Local(ColData::i64(offs)))))
            }
        };
        self.finish_sum(rows, tags, offs, lanes, false)
    }

    /// Only the validated loader can supply the occurrence-order guarantee.
    pub(crate) fn finish_sum(&mut self, rows: usize, tags: usize, offs: SumOffs,
        lanes: impl IntoIterator<Item = V>, validated: bool) -> V {
        let (start, n) = self.push_kids(lanes.into_iter().map(|l| l.0));
        let in_order = validated || self.in_row_order(tags, offs, rows, start, n);
        V(self.push(rows, NodeKind::Sum { tags, offs, start, n, in_order }))
    }

    /// A sum over `lanes` (moved in) with the rows of sum `like`: its tags are shared, not copied.
    pub(crate) fn sum_like(&mut self, like: usize, lanes: impl IntoIterator<Item = V>) -> V {
        let NodeKind::Sum { tags, offs, start: was, in_order, .. } = self.hdrs[like].kind else { panic!("a sum expected") };
        self.share_col(tags);
        self.share_col(offs.held());
        let (start, n) = self.push_kids(lanes.into_iter().map(|l| l.0));
        // The rows stay in order where each new lane has the rows of the lane it replaces.
        let in_order = in_order && (0..n).all(|l| self.hdrs[self.kids[start + l]].rows == self.hdrs[self.kids[was + l]].rows);
        V(self.push(self.hdrs[like].rows, NodeKind::Sum { tags, offs, start, n, in_order }))
    }

    /// Whether a sum's lanes `kids[start .. start + lanes]` hold exactly its `rows` rows of each
    /// tag, in row order: each row's offset is the number of rows before it with its tag, and
    /// lane `l` has as many rows as there are tags `l`. One pass, when the sum is built.
    fn in_row_order(&self, tags: usize, offs: SumOffs, rows: usize, start: usize, lanes: usize) -> bool {
        let mut next = vec![0usize; lanes];
        let ok = with_ints!(self.col(tags), |tf| with_sum_offs!(self, offs, |of| (0..rows).all(|r| {
            let l = tf(r) as usize;
            let fits = l < lanes && of(r) == next[l];
            if fits { next[l] += 1; }
            fits
        })));
        ok && (0..lanes).all(|l| self.hdrs[self.kids[start + l]].rows == next[l])
    }

    /// The shape of `v` read from its headers in place, for the ops' shape rules: no tree is
    /// built, so a rule costs a few header reads on every call.
    pub(crate) fn sh(&self, v: &V) -> Sh<'_> { Sh { hdrs: &self.hdrs, kids: &self.kids, n: v.0 } }

    /// The shape of `v`, read from its headers: a route has its base's shape.
    pub(crate) fn shape(&self, v: &V) -> Shape { self.sh(v).shape() }

    /// A zero-row value of `shape`: headers and constant columns only, no allocation in a warm arena.
    pub(crate) fn empty(&mut self, shape: &Shape) -> V {
        V(self.empty_of(shape))
    }

    fn empty_of(&mut self, shape: &Shape) -> usize {
        match shape {
            Shape::Opaque(i) => self.push(0, NodeKind::Opaque(*i)),
            Shape::Int => self.push(0, NodeKind::Leaf { col: NONE, kind: Kind::Int }),
            Shape::Float => self.push(0, NodeKind::Leaf { col: NONE, kind: Kind::F64 }),
            Shape::Unit => self.unit(0).0,
            Shape::List(s) => {
                let elems = self.empty_of(s);
                self.push(0, NodeKind::List { ends: ListEnds::Stride(0), elems })
            }
            Shape::Prod(ss) | Shape::Sum(ss) => {
                let mut tmp = Vec::new();
                for s in ss { let k = self.empty_of(s); tmp.push(k); }
                let (start, n) = self.push_kids(tmp);
                match shape {
                    Shape::Prod(_) => self.push(0, NodeKind::Prod { start, n }),
                    _ => {
                        let tags = self.push_const(0, 0);
                        self.push(0, NodeKind::Sum { tags, offs: SumOffs::IOTA, start, n, in_order: true })
                    }
                }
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
            NodeKind::Opaque(_) => (),
            NodeKind::Leaf { col, .. } => self.release_col(col),
            NodeKind::Prod { start, n } => for i in start..start + n { self.release_node(self.kids[i]) },
            NodeKind::List { ends, elems } => {
                self.release_col(ends.held());
                self.release_node(elems);
            }
            NodeKind::Sum { tags, offs, start, n, .. } => {
                self.release_col(tags);
                self.release_col(offs.held());
                for i in start..start + n { self.release_node(self.kids[i]) }
            }
            NodeKind::Select { base, positions } => { self.release_node(base); self.release_node(positions); }
        }
    }

    /// Another header holds column `c`.
    pub(crate) fn share_col(&mut self, c: usize) {
        if c != NONE { self.crefs[c] += 1; }
    }

    /// One header lets go of column `c`; the last one drops its buffer.
    pub(crate) fn release_col(&mut self, c: usize) {
        if c == NONE { return; }
        self.crefs[c] -= 1;
        if self.crefs[c] == 0 { self.cols[c] = Slot::Dead; }
    }

    // ---- taking apart --------------------------------------------------------------------------

    /// Field `i` of a product, consuming the product's handle. If the handle was the only
    /// reference, the field's count is unchanged and it stays writable.
    pub(crate) fn field(&mut self, v: V, i: usize) -> V {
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
    pub(crate) fn elems(&mut self, v: V) -> V {
        self.flat(&v);
        let NodeKind::List { elems, .. } = self.hdrs[v.0].kind else { panic!("elems of a non-list") };
        let e = self.handle(elems);
        self.release(v);
        e
    }

    /// A list's row ends, read in place. The list must be plain, not a route: resolve it first
    /// (as [`Heap::elems_of`] does).
    pub(crate) fn ends(&self, list: usize) -> Ends<'_> {
        let rows = self.hdrs[list].rows;
        match self.hdrs[list].kind {
            NodeKind::List { ends: ListEnds::Stride(k), .. } => Ends::Stride { k, rows },
            NodeKind::List { ends: ListEnds::Col(c), .. } => Ends::Col(self.col(c).ints_ref()),
            k => panic!("a plain list expected, found {k:?}"),
        }
    }

    /// A list's elements node (after resolving a route).
    pub(crate) fn elems_of(&mut self, list: usize) -> usize {
        self.flat_node(list);
        match self.hdrs[list].kind {
            NodeKind::List { elems, .. } => elems,
            k => panic!("a list expected, found {k:?}"),
        }
    }

    /// Every row of list header `n`, as element ranges: the ends' storage matched once.
    pub(crate) fn spans(&self, n: usize) -> Vec<(usize, usize)> {
        match self.ends(n) {
            Ends::Col(e) => crate::flat::col::with_int_slice!(ColRef::Int(e), |xs, v| { let mut a = 0; xs.iter().map(|&z| { let z = v(z) as usize; let s = (a, z); a = z; s }).collect() }),
            e @ Ends::Stride { .. } => (0..e.rows()).map(|r| (e.start(r), e.end(r))).collect(),
        }
    }

    /// Element ranges for a batch of list rows. A missed row represents the empty list.
    pub(crate) fn spans_of(&self, n: usize, rows: &[usize]) -> Vec<(usize, usize)> {
        let mut out = Vec::with_capacity(rows.len());
        self.spans_into(n, rows, &mut out);
        out
    }

    /// [`Heap::spans_of`], appended to `out`.
    pub(crate) fn spans_into(&self, n: usize, rows: &[usize], out: &mut Vec<(usize, usize)>) {
        match self.ends(n) {
            Ends::Col(e) => crate::flat::col::with_int_slice!(ColRef::Int(e), |xs, v| out.extend(rows.iter().map(|&r| match xs.get(r) {
                Some(&end) => (if r == 0 { 0 } else { v(xs[r - 1]) as usize }, v(end) as usize),
                None => (0, 0),
            }))),
            e @ Ends::Stride { .. } => out.extend(rows.iter().map(|&r| e.span(r))),
        }
    }

    /// Rows `rows` of sum header `n`: each one's lane and its offset in that lane, the tag and
    /// offset storages matched once. A miss (past the sum's rows) is lane 0, missed again there,
    /// so it reads as that lane's default.
    pub(crate) fn lanes_of(&self, n: usize, rows: &[usize]) -> (Vec<usize>, Vec<usize>) {
        let NodeKind::Sum { tags, offs, .. } = self.hdrs[n].kind else { panic!("a sum expected") };
        let m = self.hdrs[n].rows;
        with_ints!(self.col(tags), |t| with_sum_offs!(self, offs, |o| {
            rows.iter().map(|&r| if r < m { (t(r) as usize, o(r)) } else { (0, MISS) }).unzip()
        }))
    }

    /// The one lane every row of sum `n` is in, at its own row number, if its tags say so.
    pub(crate) fn const_tag(&self, n: usize) -> Option<usize> {
        let NodeKind::Sum { tags, offs, .. } = self.hdrs[n].kind else { panic!("a sum expected") };
        match (self.col(tags).constant(), offs) {
            (Some(t), o) if o == SumOffs::IOTA => Some(t as usize),
            _ => None,
        }
    }

    /// Whether node `n` holds one value only, so its rows are all equal: a leaf with no
    /// column, a unit, or a product of such fields.
    pub(crate) fn one_value(&self, n: usize) -> bool {
        match self.hdrs[n].kind {
            // A route's rows, and its misses (the defaults), are values of its base's type.
            NodeKind::Select { base, .. } => self.one_value(base),
            NodeKind::Leaf { col, .. } => col == NONE,
            NodeKind::Prod { start, n: k } => (start..start + k).all(|j| self.one_value(self.kids[j])),
            _ => false,
        }
    }

    /// Whether node `n`'s rows can hold a list, so that a row has no bound on its size.
    pub(crate) fn holds_list(&self, n: usize) -> bool {
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => true,
            NodeKind::Leaf { .. } => false,
            NodeKind::List { .. } => true,
            NodeKind::Prod { start, n: k } | NodeKind::Sum { start, n: k, .. } => (0..k).any(|i| self.holds_list(self.kids[start + i])),
            NodeKind::Select { base, .. } => self.holds_list(base),
        }
    }

    /// A sum's tag and lane offset for every row, as columns.
    pub(crate) fn tag_columns(&self, n: usize) -> (Vec<usize>, Vec<usize>) {
        let rows = self.hdrs[n].rows;
        let NodeKind::Sum { tags, offs, .. } = self.hdrs[n].kind else { panic!("a sum expected") };
        let t = self.col(tags).map_ints(|t| t as usize);
        let o = match offs.column() { None => (0..rows).collect(), Some(c) => self.col(c).map_ints(|o| o as usize) };
        debug_assert!(t.len() == rows && o.len() == rows);
        (t, o)
    }

    /// Each lane's offsets in row order, grouped by lane in one pass.
    /// The consumer takes ownership of each gathered handle as it becomes available.
    pub(crate) fn ordered_lanes(&mut self, lanes: &[usize], tags: &[usize], offs: &[usize], mut consume: impl FnMut(&mut Self, V)) {
        let by = crate::flat::kernels::by_lane(tags.len(), lanes.len(), |i| tags[i], |i| offs[i], false);
        for (l, &lane) in lanes.iter().enumerate() {
            let at = by.lane(l);
            let src = self.handle(lane);
            let g = self.gather_copy(&[&src], &vec![0; at.len()], at);
            self.release(src);
            consume(self, g);
        }
    }

    // ---- clearing ------------------------------------------------------------------------------

    /// Release everything. Handles from before are invalid after. The arrays keep their capacity.
    #[cfg(test)]
    pub(crate) fn reset(&mut self) {
        self.cols.clear();
        self.crefs.clear();
        self.hdrs.clear();
        self.kids.clear();
    }
}

/// A value's shape, read from the arena's headers in place (see `Heap::sh`). A route reads as
/// its base.
#[derive(Clone, Copy)]
pub struct Sh<'h> {
    hdrs: &'h [Header],
    kids: &'h [usize],
    n: usize,
}

impl<'h> Sh<'h> {
    fn at(self, n: usize) -> Sh<'h> { Sh { n, ..self } }
    fn kind(self) -> NodeKind {
        match self.hdrs[self.n].kind { NodeKind::Select { base, .. } => self.at(base).kind(), k => k }
    }
    /// A list's elements.
    pub fn elem(self) -> Option<Sh<'h>> { if let NodeKind::List { elems, .. } = self.kind() { Some(self.at(elems)) } else { None } }
    /// A product's number of fields.
    pub fn arity(self) -> Option<usize> { if let NodeKind::Prod { n, .. } = self.kind() { Some(n) } else { None } }
    /// Whether this is a product of exactly `n` fields.
    pub fn is_prod_of(self, n: usize) -> bool { self.arity() == Some(n) }
    /// Field `i` of a product (which must have it).
    pub fn field(self, i: usize) -> Sh<'h> {
        let NodeKind::Prod { start, n } = self.kind() else { panic!("field of a non-product") };
        assert!(i < n);
        self.at(self.kids[start + i])
    }
    /// A sum's number of lanes.
    pub fn lanes(self) -> Option<usize> { if let NodeKind::Sum { n, .. } = self.kind() { Some(n) } else { None } }
    /// Lane `i` of a sum (which must have it).
    pub fn lane(self, i: usize) -> Sh<'h> {
        let NodeKind::Sum { start, .. } = self.kind() else { panic!("lane of a non-sum") };
        self.at(self.kids[start + i])
    }
    /// A leaf's storage.
    pub fn leaf(self) -> Option<Kind> { if let NodeKind::Leaf { kind, .. } = self.kind() { Some(kind) } else { None } }
    /// An integer leaf (`Int`), of any width.
    pub fn is_int(self) -> bool { self.leaf().is_some_and(Kind::is_int) }
    /// Whether two shapes are the same type, irrespective of integer width.
    pub fn same_type(self, o: Sh<'_>) -> bool {
        match (self.kind(), o.kind()) {
            (NodeKind::Opaque(a), NodeKind::Opaque(b)) => a == b,
            (NodeKind::Leaf { kind: a, .. }, NodeKind::Leaf { kind: b, .. }) => a.is_int() == b.is_int(),
            (NodeKind::Prod { n: a, .. }, NodeKind::Prod { n: b, .. }) => a == b && (0..a).all(|i| self.field(i).same_type(o.field(i))),
            (NodeKind::Sum { n: a, .. }, NodeKind::Sum { n: b, .. }) => a == b && (0..a).all(|i| self.lane(i).same_type(o.lane(i))),
            (NodeKind::List { elems: a, .. }, NodeKind::List { elems: b, .. }) => self.at(a).same_type(o.at(b)),
            _ => false,
        }
    }
    /// Whether the shape is `s`'s type.
    pub fn is_type(self, s: &Shape) -> bool {
        match (self.kind(), s) {
            (NodeKind::Opaque(a), Shape::Opaque(b)) => a == *b,
            (NodeKind::Leaf { kind, .. }, Shape::Int) => kind.is_int(),
            (NodeKind::Leaf { kind, .. }, Shape::Float) => kind == Kind::F64,
            (NodeKind::Prod { n: 0, .. }, Shape::Unit) => true,
            (NodeKind::Prod { n, .. }, Shape::Prod(fs)) => n == fs.len() && fs.iter().enumerate().all(|(i, f)| self.field(i).is_type(f)),
            (NodeKind::Sum { n, .. }, Shape::Sum(ls)) => n == ls.len() && ls.iter().enumerate().all(|(i, l)| self.lane(i).is_type(l)),
            (NodeKind::List { elems, .. }, Shape::List(e)) => self.at(elems).is_type(e),
            _ => false,
        }
    }
    /// The shape as a tree, for a message.
    pub fn shape(self) -> Shape {
        let children = |start: usize, n: usize| self.kids[start..start + n].iter().map(|&i| self.at(i).shape()).collect();
        match self.kind() {
            NodeKind::Opaque(i) => Shape::Opaque(i),
            NodeKind::Leaf { kind, .. } => if kind.is_int() { Shape::Int } else { Shape::Float },
            NodeKind::Prod { n: 0, .. } => Shape::Unit,
            NodeKind::Prod { start, n } => Shape::Prod(children(start, n)),
            NodeKind::Sum { start, n, .. } => Shape::Sum(children(start, n)),
            NodeKind::List { elems, .. } => Shape::List(Box::new(self.at(elems).shape())),
            NodeKind::Select { .. } => unreachable!("a route reads as its base"),
        }
    }
}

/// A shape in a message, written as corgi writes it: `Int`, `(Int, List<Float>)`, `{() | Int}`.
impl std::fmt::Display for Sh<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.shape()) }
}
impl std::fmt::Debug for Sh<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.shape()) }
}

/// A shape error: an operand of the wrong kind or structure. It is what typing a program reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeError(pub String);

impl TypeError {
    /// `who` expected `what` and was given a value of shape `got`.
    pub fn expected<T>(who: &str, what: &str, got: impl std::fmt::Debug) -> Result<T, TypeError> {
        Err(TypeError(format!("{who}: expected {what}, got {got:?}")))
    }
}

/// A column slot's data, writable, if it is owned here or uniquely shared.
pub(crate) fn slot_data_mut<'s>(slot: &'s mut Slot<'_>) -> Option<&'s mut ColData> {
    match slot {
        Slot::Local(d) => Some(d),
        Slot::Shared(a) => Arc::get_mut(a),
        Slot::Borrowed(_) => None,
        Slot::Dead => None,
    }
}

/// An integer column with no elements.
pub(crate) const EMPTY_INTS: ColRef<'static> = ColRef::Int(IntRef { base: 0, lo: 0, hi: 0, offs: OffsRef::U8(&[]) });

/// Row ends, at the width their last needs: ends that do not descend have the first and the last
/// as their bounds. Ends out of order (which a writer rejects) are bounded by a scan.
pub(crate) fn ends_ints(ends: &[usize]) -> Ints {
    let (lo, hi) = (ends.first().copied().unwrap_or(0), ends.last().copied().unwrap_or(0));
    if lo <= hi && ends.is_sorted() { usizes_in(ends, lo as i64, hi as i64) } else { usizes(ends) }
}

/// Integers from `usize`s (a pass for the bounds).
pub(crate) fn usizes(xs: &[usize]) -> Ints {
    let (lo, hi) = if xs.is_empty() { (0, 0) } else { xs.iter().fold((usize::MAX, 0), |(l, h), &x| (l.min(x), h.max(x))) };
    usizes_in(xs, lo as i64, hi as i64)
}

/// Integers from `usize`s in `lo ..= hi`, written at the planned width in blocks.
pub(crate) fn usizes_in(xs: &[usize], lo: i64, hi: i64) -> Ints {
    let mut w = IntWriter::new(lo, hi, xs.len());
    let mut buf = crate::flat::col::block_buf(xs.len());
    for c in xs.chunks(crate::flat::col::BLOCK) {
        for (b, &x) in buf.iter_mut().zip(c) { *b = x as i64; }
        w.extend(&buf[..c.len()]);
    }
    w.finish()
}
