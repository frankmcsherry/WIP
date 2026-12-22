//! One self-contained value between evaluations. Only the loader constructs the
//! directory. Ranges are relative to their owner, so moving it never invalidates them.
use crate::flat::col::{parcel_lane, Kind, Lane, Width};
use std::borrow::Cow;

mod equality;
mod format;
mod heap;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod storage_tests;

/// Resource ceilings for one frame. Rows count all nodes, including virtual lanes.
/// Loaded bytes cover the retained frame, directory and derived or copied data.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub input_bytes: usize,
    pub nodes: usize,
    pub rows: usize,
    pub loaded_bytes: usize,
    pub depth: usize,
}

#[derive(Debug)]
pub struct ValidatedValue<'a> {
    nodes: Vec<Node>,
    image: Cow<'a, [u64]>,
    work: Vec<u64>,
    /// Each dense integer leaf's least and greatest, by node, found by a pass over its offsets
    /// the first time the leaf is imported, or at load where the pass checks the offsets (see
    /// `in_order`): a frame is not trusted to state them, and a value published and never imported
    /// does not pay for the pass.
    bounds: Vec<std::sync::OnceLock<(i64, i64)>>,
}

#[derive(Clone, Copy, Debug)]
struct Node {
    rows: usize,
    kind: Data,
}

#[derive(Clone, Copy, Debug)]
enum Data {
    Leaf(Lay, Storage),
    Prod { first: usize, count: usize },
    List { child: usize, ends: Ends },
    Sum { first: usize, count: usize, tags: Tags },
}

/// How a leaf's lane lies at rest: integers as offsets of a width from a base, or floats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lay {
    Int(i64, Width),
    Float,
}

impl Lay {
    /// Bytes from zero: tags, and narrow integers.
    pub(super) const BYTES: Lay = Lay::Int(0, Width::W1);
    /// `i64` words: wide integers, and row ends derived from an older frame's lengths.
    pub(super) const WORDS: Lay = Lay::Int(0, Width::W8);
    pub(super) fn kind(self) -> Kind { match self { Lay::Int(..) => Kind::Int, Lay::Float => Kind::F64 } }
    /// The bytes `rows` elements take.
    pub(super) fn bytes(self, rows: usize) -> Option<usize> {
        match self { Lay::Int(_, w) => rows.checked_mul(w.bytes()), Lay::Float => rows.checked_mul(8) }
    }
    /// The words `rows` elements take, the last padded.
    pub(super) fn words(self, rows: usize) -> usize { self.bytes(rows).expect("checked size").div_ceil(8) }
    /// The width code a dense record names: offsets of `2^code` bytes, and 4 for width zero.
    pub(super) fn code(w: Width) -> u64 { if w == Width::W0 { 4 } else { w.bytes().trailing_zeros() as u64 } }
}

#[derive(Clone, Copy, Debug)]
enum Storage {
    Dense(Range),
}
#[derive(Clone, Copy, Debug)]
enum Ends {
    /// Ends from zero at a width.
    Column(Range, Width),
    Stride(usize),
}
#[derive(Clone, Copy, Debug)]
enum Tags {
    /// The tags, and the offsets derived from them, laid out as [`lane_offsets`] says.
    Columns(Range, Range),
    Constant(usize),
}
#[derive(Clone, Copy, Debug)]
enum Range {
    Image(usize),
    Work(usize),
}

/// How a sum of `rows` rows holds its lane offsets, each below `rows`.
fn lane_offsets(rows: usize) -> Lay { Lay::Int(0, crate::flat::col::plan(0, rows as i64).1) }

impl ValidatedValue<'_> {
    pub fn len(&self) -> usize {
        self.nodes[0].rows
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lane(&self, at: Range, lay: Lay, rows: usize) -> Lane<'_> {
        let (buf, start) = match at {
            Range::Image(i) => (&self.image[..], i),
            Range::Work(i) => (&self.work[..], i),
        };
        let words = lay.words(rows);
        let (base, w) = match lay { Lay::Int(b, w) => (b, w), Lay::Float => (0, Width::W8) };
        parcel_lane(bytemuck::cast_slice(&buf[start..start + words]), lay.kind(), base, w, rows)
    }

    /// [`ValidatedValue::lane`], with the integers' bounds: those given, or those of leaf node
    /// `node`, found on first use (otherwise those the base and width allow).
    fn lane_in(&self, at: Range, lay: Lay, rows: usize, bounds: Bounds) -> Lane<'_> {
        let mut lane = self.lane(at, lay, rows);
        if let Lane::Int(r) = &mut lane {
            let b = match bounds {
                Bounds::Known(lo, hi) => Some((lo, hi)),
                Bounds::Leaf(node) => Some(*self.bounds[node].get_or_init(|| span(*r))),
                Bounds::Loose => None,
            };
            if let Some((lo, hi)) = b { (r.lo, r.hi) = (lo, hi); }
        }
        lane
    }
}

/// Where an imported integer lane's bounds come from.
#[derive(Clone, Copy)]
enum Bounds {
    Known(i64, i64),
    /// Found from the offsets of this leaf node of the frame (not of a copied subtree), once.
    Leaf(usize),
    Loose,
}

/// Bounds not yet found, one per node: part of the bytes a loaded value is charged for.
fn unknown(nodes: &[Node]) -> Vec<std::sync::OnceLock<(i64, i64)>> { nodes.iter().map(|_| std::sync::OnceLock::new()).collect() }

/// The least and greatest integers of a lane: one pass over its offsets.
fn span(r: crate::flat::col::IntRef) -> (i64, i64) {
    if r.len() == 0 { return (0, 0); }
    // One integer repeated needs no pass, however many rows a frame claims.
    if r.offs.width() == Width::W0 { return (r.base, r.base); }
    let (l, h) = extremes(r);
    (r.base.wrapping_add(l as i64), r.base.wrapping_add(h as i64))
}

/// The least and greatest offsets of a lane of at least one row, in one pass, compared at their
/// own width.
fn extremes(r: crate::flat::col::IntRef) -> (u64, u64) {
    use crate::flat::col::Off;
    crate::flat::col::with_offs!(r.offs, |s| {
        let (l, h) = s.iter().fold((s[0], s[0]), |(l, h), &x| (l.min(x), h.max(x)));
        (l.get(), h.get())
    })
}

type Result<T> = std::result::Result<T, &'static str>;
const OVERFLOW: &str = "value size overflow";
const LIMIT: &str = "value exceeds budget";
const INVALID: &str = "invalid value at rest";
pub use heap::write;

mod field;
pub use field::Field;

/// An owned, shareable frame.
pub type Root = std::sync::Arc<ValidatedValue<'static>>;

const LOCAL: Limits = Limits { input_bytes: usize::MAX, nodes: usize::MAX, rows: usize::MAX,
    loaded_bytes: usize::MAX, depth: 128 };

/// Construct and publish one root in a fresh heap with the limits of [`publish`].
pub fn build(f: impl FnOnce(&mut crate::Heap) -> crate::Handle) -> Result<Root> {
    let mut h = crate::Heap::new();
    let v = f(&mut h);
    publish(&mut h, v)
}

/// Publish a locally constructed root, consuming the handle even on error.
/// This uses a depth limit of 128. Use [`write()`] with explicit [`Limits`]
/// for a caller-specified budget or to retain the handle.
pub fn publish(h: &mut crate::Heap, v: crate::Handle) -> Result<Root> {
    let limits = LOCAL;
    let words = write(h, &v, limits);
    h.release(v);
    Ok(std::sync::Arc::new(ValidatedValue::from_heap(words?, limits)?))
}

/// Human-readable rendering used by tests and demos.
pub fn show(v: &ValidatedValue) -> String {
    use crate::Shape;
    fn render(v: Field, s: &Shape) -> String {
        let children = |fs: &[Shape]| fs.iter().enumerate()
            .map(|(i, s)| render(v.child(i).unwrap(), s)).collect::<Vec<_>>().join(", ");
        match s {
            Shape::Opaque(_) => unreachable!("a validated value has a concrete shape"),
            Shape::Int => format!("{:?}", v.ints()),
            Shape::Float => format!("{:?}", v.floats()),
            Shape::Unit => format!("()x{}", v.len()),
            Shape::Prod(fs) => format!("({})", children(fs)),
            Shape::Sum(fs) => format!("Sum tags={:?} [{}]", v.tags(), children(fs)),
            Shape::List(s) => format!("List ends={:?} <{}>", v.ends(), render(v.child(0).unwrap(), s)),
        }
    }
    render(v.root(), &v.root().shape())
}
