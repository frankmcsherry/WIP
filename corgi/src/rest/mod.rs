//! One self-contained value between evaluations. Only the loader constructs the
//! directory. Ranges are relative to their owner, so moving it never invalidates them.
use crate::flat::col::{parcel_lane, Affine, Kind, Lane};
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
}

#[derive(Clone, Copy, Debug)]
struct Node {
    rows: usize,
    kind: Data,
}

#[derive(Clone, Copy, Debug)]
enum Data {
    Leaf(Kind, Storage),
    Prod { first: usize, count: usize },
    List { child: usize, ends: Ends },
    Sum { first: usize, count: usize, tags: Tags },
}

#[derive(Clone, Copy, Debug)]
enum Storage {
    Dense(Range),
    Formula(Affine),
}
#[derive(Clone, Copy, Debug)]
enum Ends {
    Column(Range),
    Stride(usize),
}
#[derive(Clone, Copy, Debug)]
enum Tags {
    Columns(Range, Range),
    Constant(usize),
}
#[derive(Clone, Copy, Debug)]
enum Range {
    Image(usize),
    Work(usize),
}

impl ValidatedValue<'_> {
    pub fn len(&self) -> usize {
        self.nodes[0].rows
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lane(&self, at: Range, kind: Kind, rows: usize) -> Lane<'_> {
        let (buf, start) = match at {
            Range::Image(i) => (&self.image[..], i),
            Range::Work(i) => (&self.work[..], i),
        };
        let words = if kind == Kind::U8 { rows.div_ceil(8) } else { rows };
        parcel_lane(bytemuck::cast_slice(&buf[start..start + words]), kind, rows)
    }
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
    Ok(std::sync::Arc::new(ValidatedValue::from_words(words?, limits)?))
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
