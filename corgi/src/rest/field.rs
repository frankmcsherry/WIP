use super::*;
use crate::flat::col::key;
use crate::{Scalar, Shape};

/// A borrowed subtree. Child indices are local to their parent.
#[derive(Clone, Copy)]
pub struct Field<'h> {
    pub(super) value: &'h ValidatedValue<'h>,
    pub(super) index: usize,
}

impl ValidatedValue<'_> {
    pub fn root(&self) -> Field<'_> { Field { value: self, index: 0 } }

    /// Original frame when retained. Unaligned input can live entirely in work storage.
    pub fn image(&self) -> Option<&[u8]> { (!self.image.is_empty()).then(|| bytemuck::cast_slice(&self.image[..])) }

    pub fn max_node_rows(&self) -> usize { self.nodes.iter().map(|n| n.rows).max().unwrap() }

    /// Retained bytes for the frame, directory and work buffer, respectively.
    pub fn storage_bytes(&self) -> (usize, usize, usize) {
        let words = match &self.image {
            Cow::Borrowed(xs) => xs.len(),
            Cow::Owned(xs) => xs.capacity(),
        };
        (8 * words, size_of::<Node>() * self.nodes.capacity(), 8 * self.work.capacity())
    }
}

impl<'h> Field<'h> {
    fn node(self) -> Node { self.value.nodes[self.index] }
    pub fn len(self) -> usize { self.node().rows }

    pub fn child(self, i: usize) -> Option<Self> {
        let index = match self.node().kind {
            Data::Prod { first, count } | Data::Sum { first, count, .. } if i < count => first + i,
            Data::List { child, .. } if i == 0 => child,
            _ => return None,
        };
        Some(Self { index, ..self })
    }

    pub fn shape(self) -> Shape {
        let children = |count| (0..count).map(|i| self.child(i).unwrap().shape()).collect();
        match self.node().kind {
            Data::Leaf(Kind::F64, _) => Shape::Float,
            Data::Leaf(..) => Shape::Int,
            Data::Prod { count: 0, .. } => Shape::Unit,
            Data::Prod { count, .. } => Shape::Prod(children(count)),
            Data::Sum { count, .. } => Shape::Sum(children(count)),
            Data::List { .. } => Shape::List(Box::new(self.child(0).unwrap().shape())),
        }
    }

    fn unwrap_singletons(mut self) -> Self {
        while let Data::Prod { first, count: 1 } = self.node().kind {
            self.index = first;
        }
        self
    }

    pub fn dense_i64(self) -> Option<&'h [i64]> {
        let field = self.unwrap_singletons();
        let Data::Leaf(Kind::I64, Storage::Dense(at)) = field.node().kind else { return None };
        Some(field.words(at))
    }

    fn words(self, at: Range) -> &'h [i64] {
        let Lane::I64(xs) = self.value.lane(at, Kind::I64, self.len()) else { unreachable!() };
        xs
    }

    pub fn integers(self) -> Cow<'h, [i64]> {
        let field = self.unwrap_singletons();
        let n = field.len();
        match field.node().kind {
            Data::Leaf(Kind::I64, Storage::Dense(at)) => Cow::Borrowed(field.words(at)),
            Data::Leaf(Kind::U8, Storage::Dense(at)) => {
                let Lane::U8(xs) = field.value.lane(at, Kind::U8, n) else { unreachable!() };
                Cow::Owned(xs.iter().map(|&x| x as i64).collect())
            }
            Data::Leaf(_, Storage::Formula(f)) => Cow::Owned((0..n).map(|i| f.at(i)).collect()),
            _ => panic!("expected integers"),
        }
    }

    pub fn floats(self) -> &'h [f64] {
        let Data::Leaf(Kind::F64, Storage::Dense(at)) = self.node().kind else { panic!("expected floats") };
        let Lane::F64(xs) = self.value.lane(at, Kind::F64, self.len()) else { unreachable!() };
        xs
    }

    pub fn ends(self) -> Cow<'h, [i64]> {
        let n = self.len();
        let Data::List { ends, .. } = self.node().kind else { panic!("expected list") };
        match ends {
            Ends::Stride(k) => Cow::Owned((1..=n).map(|i| (i * k) as i64).collect()),
            Ends::Column(at) => Cow::Borrowed(self.words(at)),
        }
    }

    pub fn tags(self) -> Cow<'h, [u8]> {
        let n = self.len();
        let Data::Sum { tags, .. } = self.node().kind else { panic!("expected sum") };
        match tags {
            Tags::Constant(t) => Cow::Owned(vec![t as u8; n]),
            Tags::Columns(at, _) => {
                let Lane::U8(xs) = self.value.lane(at, Kind::U8, n) else { unreachable!() };
                Cow::Borrowed(xs)
            }
        }
    }

    pub(crate) fn scalar(self) -> Option<Scalar> {
        if self.len() != 1 {
            return None;
        }
        match self.node().kind {
            Data::Leaf(Kind::F64, _) => Some(Scalar::Float(key(self.floats()[0]))),
            Data::Leaf(k, Storage::Dense(at)) => Some(Scalar::Int(self.value.lane(at, k, 1).view().int(0))),
            Data::Leaf(_, Storage::Formula(f)) => Some(Scalar::Int(f.a)),
            _ => None,
        }
    }

    /// A bounded description even for a literal containing a very large list.
    pub(crate) fn preview(self) -> String {
        if self.len() != 1 { return format!("{} rows", self.len()); }
        match self.node().kind {
            Data::Leaf(Kind::F64, _) => format!("{:?}", self.floats()[0]),
            Data::Leaf(..) => self.integers()[0].to_string(),
            Data::Prod { count: 0, .. } => "()".into(),
            Data::Prod { count, .. } => format!("tuple({count} fields)"),
            Data::List { .. } => format!("list({} elements)", self.child(0).unwrap().len()),
            Data::Sum { .. } => format!("sum(tag {})", self.tags()[0]),
        }
    }
}
