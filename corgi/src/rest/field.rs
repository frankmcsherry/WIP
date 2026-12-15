use super::*;
use crate::flat::{
    bridge,
    col::key,
    heap::{Const, Shape as Stored},
};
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

    pub fn shape(self) -> Shape { bridge::corgi_shape(&self.stored_shape()) }

    fn stored_shape(self) -> Stored {
        let children = |count| (0..count).map(|i| self.child(i).unwrap().stored_shape()).collect();
        match self.node().kind {
            Data::Leaf(k, _) => Stored::Leaf(k),
            Data::Prod { count, .. } => Stored::Prod(children(count)),
            Data::Sum { count, .. } => Stored::Sum(children(count)),
            Data::List { .. } => Stored::List(Box::new(self.child(0).unwrap().stored_shape())),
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
        field.ints(field.len())
    }

    fn ints(self, n: usize) -> Cow<'h, [i64]> {
        match self.node().kind {
            Data::Leaf(Kind::I64, Storage::Dense(at)) => Cow::Borrowed(&self.words(at)[..n]),
            Data::Leaf(Kind::U8, Storage::Dense(at)) => {
                let Lane::U8(xs) = self.value.lane(at, Kind::U8, n) else { unreachable!() };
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

    pub fn ends(self) -> Cow<'h, [i64]> { self.list_ends(self.len()) }

    fn list_ends(self, n: usize) -> Cow<'h, [i64]> {
        let Data::List { ends, .. } = self.node().kind else { panic!("expected list") };
        match ends {
            Ends::Stride(k) => Cow::Owned((1..=n).map(|i| (i * k) as i64).collect()),
            Ends::Column(at) => Cow::Borrowed(&self.words(at)[..n]),
        }
    }

    pub fn tags(self) -> Cow<'h, [u8]> { self.sum_tags(self.len()) }

    fn sum_tags(self, n: usize) -> Cow<'h, [u8]> {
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

    pub(crate) fn constant(self) -> Const {
        if matches!(self.node().kind, Data::Prod { count: 0, .. }) {
            return Const::Tuple(vec![]);
        }
        self.constants(1).pop().unwrap()
    }

    /// Compile the required prefix in batches. Each child supplies its rows in
    /// occurrence order, including lanes with no payload in the selected prefix.
    fn constants(self, n: usize) -> Vec<Const> {
        if n == 0 {
            return vec![];
        }
        match self.node().kind {
            Data::Leaf(Kind::F64, _) => self.floats()[..n].iter().copied().map(Const::Float).collect(),
            Data::Leaf(k, _) => self.ints(n).iter().map(|&x| Const::Int(x, k)).collect(),
            Data::Prod { count, .. } => {
                let mut fields: Vec<_> = (0..count).map(|i| self.child(i).unwrap().constants(n).into_iter()).collect();
                (0..n).map(|_| Const::Tuple(fields.iter_mut().map(|f| f.next().unwrap()).collect())).collect()
            }
            Data::List { .. } => {
                let child = self.child(0).unwrap();
                let shape = child.stored_shape();
                let ends = self.list_ends(n);
                let mut values = child.constants(*ends.last().unwrap() as usize).into_iter();
                let mut start = 0;
                ends.iter()
                    .map(|&end| {
                        let items = values.by_ref().take((end - start) as usize).collect();
                        start = end;
                        Const::List(shape.clone(), items)
                    })
                    .collect()
            }
            Data::Sum { count, .. } => {
                let tags = self.sum_tags(n);
                let mut counts = vec![0; count];
                for &t in tags.iter() {
                    counts[t as usize] += 1;
                }
                let Stored::Sum(shapes) = self.stored_shape() else { unreachable!() };
                let mut lanes: Vec<_> = counts
                    .into_iter()
                    .enumerate()
                    .map(|(i, k)| self.child(i).unwrap().constants(k).into_iter())
                    .collect();
                tags.iter()
                    .map(|&t| {
                        let i = t as usize;
                        Const::Sum(shapes.clone(), i, Box::new(lanes[i].next().unwrap()))
                    })
                    .collect()
            }
        }
    }
}
