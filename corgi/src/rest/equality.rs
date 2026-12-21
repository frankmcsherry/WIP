//! Structural Eq and Hash of a whole value. Arrangement row hashes remain in flat.
use super::*;
use std::hash::{Hash, Hasher};

enum Words<'a> {
    Borrowed(&'a [u64]),
    Bytes(&'a [u8]),
    /// Integers at another width or base, read as words a block at a time.
    Ints(crate::flat::col::IntRef<'a>),
    /// Controls that step from their position: list ends of rows of one length, a constant tag.
    Steps { a: i64, b: i64, len: usize },
}

impl Words<'_> {
    fn block<'a>(&'a self, at: usize, buf: &'a mut [u64]) -> &'a [u64] {
        let end = at + buf.len();
        match self {
            Self::Borrowed(s) => return &s[at..end],
            Self::Bytes(s) => {
                for (d, &b) in buf.iter_mut().zip(&s[at..end]) {
                    *d = b as u64;
                }
            }
            Self::Ints(r) => {
                for (i, d) in buf.iter_mut().enumerate() {
                    *d = r.at(at + i) as u64;
                }
            }
            &Self::Steps { a, b, .. } => {
                for (i, d) in buf.iter_mut().enumerate() {
                    *d = (a + b * (at + i) as i64) as u64;
                }
            }
        }
        buf
    }
}

impl ValidatedValue<'_> {
    fn logical(&self, node: Node) -> ((u8, usize, usize), Words<'_>) {
        let n = node.rows;
        let dense = |at, k| match self.lane(at, k, n) {
            Lane::Int(r) => match (r.as_i64s(), r.as_bytes()) {
                (Some(xs), _) => Words::Borrowed(bytemuck::cast_slice(xs)),
                (_, Some(xs)) => Words::Bytes(xs),
                _ => Words::Ints(r),
            },
            Lane::F64(xs) => Words::Borrowed(bytemuck::cast_slice(xs)),
        };
        match node.kind {
            Data::Leaf(k, storage) => (
                ((k == Lay::Float) as u8, n, 0),
                match storage {
                    Storage::Dense(at) => dense(at, k),
                },
            ),
            Data::Prod { count, .. } => ((2, n, count), Words::Borrowed(&[])),
            Data::List { ends, .. } => (
                (3, n, 1),
                match ends {
                    Ends::Column(at) => dense(at, Lay::WORDS),
                    Ends::Stride(k) => Words::Steps { a: k as i64, b: k as i64, len: n },
                },
            ),
            Data::Sum { count, tags, .. } => (
                (4, n, count),
                match tags {
                    Tags::Columns(t, _) => dense(t, Lay::BYTES),
                    Tags::Constant(t) => Words::Steps { a: t as i64, b: 0, len: n },
                },
            ),
        }
    }
}

const BLOCK: usize = 256;

impl PartialEq for ValidatedValue<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.nodes.len() == other.nodes.len()
            && self.nodes.iter().zip(&other.nodes).all(|(&x, &y)| {
                let (a, l) = self.logical(x);
                let (b, r) = other.logical(y);
                if a != b {
                    return false;
                }
                match (&l, &r) {
                    (Words::Borrowed(x), Words::Borrowed(y)) => x == y,
                    (Words::Bytes(x), Words::Bytes(y)) => x == y,
                    (Words::Steps { a, b, len }, Words::Steps { a: c, b: d, .. }) => *len == 0 || a == c && (*len == 1 || b == d),
                    _ => (0..x.rows).step_by(BLOCK).all(|i| {
                        let n = (x.rows - i).min(BLOCK);
                        l.block(i, &mut [0; BLOCK][..n]) == r.block(i, &mut [0; BLOCK][..n])
                    }),
                }
            })
    }
}
impl Eq for ValidatedValue<'_> {}

impl Hash for ValidatedValue<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.nodes.len().hash(state);
        for &node in &self.nodes {
            let (shape, w) = self.logical(node);
            shape.hash(state);
            if matches!(node.kind, Data::Prod { .. }) {
                continue;
            }
            let mut buf = [0; BLOCK];
            for i in (0..node.rows).step_by(BLOCK) {
                let n = (node.rows - i).min(BLOCK);
                state.write(bytemuck::cast_slice(w.block(i, &mut buf[..n])));
            }
        }
    }
}
