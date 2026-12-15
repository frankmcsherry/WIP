//! Structural Eq and Hash of a whole value. Arrangement row hashes remain in flat.
use super::*;
use std::hash::{Hash, Hasher};

enum Words<'a> {
    Borrowed(&'a [u64]),
    Bytes(&'a [u8]),
    Formula(Affine),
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
            Self::Formula(f) => {
                for (i, d) in buf.iter_mut().enumerate() {
                    *d = f.at(at + i) as u64;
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
            Lane::I64(xs) => Words::Borrowed(bytemuck::cast_slice(xs)),
            Lane::F64(xs) => Words::Borrowed(bytemuck::cast_slice(xs)),
            Lane::U8(xs) => Words::Bytes(xs),
        };
        match node.kind {
            Data::Leaf(k, storage) => (
                ((k == Kind::F64) as u8, n, 0),
                match storage {
                    Storage::Dense(at) => dense(at, k),
                    Storage::Formula(f) => Words::Formula(f),
                },
            ),
            Data::Prod { count, .. } => ((2, n, count), Words::Borrowed(&[])),
            Data::List { ends, .. } => (
                (3, n, 1),
                match ends {
                    Ends::Column(at) => dense(at, Kind::I64),
                    Ends::Stride(k) => Words::Formula(Affine::stride(k, n)),
                },
            ),
            Data::Sum { count, tags, .. } => (
                (4, n, count),
                match tags {
                    Tags::Columns(t, _) => dense(t, Kind::U8),
                    Tags::Constant(t) => Words::Formula(Affine::constant(t as i64, n)),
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
                    (Words::Formula(x), Words::Formula(y)) => x.len == 0 || x.a == y.a && (x.len == 1 || x.b == y.b),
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
