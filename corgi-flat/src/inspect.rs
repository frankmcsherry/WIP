//! Inspection, for tests and the harness: a value as plain vectors ([`Plain`]), and a row as text.

use crate::col::{ColRef, Kind};
use crate::heap::{Heap, NodeKind, NONE, V};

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

impl<'a> Heap<'a> {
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
                    ColRef::Affine(f) => Plain::Ints(f.to_vec()),
                },
            },
            NodeKind::Prod { start, n } => Plain::Tuple(self.kids[start..start + n].iter().map(|&k| self.plain_of(k)).collect()),
            NodeKind::List { elems, .. } => {
                Plain::List(self.ends(n).to_vec(), Box::new(self.plain_of(elems)))
            }
            NodeKind::Sum { start, n: k, .. } => {
                // Canonical form: each row's tag, and each lane's payload rows in row order.
                let (ts, os) = self.lanes_of(n, &(0..h.rows).collect::<Vec<_>>());
                let at: Vec<(usize, usize)> = ts.into_iter().zip(os).collect();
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
                ColRef::Affine(f) => write!(s, "{}", f.at(i)).unwrap(),
            },
            NodeKind::Prod { start, n: k, .. } => {
                s.push('(');
                for (j, &c) in self.kids[start..start + k].iter().enumerate() { if j > 0 { s.push_str(", ") } self.show_node(c, i, s); }
                s.push(')');
            }
            NodeKind::List { elems, .. } => {
                // Display goes a row at a time.
                let (a, z) = self.spans_of(n, &[i])[0];
                s.push('[');
                for (j, e) in (a..z).enumerate() { if j > 0 { s.push_str(", ") } self.show_node(elems, e, s); }
                s.push(']');
            }
            NodeKind::Sum { start, .. } => {
                let (ls, ws) = self.lanes_of(n, &[i]);
                let (l, w) = (ls[0], ws[0]);
                write!(s, "#{l} ").unwrap();
                self.show_node(self.kids[start + l], w, s);
            }
        }
    }
}
