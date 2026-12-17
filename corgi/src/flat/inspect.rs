//! Inspection for tests: a value as plain vectors ([`Plain`]), and a row as text.

use crate::flat::col::{ColRef, Kind};
use crate::flat::heap::{Heap, NodeKind, MISS, NONE, V};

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
                // A miss is the default: lane 0, at its default.
                let tag = |i: usize| tags.get(i).copied().unwrap_or(0);
                let picked: Vec<usize> = at.iter().map(|&i| tag(i)).collect();
                let lanes = (0..lanes.len()).map(|l| {
                    let offs: Vec<usize> = at.iter().filter(|&&i| tag(i) == l).map(|&i| rank.get(i).copied().unwrap_or(usize::MAX)).collect();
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
    /// The whole value as plain vectors, for comparing results. A route is read by reading its
    /// whole base and picking from it, so `flat_all` first when the base may be large.
    pub(crate) fn plain(&self, v: &V) -> Plain { self.plain_of(v.0) }

    fn plain_of(&self, n: usize) -> Plain {
        let h = self.hdrs[n];
        match h.kind {
            NodeKind::Opaque(_) => unreachable!("no concrete opaque values"),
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
                let (ts, os) = self.tag_columns(n);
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
    pub(crate) fn show_row(&self, v: &V, i: usize) -> String {
        let mut s = String::new();
        self.show_node(v.0, i, &mut s);
        s
    }

    fn show_node(&self, n: usize, i: usize, s: &mut String) {
        use std::fmt::Write;
        // A miss (a route's -1, or a row past the node's) shows as its type's default.
        if !matches!(self.hdrs[n].kind, NodeKind::Select { .. }) && i >= self.hdrs[n].rows { return self.show_default(n, s); }
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => unreachable!("no concrete opaque values"),
            NodeKind::Select { base, positions } => {
                let at = self.positions_of(positions).get(i).copied().unwrap_or(MISS);
                self.show_node(base, at, s)
            }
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

    /// The default of node `n`'s type, as [`Heap::show_node`] shows a row: zero, the empty list,
    /// a product of defaults, a sum's lane 0 at its default.
    fn show_default(&self, n: usize, s: &mut String) {
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => unreachable!("no concrete opaque values"),
            NodeKind::Select { base, .. } => self.show_default(base, s),
            NodeKind::Leaf { kind, .. } => s.push_str(if kind == Kind::F64 { "0.0" } else { "0" }),
            NodeKind::Prod { start, n: k, .. } => {
                s.push('(');
                for (j, &c) in self.kids[start..start + k].iter().enumerate() { if j > 0 { s.push_str(", ") } self.show_default(c, s); }
                s.push(')');
            }
            NodeKind::List { .. } => s.push_str("[]"),
            NodeKind::Sum { start, .. } => { s.push_str("#0 "); self.show_default(self.kids[start], s); }
        }
    }
}
