//! Reading a node at the rows a level names, through the row maps between them (DESIGN.md,
//! "Reading a node at a level's rows").
//!
//! A level names rows of the value it was handed: tied positions, the rows of open classes,
//! pairs. The node it reads is often further down: under a route, in a sum's lane, at a list's
//! position. A [`Path`] is the chain of row maps from the named rows to the node's rows, read at
//! the rows a level reads and at the storage each column has, so that nothing is built per row
//! and nothing is resolved or widened whole.

use crate::flat::col::{IntRef, ColRef};
use crate::flat::heap::{Ends, Heap, NodeKind, MISS};

/// One row map.
#[derive(Clone, Copy)]
pub(crate) enum Step<'h> {
    /// Row `r` is row `at[r]` of a node of `rows` rows: a route's positions, or a sum's lane
    /// offsets. A negative entry, an entry past the node's rows, or a row past the column, is a
    /// miss.
    At(IntRef<'h>, usize),
    /// Row `r` is element `start(r) + p` of a list.
    Pos(Ends<'h>, usize),
}

impl Step<'_> {
    /// The row that named row `r` maps to, or [`MISS`].
    #[inline]
    pub(crate) fn apply(&self, r: usize) -> usize {
        if r == MISS { return MISS; }
        match *self {
            Step::At(c, rows) => {
                if r >= c.len() { return MISS; }
                let x = c.at(r);
                if (x as u64) < rows as u64 { x as usize } else { MISS }
            }
            Step::Pos(e, p) => if r < e.rows() { e.start(r) + p } else { MISS },
        }
    }
}

/// Row maps applied in order, from the rows a level names to the rows of the node it reads. The
/// empty path is the identity.
#[derive(Clone, Default)]
pub(crate) struct Path<'h>(Vec<Step<'h>>);

impl<'h> Path<'h> {
    /// The identity: the named rows are the node's rows.
    pub(crate) fn top() -> Self { Path(Vec::new()) }

    /// This path, then `s`.
    pub(crate) fn then(&self, s: Step<'h>) -> Self {
        let mut steps = Vec::with_capacity(self.0.len() + 1);
        steps.extend_from_slice(&self.0);
        steps.push(s);
        Path(steps)
    }

    /// Whether this is the identity.
    pub(crate) fn is_top(&self) -> bool { self.0.is_empty() }

    /// The node's row for named row `r`, or [`MISS`].
    #[inline]
    pub(crate) fn at(&self, r: usize) -> usize {
        self.0.iter().fold(r, |r, s| s.apply(r))
    }

    /// The node's rows for named rows `rows`, each a row or [`MISS`]: [`Path::at`] for a batch,
    /// with each step's storage matched once rather than once per row.
    pub(crate) fn map(&self, rows: &[usize]) -> Vec<usize> {
        let mut out = rows.to_vec();
        for s in &self.0 {
            match *s {
                Step::At(c, rows) => {
                    let len = c.len();
                    crate::with_ints!(ColRef::Int(c), |q| for r in out.iter_mut() {
                        // `MISS` is past every column, so it stays a miss.
                        *r = if *r < len && (q(*r) as u64) < rows as u64 { q(*r) as usize } else { MISS };
                    });
                }
                Step::Pos(e, p) => { let rows = e.rows(); for r in out.iter_mut() { *r = if *r < rows { e.start(*r) + p } else { MISS }; } }
            }
        }
        out
    }
}

impl<'a> Heap<'a> {
    /// Node `n` read through `path`, looking through a route rather than resolving it: the node
    /// that holds the rows, and the path to it.
    pub(crate) fn through<'h>(&'h self, n: usize, path: &Path<'h>) -> (usize, Path<'h>) {
        match self.hdrs[n].kind {
            NodeKind::Select { base, positions } => (base, path.then(Step::At(self.positions(positions).ints_ref(), self.hdrs[base].rows))),
            _ => (n, path.clone()),
        }
    }

    /// Lane `l` of sum `n` read through `path`: the lane's node, and the path to it through the
    /// sum's offsets. Only rows carrying tag `l` are meaningful there.
    pub(crate) fn lane_through<'h>(&'h self, n: usize, l: usize, path: &Path<'h>) -> (usize, Path<'h>) {
        let NodeKind::Sum { start, offs, .. } = self.hdrs[n].kind else { panic!("a sum expected") };
        let lane = self.kids[start + l];
        let path = match offs.column() {
            // Row `r` of the sum is row `r` of its lane.
            None => path.clone(),
            Some(c) => path.then(Step::At(self.col(c).ints_ref(), self.hdrs[lane].rows)),
        };
        (lane, path)
    }

    /// The tag of sum `n` at its row `r` (lane 0 for a miss, read at its default there).
    #[inline]
    pub(crate) fn tag_at(&self, n: usize, r: usize) -> usize {
        let NodeKind::Sum { tags, .. } = self.hdrs[n].kind else { panic!("a sum expected") };
        if r == MISS || r >= self.hdrs[n].rows { 0 } else { self.col(tags).int(r) as usize }
    }

    /// Position `p` of list `n` read through `path`: the elements' node, and the path to it.
    pub(crate) fn position_through<'h>(&'h self, n: usize, p: usize, path: &Path<'h>) -> (usize, Path<'h>) {
        let NodeKind::List { elems, .. } = self.hdrs[n].kind else { panic!("a list expected") };
        (elems, path.then(Step::Pos(self.ends(n), p)))
    }
}
