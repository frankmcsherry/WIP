//! How two sorted values interleave, a column at a time (corgi's `survey_groups`), and where rows
//! of one value fall in ranges of another sorted one (`find`): the same walk, from one class of
//! all rows, or from one class per needle.
//!
//! All rows of both sides start as one class. Each column refines the classes still equal on the
//! columns before it, by a merge of the two sides' keys within each class. The merge gallops: a
//! run of rows from one side, or of equal rows, costs the logarithm of its length. So a class
//! costs in proportion to the runs it splits into, not to its rows, and the work is bounded by
//! the runs reported (at most about twice the smaller side, plus one) times the columns.
//!
//! A refined class's children are the runs and classes it split into, in order; the answer is
//! the tree's leaves, left to right. A level reads its node's rows through position lists: at the
//! top, position `j` is row `j`; inside a sum's lane or at a list position, the positions are
//! built for the open classes alone.

use super::Run;
use crate::col::ColRef;
use crate::heap::{Heap, NodeKind, NONE};
use std::cmp::Ordering;

/// A node of the class tree.
enum Node {
    A(usize, usize),
    B(usize, usize),
    /// Rows `a` and `b`, equal on the columns so far; `kids`, once a column has split it.
    Class { a: (usize, usize), b: (usize, usize), kids: Option<(usize, usize)> },
}

struct Tree(Vec<Node>);

/// A class open at a level: its node, and where its rows start in the level's position lists.
#[derive(Clone, Copy)]
struct Open { node: usize, la: usize, lb: usize }

/// Rows `lo .. hi` of a side.
type Rows = (usize, usize);

/// The position lists of a level, one per side: `None` at the top, where position `j` is row `j`.
type Pos<'p> = Option<(&'p [usize], &'p [usize])>;

impl Tree {
    fn class(&self, c: usize) -> ((usize, usize), (usize, usize)) {
        match self.0[c] { Node::Class { a, b, .. } => (a, b), _ => unreachable!("only a class is open") }
    }

    /// The classes left open under each of `open`. A class's rows lie among its ancestor's
    /// positions in order, so its positions start at the ancestor's plus the rows before it.
    fn leaves(&self, open: &[Open]) -> Vec<Open> {
        let (mut out, mut stack) = (Vec::new(), Vec::new());
        for o in open {
            let (a0, b0) = { let (a, b) = self.class(o.node); (a.0, b.0) };
            stack.push(o.node);
            while let Some(n) = stack.pop() {
                if let Node::Class { a, b, kids } = self.0[n] {
                    match kids {
                        Some((s, e)) => stack.extend((s..e).rev()),
                        None => out.push(Open { node: n, la: o.la + a.0 - a0, lb: o.lb + b.0 - b0 }),
                    }
                }
            }
        }
        out
    }

    fn set_kids(&mut self, c: usize, first: usize) {
        let end = self.0.len();
        if let Node::Class { kids, .. } = &mut self.0[c] { *kids = Some((first, end)); }
    }

    /// For each row of side `a` in class `c`, its range among side `b`'s rows: the rows equal to
    /// it, or the empty range after the rows below it.
    fn found(&self, c: usize, out: &mut [(usize, usize)]) {
        let Node::Class { b: (mut at, _), .. } = self.0[c] else { unreachable!() };
        let mut stack = vec![c];
        while let Some(n) = stack.pop() {
            match self.0[n] {
                Node::B(_, hi) => at = hi,
                Node::A(lo, hi) => out[lo..hi].fill((at, at)),
                Node::Class { kids: Some((s, e)), .. } => stack.extend((s..e).rev()),
                Node::Class { a, b, kids: None } => { out[a.0..a.1].fill(b); at = b.1; }
            }
        }
    }

    /// The leaves, left to right, with runs of one side next to each other joined.
    fn runs(&self) -> Vec<Run> {
        let (mut out, mut stack) = (Vec::new(), vec![0]);
        while let Some(n) = stack.pop() {
            match self.0[n] {
                Node::A(lo, hi) => match out.last_mut() {
                    Some(Run::A(_, end)) if *end == lo => *end = hi,
                    _ => out.push(Run::A(lo, hi)),
                },
                Node::B(lo, hi) => match out.last_mut() {
                    Some(Run::B(_, end)) if *end == lo => *end = hi,
                    _ => out.push(Run::B(lo, hi)),
                },
                Node::Class { kids: Some((s, e)), .. } => stack.extend((s..e).rev()),
                Node::Class { a, b, kids: None } => out.push(Run::Both(a.0, a.1, b.0, b.1)),
            }
        }
        out
    }
}

impl<'a> Heap<'a> {
    /// How nodes `x` and `y`, each sorted, interleave (see the module).
    pub(super) fn survey_nodes(&mut self, x: usize, y: usize) -> Vec<Run> {
        // A column that decides nothing (a unit) leaves the root whole, which would report a side
        // of no rows as equal to the other: those answers are given here.
        match (self.hdrs[x].rows, self.hdrs[y].rows) {
            (0, 0) => Vec::new(),
            (na, 0) => vec![Run::A(0, na)],
            (0, nb) => vec![Run::B(0, nb)],
            (na, nb) => {
                let mut t = Tree(vec![Node::Class { a: (0, na), b: (0, nb), kids: None }]);
                self.survey_level(x, y, None, &[Open { node: 0, la: 0, lb: 0 }], &mut t);
                t.runs()
            }
        }
    }

    /// For each class `(xs, ys)` of `classes`, rows `xs` of node `x` against rows `ys` of node
    /// `y`, each sorted: for each row of `x` there, `out[row]` is the range of `ys` equal to it, or
    /// the empty range where it would go. The classes need not be in any order among themselves.
    pub(super) fn ranges_in(&mut self, x: usize, y: usize, classes: &[(Rows, Rows)], out: &mut [Rows]) {
        let (mut t, mut open) = (Tree(Vec::new()), Vec::new());
        for &(a, b) in classes {
            if a.0 == a.1 { continue; }
            if b.0 == b.1 { out[a.0..a.1].fill(b); continue; }
            open.push(Open { node: t.0.len(), la: a.0, lb: b.0 });
            t.0.push(Node::Class { a, b, kids: None });
        }
        self.survey_level(x, y, None, &open, &mut t);
        for o in &open { t.found(o.node, out); }
    }

    /// Refine the classes `open` by nodes `x` and `y`, read at positions `pos`.
    fn survey_level(&mut self, x: usize, y: usize, pos: Pos, open: &[Open], t: &mut Tree) {
        if open.is_empty() { return; }
        self.flat_node(x);
        self.flat_node(y);
        match (self.hdrs[x].kind, self.hdrs[y].kind) {
            (NodeKind::Leaf { col: a, .. }, NodeKind::Leaf { col: b, .. }) => {
                if a == NONE || b == NONE { return; }
                with_words!(self.col(a), |wa| with_words!(self.col(b), |wb| match pos {
                    None => merge(wa, wb, open, t),
                    Some((p, q)) => merge(|j| wa(p[j]), |j| wb(q[j]), open, t),
                }))
            }
            (NodeKind::Prod { .. }, NodeKind::Prod { .. }) => {
                let (mut fa, mut fb) = (Vec::new(), Vec::new());
                self.fields(x, &mut fa);
                self.fields(y, &mut fb);
                assert_eq!(fa.len(), fb.len(), "survey: product arity");
                // Each field reads the same positions, so a class's positions carry over.
                let mut cur = open.to_vec();
                for (f, g) in fa.into_iter().zip(fb) {
                    if cur.is_empty() { break; }
                    self.survey_level(f, g, pos, &cur, t);
                    cur = t.leaves(&cur);
                }
            }
            (NodeKind::Sum { start: sa, n: k, .. }, NodeKind::Sum { start: sb, .. }) => {
                let (lanes_a, lanes_b): (Vec<usize>, Vec<usize>) = (0..k).map(|l| (self.kids[sa + l], self.kids[sb + l])).unzip();
                // One tag throughout, the same on both sides: row `r` is row `r` of that lane.
                if let (Some(s), Some(u)) = (self.const_tag(x), self.const_tag(y)) {
                    if s == u { return self.survey_level(lanes_a[s], lanes_b[s], pos, open, t); }
                }
                // The tag first, then each lane over the classes in it, at their offsets there.
                let (ra, rb, cur) = rows_of(pos, open, t);
                let (ta, oa) = self.lanes_of(x, &ra);
                let (tb, ob) = self.lanes_of(y, &rb);
                merge(|j| ta[j], |j| tb[j], &cur, t);
                let cur = t.leaves(&cur);
                for l in 0..k {
                    let (mut pa, mut pb, mut lane) = (Vec::new(), Vec::new(), Vec::new());
                    for o in cur.iter().filter(|o| ta[o.la] == l) {
                        let (a, b) = t.class(o.node);
                        lane.push(Open { node: o.node, la: pa.len(), lb: pb.len() });
                        pa.extend_from_slice(&oa[o.la..o.la + a.1 - a.0]);
                        pb.extend_from_slice(&ob[o.lb..o.lb + b.1 - b.0]);
                    }
                    self.survey_level(lanes_a[l], lanes_b[l], Some((&pa, &pb)), &lane, t);
                }
            }
            (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) => {
                let stride = |e: crate::heap::Ends| match e { crate::heap::Ends::Affine(f) if f.a == f.b => Some(f.b), _ => None };
                match (stride(self.ends(x)), stride(self.ends(y))) {
                    // Rows of no elements are all equal; a row of one element is that element.
                    (Some(0), Some(0)) => {}
                    (Some(1), Some(1)) => self.survey_level(ea, eb, pos, open, t),
                    _ => self.survey_lists(x, y, ea, eb, pos, open, t),
                }
            }
            (p, q) => panic!("survey: shape mismatch, {p:?} against {q:?}"),
        }
    }

    /// Lists, lexicographically. A row of leaves is a span of its leaf, and spans order as the
    /// rows do, so lists of leaves are one merge keyed by each row's span, read only where the
    /// merge probes. Other lists go position by position over the classes still equal, the rows
    /// that end at a position first in their class (each a prefix of the rest).
    #[allow(clippy::too_many_arguments)]
    fn survey_lists(&mut self, x: usize, y: usize, ea: usize, eb: usize, pos: Pos, open: &[Open], t: &mut Tree) {
        self.flat_node(ea);
        self.flat_node(eb);
        // (A leaf with no column holds no elements: its rows are all empty, and the positions
        // below compare them by length alone.)
        if let (NodeKind::Leaf { col: a, .. }, NodeKind::Leaf { col: b, .. }) = (self.hdrs[ea].kind, self.hdrs[eb].kind) {
            if a == NONE || b == NONE { return self.survey_positions(x, y, ea, eb, pos, open, t); }
            let (ex, ey, ca, cb) = (self.ends(x), self.ends(y), self.col(a), self.col(b));
            let (ra, rb) = match pos { None => (None, None), Some((p, q)) => (Some(p), Some(q)) };
            let span = |c, e: crate::heap::Ends, rows: Option<&[usize]>, j: usize| {
                let r = rows.map_or(j, |p| p[j]);
                Span(c, e.start(r), e.end(r))
            };
            return merge(|j| span(ca, ex, ra, j), |j| span(cb, ey, rb, j), open, t);
        }
        self.survey_positions(x, y, ea, eb, pos, open, t)
    }

    /// Lists position by position (see [`Heap::survey_lists`]).
    #[allow(clippy::too_many_arguments)]
    fn survey_positions(&mut self, x: usize, y: usize, ea: usize, eb: usize, pos: Pos, open: &[Open], t: &mut Tree) {
        let (ra, rb, mut cur) = rows_of(pos, open, t);
        let (mut sa, mut sb) = (self.spans_of(x, &ra), self.spans_of(y, &rb));
        let mut p = 0;
        loop {
            merge(|j| sa[j].1 - sa[j].0 > p, |j| sb[j].1 - sb[j].0 > p, &cur, t);
            cur = t.leaves(&cur);
            let (mut live, mut pa, mut pb, mut na, mut nb) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for o in &cur {
                let ((a0, a1), (b0, b1)) = t.class(o.node);
                let (ka, kb) = (&sa[o.la..o.la + a1 - a0], &sb[o.lb..o.lb + b1 - b0]);
                // Rows that end here are equal throughout.
                if ka[0].1 - ka[0].0 <= p { continue; }
                live.push(Open { node: o.node, la: pa.len(), lb: pb.len() });
                pa.extend(ka.iter().map(|s| s.0 + p));
                pb.extend(kb.iter().map(|s| s.0 + p));
                na.extend_from_slice(ka);
                nb.extend_from_slice(kb);
            }
            if live.is_empty() { break; }
            self.survey_level(ea, eb, Some((&pa, &pb)), &live, t);
            // The positions were laid out as the spans `na` and `nb`, which the next round reads.
            cur = t.leaves(&live);
            (sa, sb) = (na, nb);
            p += 1;
        }
    }
}

/// Elements `s .. e` of a leaf: one row of a list of leaves, ordered as the row is.
#[derive(Clone, Copy)]
struct Span<'c>(ColRef<'c>, usize, usize);

impl Ord for Span<'_> {
    fn cmp(&self, o: &Self) -> Ordering {
        match (self.0, o.0) {
            // At one storage the elements order as the slices do.
            (ColRef::U8(a), ColRef::U8(b)) => a[self.1..self.2].cmp(&b[o.1..o.2]),
            (ColRef::I64(a), ColRef::I64(b)) => a[self.1..self.2].cmp(&b[o.1..o.2]),
            (a, b) => with_words!(a, |wa| with_words!(b, |wb| (self.1..self.2).map(wa).cmp((o.1..o.2).map(wb)))),
        }
    }
}
impl PartialOrd for Span<'_> { fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) } }
impl PartialEq for Span<'_> { fn eq(&self, o: &Self) -> bool { self.cmp(o).is_eq() } }
impl Eq for Span<'_> {}

/// The rows of the classes `open` at positions `pos`, one list per side, and the classes with
/// their positions in those lists.
fn rows_of(pos: Pos, open: &[Open], t: &Tree) -> (Vec<usize>, Vec<usize>, Vec<Open>) {
    let (mut ra, mut rb, mut out) = (Vec::new(), Vec::new(), Vec::with_capacity(open.len()));
    for o in open {
        let (a, b) = t.class(o.node);
        out.push(Open { node: o.node, la: ra.len(), lb: rb.len() });
        let (ia, ib) = (o.la..o.la + a.1 - a.0, o.lb..o.lb + b.1 - b.0);
        match pos {
            None => { ra.extend(ia); rb.extend(ib); }
            Some((p, q)) => { ra.extend_from_slice(&p[ia]); rb.extend_from_slice(&q[ib]); }
        }
    }
    (ra, rb, out)
}

/// Merge every open class on one key, `ka(j)` and `kb(j)` at positions `j`: a class's children
/// are its runs of one side and its classes of equal keys. A class the key does not split is
/// left as it is, with no children.
fn merge<K: Ord + Copy>(ka: impl Fn(usize) -> K, kb: impl Fn(usize) -> K, open: &[Open], t: &mut Tree) {
    for o in open {
        let ((a0, a1), (b0, b1)) = t.class(o.node);
        let (ea, eb) = (o.la + a1 - a0, o.lb + b1 - b0);
        let (row_a, row_b) = (|i: usize| a0 + i - o.la, |j: usize| b0 + j - o.lb);
        let (mut i, mut j) = (o.la, o.lb);
        let first = t.0.len();
        while i < ea && j < eb {
            let (x, y) = (ka(i), kb(j));
            match x.cmp(&y) {
                Ordering::Less => {
                    let s = i;
                    gallop(&mut i, ea, |k| ka(k) < y);
                    t.0.push(Node::A(row_a(s), row_a(i)));
                }
                Ordering::Greater => {
                    let s = j;
                    gallop(&mut j, eb, |k| kb(k) < x);
                    t.0.push(Node::B(row_b(s), row_b(j)));
                }
                Ordering::Equal => {
                    let (s, u) = (i, j);
                    gallop(&mut i, ea, |k| ka(k) == x);
                    gallop(&mut j, eb, |k| kb(k) == x);
                    t.0.push(Node::Class { a: (row_a(s), row_a(i)), b: (row_b(u), row_b(j)), kids: None });
                }
            }
        }
        if i < ea { t.0.push(Node::A(row_a(i), a1)); }
        if j < eb { t.0.push(Node::B(row_b(j), b1)); }
        if t.0.len() == first + 1 && matches!(t.0[first], Node::Class { .. }) {
            // Equal throughout: the class stays open as it is.
            t.0.pop();
        } else {
            t.set_kids(o.node, first);
        }
    }
}

/// Advance `i` past the positions before `end` where `below` holds, which it does on a prefix:
/// doubling steps, then bisection, so a run of `r` positions costs about `2 log r` probes.
fn gallop(i: &mut usize, end: usize, below: impl Fn(usize) -> bool) {
    let (mut lo, mut hi, mut step) = (*i, *i, 1);
    while hi < end && below(hi) { lo = hi + 1; hi = (hi + step).min(end); step *= 2; }
    while lo < hi { let m = lo + (hi - lo) / 2; if below(m) { lo = m + 1 } else { hi = m } }
    *i = lo;
}
