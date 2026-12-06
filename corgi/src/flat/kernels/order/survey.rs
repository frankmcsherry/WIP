//! How two sorted values interleave, a column at a time (corgi's `survey_groups`), and where rows
//! of one value fall in ranges of another sorted one (`find`): the same walk, from one class of
//! all rows, or from one class per needle.
//!
//! All rows of both sides start as one class. Each column refines the classes still equal on the
//! columns before it, by a merge of the two sides' keys within each class. The merge gallops: a
//! run of rows from one side, or of equal rows, costs the logarithm of its length. So a class
//! costs in proportion to the runs it splits into, not to its rows, and the work is bounded by
//! the runs reported (at most about twice the smaller side, plus one) times a logarithm and the
//! columns, plus the elements compared (DESIGN.md).
//!
//! A refined class's children are the runs and classes it split into, in order; the answer is
//! the tree's leaves, left to right. A class is a range of top-level rows on each side, since
//! both sides are sorted. A level reads its node at those rows through a [`Path`]: the row maps
//! of the routes, sum lanes and list positions between the top and the node, applied only at the
//! rows a merge probes. Nothing is built per row, and nothing is resolved or widened whole
//! (DESIGN.md, the locality rule).

use super::{zero_word, Run};
use crate::flat::col::ColRef;
use crate::flat::heap::path::Path;
use crate::flat::heap::{Ends, Heap, NodeKind, MISS, NONE};
use std::cmp::Ordering;

/// A node of the class tree.
enum Node {
    A(usize, usize),
    B(usize, usize),
    /// Rows `a` and `b`, equal on the columns so far; `kids`, once a column has split it.
    Class { a: (usize, usize), b: (usize, usize), kids: Option<(usize, usize)> },
}

struct Tree(Vec<Node>);

/// Rows `lo .. hi` of a side.
pub(super) type Rows = (usize, usize);

impl Tree {
    fn class(&self, c: usize) -> (Rows, Rows) {
        match self.0[c] { Node::Class { a, b, .. } => (a, b), _ => unreachable!("only a class is open") }
    }

    /// The classes left open under each of `open`.
    fn leaves(&self, open: &[usize]) -> Vec<usize> {
        let (mut out, mut stack) = (Vec::new(), Vec::new());
        for &o in open {
            stack.push(o);
            while let Some(n) = stack.pop() {
                if let Node::Class { kids, .. } = self.0[n] {
                    match kids {
                        Some((s, e)) => stack.extend((s..e).rev()),
                        None => out.push(n),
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
    /// it, or the empty range after the rows below it. `stack` is scratch.
    fn found(&self, c: usize, out: &mut [(usize, usize)], stack: &mut Vec<usize>) {
        let Node::Class { b: (mut at, _), .. } = self.0[c] else { unreachable!() };
        stack.clear();
        stack.push(c);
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
    pub(super) fn survey_nodes(&self, x: usize, y: usize) -> Vec<Run> {
        // A column that decides nothing (a unit) leaves the root whole, which would report a side
        // of no rows as equal to the other: those answers are given here.
        match (self.hdrs[x].rows, self.hdrs[y].rows) {
            (0, 0) => Vec::new(),
            (na, 0) => vec![Run::A(0, na)],
            (0, nb) => vec![Run::B(0, nb)],
            (na, nb) => {
                let mut t = Tree(vec![Node::Class { a: (0, na), b: (0, nb), kids: None }]);
                self.survey_level(x, y, &Path::top(), &Path::top(), &[0], &mut t);
                t.runs()
            }
        }
    }

    /// For each class `(xs, ys)` of `classes`, rows `xs` of node `x` against rows `ys` of node
    /// `y`, each sorted: for each row of `x` there, `out[row]` is the range of `ys` equal to it, or
    /// the empty range where it would go. The classes need not be in any order among themselves.
    pub(super) fn ranges_in(&self, x: usize, y: usize, classes: &[(Rows, Rows)], out: &mut [Rows]) {
        let (mut t, mut open) = (Tree(Vec::new()), Vec::new());
        for &(a, b) in classes {
            if a.0 == a.1 { continue; }
            if b.0 == b.1 { out[a.0..a.1].fill(b); continue; }
            open.push(t.0.len());
            t.0.push(Node::Class { a, b, kids: None });
        }
        self.survey_level(x, y, &Path::top(), &Path::top(), &open, &mut t);
        let mut stack = Vec::new();
        for &o in &open { t.found(o, out, &mut stack); }
    }

    /// Refine the classes `open` by nodes `x` and `y`, read through paths `pa` and `pb`.
    fn survey_level<'h>(&'h self, x: usize, y: usize, pa: &Path<'h>, pb: &Path<'h>, open: &[usize], t: &mut Tree) {
        if open.is_empty() { return; }
        let ((x, pa), (y, pb)) = (self.through(x, pa), self.through(y, pb));
        match (self.hdrs[x].kind, self.hdrs[y].kind) {
            (NodeKind::Leaf { col: a, kind: ka }, NodeKind::Leaf { col: b, kind: kb }) => {
                // A leaf with no column holds no rows: every row read there is a miss, the
                // default. Two such sides decide nothing; one is a constant against the other.
                if a == NONE && b == NONE { return; }
                let (za, zb) = (zero_word(ka), zero_word(kb));
                if a == NONE || b == NONE {
                    return if a == NONE {
                        with_words!(self.col(b), |wb| merge(|_| za, |j| { let r = pb.at(j); if r == MISS { zb } else { wb(r) } }, open, t))
                    } else {
                        with_words!(self.col(a), |wa| merge(|j| { let r = pa.at(j); if r == MISS { za } else { wa(r) } }, |_| zb, open, t))
                    };
                }
                let (ca, cb) = (self.col(a), self.col(b));
                if pa.is_top() && pb.is_top() {
                    with_words!(ca, |wa| with_words!(cb, |wb| merge(wa, wb, open, t)))
                } else {
                    // A miss reads as the leaf's default, zero.
                    with_words!(ca, |wa| with_words!(cb, |wb| merge(
                        |j| { let r = pa.at(j); if r == MISS { za } else { wa(r) } },
                        |j| { let r = pb.at(j); if r == MISS { zb } else { wb(r) } },
                        open, t)))
                }
            }
            (NodeKind::Prod { start: sa, n: k }, NodeKind::Prod { start: sb, n: kb }) => {
                assert_eq!(k, kb, "survey: product arity");
                // Field by field, each read at the same rows; a nested product refines in turn,
                // which orders as its fields spread out.
                let mut cur = open.to_vec();
                for f in 0..k {
                    if cur.is_empty() { break; }
                    self.survey_level(self.kids[sa + f], self.kids[sb + f], &pa, &pb, &cur, t);
                    cur = t.leaves(&cur);
                }
            }
            (NodeKind::Sum { n: k, .. }, NodeKind::Sum { .. }) => {
                // One tag throughout, the same on both sides, at offsets equal to the rows: row `r`
                // is row `r` of that lane. A miss reads as lane 0, so this holds for tag 0, or
                // where no route can miss (at the top).
                if let (Some(s), Some(u)) = (self.const_tag(x), self.const_tag(y)) {
                    if s == u && (s == 0 || (pa.is_top() && pb.is_top())) {
                        let NodeKind::Sum { start: sa, .. } = self.hdrs[x].kind else { unreachable!() };
                        let NodeKind::Sum { start: sb, .. } = self.hdrs[y].kind else { unreachable!() };
                        return self.survey_level(self.kids[sa + s], self.kids[sb + s], &pa, &pb, open, t);
                    }
                }
                // The tag first, then each lane over the classes of its tag, through the offsets.
                merge(|j| self.tag_at(x, pa.at(j)), |j| self.tag_at(y, pb.at(j)), open, t);
                let cur = t.leaves(open);
                for l in 0..k {
                    let lane: Vec<usize> = crate::flat::kernels::kept(&cur, |&c| self.tag_at(x, pa.at(t.class(c).0.0)) == l);
                    if lane.is_empty() { continue; }
                    let ((lx, la), (ly, lb)) = (self.lane_through(x, l, &pa), self.lane_through(y, l, &pb));
                    self.survey_level(lx, ly, &la, &lb, &lane, t);
                }
            }
            (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) => {
                match (self.ends(x).width(), self.ends(y).width()) {
                    // Rows of no elements are all equal (a miss too, as the empty list).
                    (Some(0), Some(0)) => {}
                    // A row of one element is that element; a miss would read as that element's
                    // default rather than the empty list, so only where no route can miss.
                    (Some(1), Some(1)) if pa.is_top() && pb.is_top() => self.survey_level(ea, eb, &pa, &pb, open, t),
                    _ => self.survey_lists(x, y, ea, eb, &pa, &pb, open, t),
                }
            }
            (p, q) => panic!("survey: shape mismatch, {p:?} against {q:?}"),
        }
    }

    /// Lists, lexicographically. A row of leaves is a span of its leaf, and spans order as the
    /// rows do, so lists of leaves are one merge keyed by each row's span. Other lists go position
    /// by position over the classes still equal: the rows that end at a position first in their
    /// class (each a prefix of the rest), then the elements at that position. Every key is read
    /// through the paths, at the rows the merge probes.
    #[allow(clippy::too_many_arguments)]
    fn survey_lists<'h>(&'h self, x: usize, y: usize, ea: usize, eb: usize, pa: &Path<'h>, pb: &Path<'h>, open: &[usize], t: &mut Tree) {
        let (ex, ey) = (self.ends(x), self.ends(y));
        // A miss reads as the empty list (`Ends::span`).
        // Lists of leaves, read in place. (A leaf is never a route: routing a leaf copies it.)
        if let (NodeKind::Leaf { col: a, .. }, NodeKind::Leaf { col: b, .. }) = (self.hdrs[ea].kind, self.hdrs[eb].kind) {
            // (A leaf with no column holds no elements: its rows are all empty, and compare by
            // length, below.)
            if a != NONE && b != NONE {
                let (ca, cb) = (self.col(a), self.col(b));
                return merge(
                    |j| { let (s, e) = ex.span(pa.at(j)); Span(ca, s, e) },
                    |j| { let (s, e) = ey.span(pb.at(j)); Span(cb, s, e) },
                    open, t);
            }
        }
        let len = |e: Ends, r: usize| { let (s, z) = e.span(r); z - s };
        let mut cur = open.to_vec();
        let mut p = 0;
        while !cur.is_empty() {
            // Rows that end here come first in their class, and are equal to each other.
            merge(|j| len(ex, pa.at(j)) > p, |j| len(ey, pb.at(j)) > p, &cur, t);
            let live: Vec<usize> = crate::flat::kernels::kept(&t.leaves(&cur), |&c| len(ex, pa.at(t.class(c).0.0)) > p);
            if live.is_empty() { break; }
            let ((xa, qa), (yb, qb)) = (self.position_through(x, p, pa), self.position_through(y, p, pb));
            self.survey_level(xa, yb, &qa, &qb, &live, t);
            cur = t.leaves(&live);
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

/// One side of a class at least this many times the other: the small side's keys are searched
/// for in the large side, rather than galloped to one after another. A tuned constant, not a bound
/// (DESIGN.md, "Independent loads"): on a large side far past the caches the search wins from
/// about this ratio, and on sides within 64x of each other the merge wins.
const SEARCH_RATIO: usize = 256;

/// Merge every open class on one key, `ka(i)` and `kb(j)` at top-level rows `i` and `j`: a class's
/// children are its runs of one side and its classes of equal keys. A class the key does not
/// split is left as it is, with no children.
///
/// A class whose one side is many times the other is not merged: each distinct key of the small
/// side is searched for in the large side's rows, the searches of all such classes in batches of
/// independent probes, and the class's children are then read off in order.
fn merge<K: Ord + Copy>(ka: impl Fn(usize) -> K, kb: impl Fn(usize) -> K, open: &[usize], t: &mut Tree) {
    // Which side of a class is searched for in the other, if either: `Some(true)` when `a` is the
    // large side.
    let searched = |((a0, a1), (b0, b1)): (Rows, Rows)| {
        let (na, nb) = (a1 - a0, b1 - b0);
        if na >= nb.saturating_mul(SEARCH_RATIO) { Some(true) } else if nb >= na.saturating_mul(SEARCH_RATIO) { Some(false) } else { None }
    };
    // Each searched class's groups, in order: each distinct key of its small side; and where each
    // searched class's groups end.
    let (mut groups, mut ends): (Vec<Group<K>>, Vec<usize>) = (Vec::new(), Vec::new());
    for &o in open {
        let ((a0, a1), (b0, b1)) = t.class(o);
        let Some(flip) = searched(((a0, a1), (b0, b1))) else { continue };
        let ((s0, s1), big) = if flip { ((b0, b1), (a0, a1)) } else { ((a0, a1), (b0, b1)) };
        let key = |r: usize| if flip { kb(r) } else { ka(r) };
        let mut i = s0;
        while i < s1 {
            let (s, x) = (i, key(i));
            gallop(&mut i, s1, |r| key(r) == x);
            groups.push(Group { x, flip, small: (s, i), big, found: (0, 0) });
        }
        ends.push(groups.len());
    }
    search(&ka, &kb, &mut groups);
    let (mut g, mut ends) = (0, ends.into_iter());
    for &o in open {
        let ((a0, a1), (b0, b1)) = t.class(o);
        let first = t.0.len();
        if let Some(flip) = searched(((a0, a1), (b0, b1))) {
            let g1 = ends.next().unwrap();
            stitch(&groups[g..g1], flip, t);
            g = g1;
        } else {
            merge_class(&ka, &kb, (a0, a1), (b0, b1), t);
        }
        if t.0.len() == first + 1 && matches!(t.0[first], Node::Class { .. }) {
            // Equal throughout: the class stays open as it is.
            t.0.pop();
        } else {
            t.set_kids(o, first);
        }
    }
}

/// The children of a class of rows `a` and `b`, by a galloping merge of their keys: runs of one
/// side, and classes of equal keys. Kept out of line: inlined into `merge` beside the search, the
/// merge's loop measured about 10% slower.
#[inline(never)]
fn merge_class<K: Ord + Copy>(ka: &impl Fn(usize) -> K, kb: &impl Fn(usize) -> K, (a0, a1): Rows, (b0, b1): Rows, t: &mut Tree) {
    let (mut i, mut j) = (a0, b0);
    while i < a1 && j < b1 {
        let (x, y) = (ka(i), kb(j));
        match x.cmp(&y) {
            Ordering::Less => {
                let s = i;
                gallop(&mut i, a1, |k| ka(k) < y);
                t.0.push(Node::A(s, i));
            }
            Ordering::Greater => {
                let s = j;
                gallop(&mut j, b1, |k| kb(k) < x);
                t.0.push(Node::B(s, j));
            }
            Ordering::Equal => {
                let (s, u) = (i, j);
                gallop(&mut i, a1, |k| ka(k) == x);
                gallop(&mut j, b1, |k| kb(k) == x);
                t.0.push(Node::Class { a: (s, i), b: (u, j), kids: None });
            }
        }
    }
    if i < a1 { t.0.push(Node::A(i, a1)); }
    if j < b1 { t.0.push(Node::B(j, b1)); }
}

/// One distinct key `x` of a searched class's small side (`b` if `flip`, else `a`), its rows
/// `small` there, the class's rows `big` of the other side, and `found`, the rows of `big` equal to
/// `x` (empty where `x` would go).
struct Group<K> { x: K, flip: bool, small: Rows, big: Rows, found: Rows }

/// Each group's `found`: sixteen groups at a time, each a binary search for its key from the start
/// of its large side's rows, every halving a select and independent of the other fifteen, so that
/// their loads are in flight together; then the end of the equal rows, galloping from the first.
/// The groups of a class are in key order, so neighbouring searches share the top of their path.
#[inline(never)]
fn search<K: Ord + Copy>(ka: &impl Fn(usize) -> K, kb: &impl Fn(usize) -> K, groups: &mut [Group<K>]) {
    for batch in groups.chunks_mut(16) {
        let n = batch.len();
        let key = |g: &Group<K>, r: usize| if g.flip { ka(r) } else { kb(r) };
        let mut base = [0usize; 16];
        let mut size = [0usize; 16];
        for (l, g) in batch.iter().enumerate() { (base[l], size[l]) = (g.big.0, g.big.1 - g.big.0); }
        // Enough halvings for the longest range; a range already at one row stays where it is.
        let steps = size[..n].iter().map(|&z| usize::BITS - z.leading_zeros()).max().unwrap_or(0);
        for _ in 0..steps {
            for (l, g) in batch.iter().enumerate() {
                let half = size[l] / 2;
                base[l] = std::hint::select_unpredictable(key(g, base[l] + half) < g.x, base[l] + half, base[l]);
                size[l] -= half;
            }
        }
        for (l, g) in batch.iter_mut().enumerate() {
            let lo = base[l] + (key(g, base[l]) < g.x) as usize;
            let mut hi = lo;
            gallop(&mut hi, g.big.1, |r| key(g, r) == g.x);
            g.found = (lo, hi);
        }
    }
}

/// A searched class's children, from its groups in order: the large side's rows below each group
/// as a run, then the group as a class of equal rows, or as a run of the small side where the
/// large side has none equal (joined to the small side's run before it), then the large side's
/// rows after the last group.
fn stitch<K>(groups: &[Group<K>], flip: bool, t: &mut Tree) {
    let Some(g) = groups.first() else { return };
    let (big0, big1) = g.big;
    // Runs of the small side and of the large side, as nodes: `a` is the large side if `flip`.
    let small = |lo, hi| if flip { Node::B(lo, hi) } else { Node::A(lo, hi) };
    let large = |lo, hi| if flip { Node::A(lo, hi) } else { Node::B(lo, hi) };
    let first = t.0.len();
    let mut at = big0;
    for g in groups {
        let (lo, hi) = g.found;
        if lo > at { t.0.push(large(at, lo)); }
        if hi > lo {
            let (a, b) = if flip { ((lo, hi), g.small) } else { (g.small, (lo, hi)) };
            t.0.push(Node::Class { a, b, kids: None });
        } else {
            // A run of the small side right after another (no large rows between) joins it.
            match t.0[first..].last_mut() {
                Some(Node::A(_, end)) if !flip && *end == g.small.0 => *end = g.small.1,
                Some(Node::B(_, end)) if flip && *end == g.small.0 => *end = g.small.1,
                _ => t.0.push(small(g.small.0, g.small.1)),
            }
        }
        at = hi;
    }
    if at < big1 { t.0.push(large(at, big1)); }
}

/// Advance `i` past the positions before `end` where `below` holds, which it does on a prefix:
/// doubling steps, then bisection, so a run of `r` positions costs about `2 log r` probes.
pub(super) fn gallop(i: &mut usize, end: usize, below: impl Fn(usize) -> bool) {
    let (mut lo, mut hi, mut step) = (*i, *i, 1);
    while hi < end && below(hi) { lo = hi + 1; hi = (hi + step).min(end); step *= 2; }
    while lo < hi { let m = lo + (hi - lo) / 2; if below(m) { lo = m + 1 } else { hi = m } }
    *i = lo;
}
