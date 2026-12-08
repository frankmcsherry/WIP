//! Column-wise merger of sorted rows. A level replaces just the tied items in the previous
//! level. The two input cursors are implicit in the counts. Independent ranges (for find,
//! sum lanes and list positions) share one stream, separated by cursor resets.

use super::{zero_word, Run};
use crate::flat::heap::path::Path;
use crate::flat::heap::{Ends, Heap, NodeKind, V, NONE};
use std::cmp::Ordering;

pub(super) type Rows = (usize, usize);
const LEFT: u8 = 0;
const RIGHT: u8 = 1;
const TIED: u8 = 2;
const START: u8 = 3;
const SINGLE: u8 = 4; // Tied(1, 1) needs no count words.

/// The counts of a single survey item. A tied item identifies one common value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Item { Left(usize), Right(usize), Tied(usize, usize) }

/// Columnar survey. An exclusive run has one count. A common value has two, or none for a singleton pair.
/// Counts are normally u32; virtual columns can have more than u32::MAX rows.
#[derive(Default)]
pub struct Items {
    kinds: Vec<u8>,
    counts: Vec<u32>,
    wide: std::collections::HashMap<usize, usize>,
    ties: usize,
    skew: bool,
}

impl Items {
    fn count(&self, i: usize) -> usize {
        let n = self.counts[i];
        if n == u32::MAX { self.wide[&i] } else { n as usize }
    }
    #[cold]
    fn store_wide(&mut self, i: usize, n: usize) -> u32 {
        self.wide.insert(i, n);
        u32::MAX
    }
    fn set(&mut self, i: usize, n: usize) {
        self.counts[i] = if n >= u32::MAX as usize {
            self.store_wide(i, n)
        } else { n as u32 };
    }
    fn push_count(&mut self, n: usize) {
        let i = self.counts.len();
        self.counts.push(0);
        self.set(i, n);
    }
    fn side(&mut self, kind: u8, n: usize) {
        if n == 0 { return; }
        if self.kinds.last() == Some(&kind) {
            let i = self.counts.len() - 1;
            self.set(i, self.count(i) + n);
        } else {
            self.kinds.push(kind);
            self.push_count(n);
        }
    }
    fn pair(&mut self, kind: u8, a: usize, b: usize) {
        if kind == TIED {
            self.ties += 1;
            if a == 1 && b == 1 { self.kinds.push(SINGLE); return; }
            self.skew |= searched(a, b);
        }
        self.kinds.push(kind);
        self.push_count(a);
        self.push_count(b);
    }
    fn group(&mut self, a: Rows, b: Rows) {
        self.pair(START, a.0, b.0);
        match (a.1 - a.0, b.1 - b.0) {
            (n, 0) => self.side(LEFT, n),
            (0, n) => self.side(RIGHT, n),
            (n, m) => self.pair(TIED, n, m),
        }
    }
    fn events(&self) -> impl Iterator<Item = (u8, Rows, Rows)> + '_ {
        let (mut i, mut a, mut b) = (0, 0, 0);
        self.kinds.iter().map(move |&kind| {
            if kind == SINGLE {
                a += 1;
                b += 1;
                return (TIED, (a - 1, a), (b - 1, b));
            }
            let n = self.count(i);
            i += 1;
            let (lo, ro) = (a, b);
            match kind {
                LEFT => a += n,
                RIGHT => b += n,
                _ => {
                    let m = self.count(i);
                    i += 1;
                    if kind == START {
                        (a, b) = (n, m);
                        return (START, (a, a), (b, b));
                    }
                    a += n;
                    b += m;
                }
            }
            (kind, (lo, a), (ro, b))
        })
    }
    /// Counts in input order, without expanding the survey into absolute ranges.
    pub fn iter(&self) -> impl Iterator<Item = Item> + '_ {
        self.events().filter_map(|(k, a, b)| match k {
            LEFT => Some(Item::Left(a.1 - a.0)), RIGHT => Some(Item::Right(b.1 - b.0)),
            TIED => Some(Item::Tied(a.1 - a.0, b.1 - b.0)), _ => None,
        })
    }
    /// Maximal exclusive runs and one range pair per common value, in sorted order.
    pub fn runs(&self) -> impl Iterator<Item = Run> + '_ {
        self.segment_runs().flatten()
    }
    pub(super) fn segment_runs(&self) -> impl Iterator<Item = Option<Run>> + '_ {
        self.events().map(|(k, a, b)| match k {
            LEFT => Some(Run::A(a.0, a.1)),
            RIGHT => Some(Run::B(b.0, b.1)),
            TIED => Some(Run::Both(a.0, a.1, b.0, b.1)),
            _ => None,
        })
    }
    /// Equal ranges in the two inputs. Each has length one on consolidated inputs.
    pub fn intersection(&self) -> impl Iterator<Item = (Rows, Rows)> + '_ {
        self.events().filter_map(|(k, a, b)| (k == TIED).then_some((a, b)))
    }
    fn append(&mut self, k: u8, a: Rows, b: Rows) {
        match k {
            START => self.pair(START, a.0, b.0),
            LEFT => self.side(LEFT, a.1 - a.0),
            RIGHT => self.side(RIGHT, b.1 - b.0),
            _ => self.pair(TIED, a.1 - a.0, b.1 - b.0),
        }
    }
    fn refine(&mut self, mut split: impl FnMut(Rows, Rows, &mut Items)) {
        let mut out = Items::default();
        out.kinds.reserve(self.kinds.len());
        out.counts.reserve(self.counts.len());
        for (k, a, b) in self.events() {
            if k == TIED { split(a, b, &mut out); } else { out.append(k, a, b); }
        }
        *self = out;
    }

    /// Partition the tied classes once, refine each lane in a batch, then splice the answers
    /// back in parent order. `None` leaves a class alone (lists already ended at this position).
    fn lanes(&mut self, n: usize, lane: impl Fn(usize) -> Option<usize>,
             mut descend: impl FnMut(usize, &mut Items)) {
        let mut batches: Vec<_> = (0..n).map(|_| Items::default()).collect();
        for (a, b) in self.intersection() {
            if let Some(l) = lane(a.0) { batches[l].group(a, b); }
        }
        if batches.iter().all(|s| s.ties == 0) { return; }
        for (l, s) in batches.iter_mut().enumerate() { if s.ties > 0 { descend(l, s); } }
        let mut answers: Vec<_> = batches.iter().map(|s| s.events().peekable()).collect();
        self.refine(|a, b, out| {
            if let Some(l) = lane(a.0) {
                let answer = &mut answers[l];
                debug_assert_eq!(answer.peek().map(|e| e.0), Some(START));
                answer.next();
                while let Some((k, a, b)) = answer.next_if(|e| e.0 != START) { out.append(k, a, b); }
            } else { out.append(TIED, a, b); }
        });
    }

    /// Only unfinished list prefixes advance to the next position. A saved stream marks
    /// the ties it handed forward; draining the streams in order copies each item once.
    fn positions(&mut self, step: impl Fn(usize, &mut Items), more: impl Fn(usize, Rows, Rows) -> bool) {
        let mut active = std::mem::take(self);
        let mut levels = Vec::new();
        for p in 0.. {
            step(p, &mut active);
            let live: Vec<_> = active.intersection().map(|(a, b)| more(p, a, b)).collect();
            if !live.contains(&true) {
                if levels.is_empty() { *self = active; return; }
                levels.push((active, live));
                break;
            }
            // No split or termination: reuse the same groups for the next position.
            if !live.contains(&false) && active.kinds.chunks(2).all(|c| matches!(c, [START, TIED | SINGLE])) { continue; }
            let mut next = Items::default();
            for ((a, b), &keep) in active.intersection().zip(&live) { if keep { next.group(a, b); } }
            levels.push((active, live));
            active = next;
        }
        let mut cursors: Vec<_> = levels.iter().map(|(s, m)| (s.events().peekable(), m.iter())).collect();
        let mut depth = 0;
        loop {
            let (events, live) = &mut cursors[depth];
            if depth > 0 && events.peek().is_none_or(|e| e.0 == START) { depth -= 1; continue; }
            let Some((k, a, b)) = events.next() else { break };
            if k == TIED && *live.next().unwrap() {
                depth += 1;
                cursors[depth].0.next(); // the child's cursor reset
            } else { self.append(k, a, b); }
        }
    }
}

impl Heap<'_> {
    /// Survey two sorted values without materializing a range tuple for every item.
    pub fn survey_items(&self, a: &V, b: &V) -> Items {
        self.survey_ranges(a.0, b.0, &[((0, self.rows(a)), (0, self.rows(b)))])
    }

    pub(super) fn survey_ranges(&self, x: usize, y: usize, classes: &[(Rows, Rows)]) -> Items {
        let mut items = Items::default();
        for &(a, b) in classes { items.group(a, b); }
        self.survey_level(x, y, &Path::top(), &Path::top(), &mut items);
        items
    }

    pub(super) fn ranges_in(&self, x: usize, y: usize, classes: &[(Rows, Rows)], out: &mut [Rows]) {
        let items = self.survey_ranges(x, y, classes);
        for (k, a, b) in items.events() {
            if k == LEFT || k == TIED { out[a.0..a.1].fill(b); }
        }
    }

    fn survey_level<'h>(&'h self, x: usize, y: usize, pa: &Path<'h>, pb: &Path<'h>, items: &mut Items) {
        if items.ties == 0 { return; }
        let ((x, pa), (y, pb)) = (self.through(x, pa), self.through(y, pb));
        match (self.hdrs[x].kind, self.hdrs[y].kind) {
            (NodeKind::Leaf { col: a, kind: ka }, NodeKind::Leaf { col: b, kind: kb }) => {
                // An empty leaf has no column. Any path into it reads the default.
                let col = |id| if id == NONE { crate::flat::col::ColRef::U8(&[]) } else { self.col(id) };
                let (ca, cb) = (col(a), col(b));
                let (za, zb) = (zero_word(ka), zero_word(kb));
                if pa.is_top() && pb.is_top() {
                    with_words!(ca, |wa| with_words!(cb, |wb| merge(wa, wb, items)))
                } else {
                    // A miss reads as the leaf's default, zero.
                    with_words!(ca, |wa| with_words!(cb, |wb| merge(
                        |j| { let r = pa.at(j); if r >= ca.len() { za } else { wa(r) } },
                        |j| { let r = pb.at(j); if r >= cb.len() { zb } else { wb(r) } },
                        items)))
                }
            }
            (NodeKind::Prod { start: sa, n }, NodeKind::Prod { start: sb, n: m }) => {
                assert_eq!(n, m, "survey: product arity");
                let (mut left, mut right) = (Vec::new(), Vec::new());
                self.fields(x, &mut left);
                self.fields(y, &mut right);
                // A route can hide a product on just one side. Retain the common field
                // boundaries there, so the two paths enter that product together.
                let routed_product = |&id: &usize| matches!(self.hdrs[id].kind,
                    NodeKind::Select { base, .. } if matches!(self.hdrs[base].kind, NodeKind::Prod { .. }));
                let (left, right) = if left.iter().chain(&right).any(routed_product) {
                    (&self.kids[sa..sa + n], &self.kids[sb..sb + m])
                } else { (&left[..], &right[..]) };
                for (&a, &b) in left.iter().zip(right) {
                    if items.ties == 0 { break; }
                    self.survey_level(a, b, &pa, &pb, items);
                }
            }
            (NodeKind::Sum { n: k, .. }, NodeKind::Sum { .. }) => {
                if let (Some(s), Some(u)) = (self.const_tag(x), self.const_tag(y)) {
                    if s == u && (s == 0 || (pa.is_top() && pb.is_top())) {
                        let NodeKind::Sum { start: sa, .. } = self.hdrs[x].kind else { unreachable!() };
                        let NodeKind::Sum { start: sb, .. } = self.hdrs[y].kind else { unreachable!() };
                        return self.survey_level(self.kids[sa + s], self.kids[sb + s], &pa, &pb, items);
                    }
                }
                merge(|j| self.tag_at(x, pa.at(j)), |j| self.tag_at(y, pb.at(j)), items);
                items.lanes(k, |a| Some(self.tag_at(x, pa.at(a))), |l, group| {
                    let ((lx, la), (ly, lb)) = (self.lane_through(x, l, &pa), self.lane_through(y, l, &pb));
                    self.survey_level(lx, ly, &la, &lb, group);
                });
            }
            (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) => {
                let (ex, ey) = (self.ends(x), self.ends(y));
                match (ex.width(), ey.width()) {
                    (Some(0), Some(0)) => return,
                    (Some(1), Some(1)) if pa.is_top() && pb.is_top() =>
                        return self.survey_level(ea, eb, &pa, &pb, items),
                    _ => {}
                }
                let len = |e: Ends, r| { let (a, b) = e.span(r); b - a };
                items.positions(|p, group| {
                    let live = |j| len(ex, pa.at(j)) > p;
                    let (xa, qa) = self.position_through(x, p, &pa);
                    let (yb, qb) = self.position_through(y, p, &pb);
                    let descend = |group: &mut Items| self.survey_level(xa, yb, &qa, &qb, group);
                    if group.intersection().all(|(a, b)| live(a.0) && len(ey, pb.at(b.0)) > p) {
                        descend(group);
                    } else {
                        merge(live, |j| len(ey, pb.at(j)) > p, group);
                        group.lanes(1, |j| live(j).then_some(0), |_, g| descend(g));
                    }
                }, |p, a, b| len(ex, pa.at(a.1 - 1)) > p + 1 || len(ey, pb.at(b.1 - 1)) > p + 1);
            }
            (p, q) => panic!("survey: shape mismatch, {p:?} against {q:?}"),
        }
    }
}

/// Rank runs within each still-tied pair of ranges. Each gallop starts after a known match.
fn merge<K: Ord + Copy>(ka: impl Fn(usize) -> K, kb: impl Fn(usize) -> K, items: &mut Items) {
    // Sorted endpoints certify a whole tied range. An uninformative column leaves the
    // item buffers in place, even if it was reached through a lane or a list position.
    if items.intersection().all(|((i, ei), (j, ej))| {
        let x = ka(i);
        x == kb(j) && (ei - i == 1 || x == ka(ei - 1)) && (ej - j == 1 || x == kb(ej - 1))
    }) { return; }
    // Keep independent searches across *all* skewed classes in flight, including find's
    // one-needle ranges. Ordinary merges need neither the probe array nor this extra pass.
    let mut groups = Vec::new();
    if items.skew {
        for (a, b) in items.intersection() {
            if !searched(a.1 - a.0, b.1 - b.0) { continue; }
            let flip = a.1 - a.0 > b.1 - b.0;
            let ((mut i, end), big) = if flip { (b, a) } else { (a, b) };
            let key = |i| if flip { kb(i) } else { ka(i) };
            while i < end {
                let (start, x) = (i, key(i));
                i += 1;
                gallop(&mut i, end, |j| key(j) == x);
                groups.push(Group { x, flip, small: (start, i), big, found: (0, 0) });
            }
        }
        search(&ka, &kb, &mut groups);
    }
    let mut groups = groups.into_iter();
    items.refine(|(mut i, ei), (mut j, ej), out| {
        if ei - i == 1 && ej - j == 1 {
            match ka(i).cmp(&kb(j)) {
                Ordering::Less => { out.side(LEFT, 1); out.side(RIGHT, 1); }
                Ordering::Greater => { out.side(RIGHT, 1); out.side(LEFT, 1); }
                Ordering::Equal => out.pair(TIED, 1, 1),
            }
            return;
        }
        if searched(ei - i, ej - j) {
            let flip = ei - i > ej - j;
            let ((mut s, end), (mut at, z)) = if flip { ((j, ej), (i, ei)) } else { ((i, ei), (j, ej)) };
            let (small, large) = if flip { (RIGHT, LEFT) } else { (LEFT, RIGHT) };
            while s < end {
                let g = groups.next().unwrap();
                let (lo, hi) = g.found;
                out.side(large, lo - at);
                let (n, m) = (g.small.1 - s, hi - lo);
                if m == 0 { out.side(small, n); } else if flip { out.pair(TIED, m, n); } else { out.pair(TIED, n, m); }
                (s, at) = (g.small.1, hi);
            }
            out.side(large, z - at);
            return;
        }
        while i < ei && j < ej {
            let (a, b) = (ka(i), kb(j));
            let (si, sj) = (i, j);
            match a.cmp(&b) {
                Ordering::Less => {
                    i += 1;
                    gallop(&mut i, ei, |r| ka(r) < b);
                    out.side(LEFT, i - si);
                }
                Ordering::Greater => {
                    j += 1;
                    gallop(&mut j, ej, |r| kb(r) < a);
                    out.side(RIGHT, j - sj);
                }
                Ordering::Equal => {
                    i += 1;
                    j += 1;
                    gallop(&mut i, ei, |r| ka(r) == a);
                    gallop(&mut j, ej, |r| kb(r) == b);
                    out.pair(TIED, i - si, j - sj);
                }
            }
        }
        out.side(LEFT, ei - i);
        out.side(RIGHT, ej - j);
    });
}

/// The existing independent-load crossover (flat/DESIGN.md).
fn searched(a: usize, b: usize) -> bool { a / 256 >= b || b / 256 >= a }

/// One distinct small-side key, its rows, its search interval and its equal range.
struct Group<K> { x: K, flip: bool, small: Rows, big: Rows, found: Rows }

/// Sixteen independent lower-bound searches at once, followed by gallops to the end of each equal range.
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

/// Advance `i` past the positions before `end` where `below` holds, which it does on a prefix:
/// doubling steps, then bisection, so a run of `r` positions costs about `2 log r` probes.
pub(super) fn gallop(i: &mut usize, end: usize, below: impl Fn(usize) -> bool) {
    let (mut lo, mut hi, mut step) = (*i, *i, 1);
    while hi < end && below(hi) { lo = hi + 1; hi = hi.saturating_add(step).min(end); step = step.saturating_mul(2); }
    while lo < hi { let m = lo + (hi - lo) / 2; if below(m) { lo = m + 1 } else { hi = m } }
    *i = lo;
}
