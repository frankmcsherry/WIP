//! How two sorted values interleave, a column at a time (corgi's `survey_groups`), and where rows
//! of one value fall in ranges of another sorted one (`find`): the same walk, from one class of
//! all rows, or from a class for each pair of needle and haystack lists.
//!
//! All rows of both sides start as one class. Each column refines the classes still equal on the
//! columns before it, by a merge of the two sides' keys within each class. The merge gallops: a
//! run of rows from one side, or of equal rows, costs the logarithm of its length. So a class
//! costs in proportion to the runs it splits into, not to its rows, and the work is bounded by
//! the runs reported (at most about twice the smaller side, plus one) times a logarithm and the
//! columns, plus the elements compared (DESIGN.md).
//!
//! A class is a range of top-level rows on each side. A level reads its node through a
//! [`Path`], following routes, sum lanes and list positions at the rows a merge probes.
//! The item stream holds the exclusive runs and common classes in order. Refining a field
//! replaces only its common classes. Independent ranges for find, lanes and list positions
//! share a stream with cursor resets. Their known endpoints can be read in one batch.

use super::{zero_word, Run};
use crate::flat::col::{key, ColRef};
use crate::flat::heap::path::Path;
use crate::flat::heap::{Bounds, Ends, Heap, Interleave, NodeKind, V, MISS, NONE};
use std::cmp::Ordering;

pub(super) type Rows = (usize, usize);
// Inline items carry the two membership bits and six bits of length minus one.
// With all six length bits set, the count column holds one exclusive length or both tied lengths.
// A reset has neither membership bit and stores the two absolute input cursors.
const LEFT: u8 = Interleave::LEFT;
const RIGHT: u8 = Interleave::RIGHT;
const TIED: u8 = Interleave::BOTH;
const START: u8 = 0;
const SINGLE: u8 = TIED;
const WIDE: u8 = 252;
const RESET: u8 = WIDE | START;
const COMMON: u8 = WIDE | TIED;

/// The counts of a single survey item. A tied item identifies one common value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Item { Left(usize), Right(usize), Tied(usize, usize) }

/// Columnar survey. Short exclusive runs and equal-length ties occupy one byte. Other items carry counts.
/// Counts are normally u32; virtual columns can have more than u32::MAX rows.
#[derive(Default)]
pub struct Items {
    kinds: Vec<u8>,
    counts: Vec<u32>,
    wide: std::collections::HashMap<usize, usize>,
    ties: usize,
    skew: bool,
    repeated_match: bool,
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
    fn word(&mut self, i: usize, n: usize) -> u32 {
        if n >= u32::MAX as usize { self.store_wide(i, n) } else { n as u32 }
    }
    fn push_count(&mut self, n: usize) {
        let word = self.word(self.counts.len(), n);
        self.counts.push(word);
    }
    fn side(&mut self, kind: u8, n: usize) {
        if n == 0 { return; }
        if let Some(last) = self.kinds.last_mut().filter(|k| **k & 3 == kind) {
            if *last >= WIDE {
                let i = self.counts.len() - 1;
                self.counts[i] = self.word(i, self.count(i) + n);
                return;
            }
            let len = usize::from(*last >> 2) + 1 + n;
            if len <= 63 { *last = ((len as u8 - 1) << 2) | kind; return; }
            *last = WIDE | kind;
            self.push_count(len);
            return;
        }
        self.exclusive(kind, n);
    }
    // A whole exclusive range following a different kind.
    fn exclusive(&mut self, kind: u8, n: usize) {
        if n <= 63 { self.kinds.push(((n as u8 - 1) << 2) | kind); } else {
            self.kinds.push(WIDE | kind);
            self.push_count(n);
        }
    }
    fn reset(&mut self, a: usize, b: usize) {
        self.kinds.push(RESET);
        self.push_count(a);
        self.push_count(b);
    }
    fn tied(&mut self, a: usize, b: usize) {
        self.ties += 1;
        if a == 1 && b == 1 { self.kinds.push(SINGLE); return; }
        self.repeated_match = true;
        if a == b && a <= 63 { self.kinds.push(((a as u8 - 1) << 2) | TIED); return; }
        self.skew |= searched(a, b);
        self.kinds.push(COMMON);
        self.push_count(a);
        self.push_count(b);
    }
    /// A pair of singleton prefixes either stays tied or emits one row from each side.
    fn singleton(&mut self, order: Ordering) {
        if order == Ordering::Equal { self.tied(1, 1); return; }
        let first = if order == Ordering::Greater { RIGHT } else { LEFT };
        self.side(first, 1);
        self.kinds.push(first ^ TIED);
    }

    fn refine_singletons(&mut self, cmp: impl Fn(usize, usize) -> Ordering) -> bool {
        // A single segment of shared singletons has no stored counts after the two
        // starting offsets. Rank contiguous pairs directly, each by one comparison.
        if !self.repeated_match && self.kinds.len() == self.ties + 1 && self.counts.len() == 2 {
            let (a, b, n) = (self.count(0), self.count(1), self.ties);
            let first = (0..n).find(|&q| cmp(a + q, b + q) != Ordering::Equal);
            if let Some(q) = first {
                self.kinds.truncate(q + 1);
                self.ties = q;
                self.kinds.reserve(2 * (n - q));
                for i in q..n { self.singleton(cmp(a + i, b + i)); }
            }
            return true;
        }
        false
    }
    fn push_singletons(&mut self, n: usize) {
        self.kinds.resize(self.kinds.len() + n, SINGLE);
        self.ties += n;
    }
    fn last_kind(&self) -> Option<u8> { self.kinds.last().map(|tag| tag & 3) }
    fn group(&mut self, a: Rows, b: Rows) {
        self.reset(a.0, b.0);
        match (a.1 - a.0, b.1 - b.0) {
            (n, 0) => self.side(LEFT, n),
            (0, n) => self.side(RIGHT, n),
            (n, m) => self.tied(n, m),
        }
    }
    fn events(&self) -> impl Iterator<Item = (u8, Rows, Rows)> + '_ {
        let (mut i, mut a, mut b) = (0, 0, 0);
        self.kinds.iter().map(move |&kind| {
            if kind < WIDE && kind & 3 == TIED {
                let n = usize::from(kind >> 2) + 1;
                a += n;
                b += n;
                return (TIED, (a - n, a), (b - n, b));
            }
            let n = if kind < WIDE { usize::from(kind >> 2) + 1 } else {
                i += 1;
                self.count(i - 1)
            };
            let kind = kind & 3;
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
    /// Remove the final exclusive run from a single survey, leaving its input rows untouched.
    pub(super) fn pop_suffix(&mut self, na: usize, nb: usize) -> Option<Run> {
        let &tag = self.kinds.last()?;
        let side = tag & 3;
        if side != LEFT && side != RIGHT { return None; }
        let n = if tag < WIDE { usize::from(tag >> 2) + 1 } else {
            let last = self.counts.len() - 1;
            let n = self.count(last);
            if self.counts.pop() == Some(u32::MAX) { self.wide.remove(&last); }
            n
        };
        self.kinds.pop();
        Some(if side == LEFT { Run::A(na - n, na) } else { Run::B(nb - n, nb) })
    }
    /// Convert the single, consolidated survey to the writer's two membership bits per row.
    pub(super) fn interleave(&self) -> Interleave {
        assert!(!self.repeated_match, "merge: unconsolidated tied rows");
        let mut plan = Interleave::with_capacity(self.kinds.len());
        let Some((&first, tags)) = self.kinds.split_first() else { return plan };
        debug_assert_eq!(first, RESET);
        let mut i = 2; // counts of the initial cursor reset
        let mut scratch = [0u8; 64 * 32 + 8];
        let mut short_runs = |plan: &mut Interleave, tags: &[u8], max| {
            if max < 4 {
                plan.append_codes(tags);
            } else if max < 128 {
                let mut end = 0;
                for &tag in tags {
                    let n = usize::from(tag >> 2) + 1;
                    scratch[end..end + 8].fill(tag & 3);
                    if n > 8 { scratch[end + 8..end + n].fill(tag & 3); }
                    end += n;
                }
                for word in scratch[..end].chunks(64) { plan.append_codes(word); }
            } else {
                for &tag in tags {
                    plan.push(tag & 3, usize::from(tag >> 2) + 1);
                }
            }
        };
        for block in tags.chunks(64) {
            let max = *block.iter().max().unwrap();
            if max < WIDE { short_runs(&mut plan, block, max); continue; }
            for run in block.chunk_by(|a, b| (*a < WIDE) == (*b < WIDE)) {
                if run[0] < WIDE { short_runs(&mut plan, run, *run.iter().max().unwrap()); }
                else {
                    for &tag in run {
                        debug_assert!(matches!(tag & 3, LEFT | RIGHT));
                        plan.push(tag & 3, self.count(i));
                        i += 1;
                    }
                }
            }
        }
        plan
    }

    pub(super) fn has_matches(&self) -> bool { self.ties > 0 }
    /// Counts in input order, without expanding the survey into absolute ranges.
    pub fn iter(&self) -> impl Iterator<Item = Item> + '_ {
        self.events().filter_map(|(k, a, b)| match k {
            LEFT => Some(Item::Left(a.1 - a.0)), RIGHT => Some(Item::Right(b.1 - b.0)),
            TIED => Some(Item::Tied(a.1 - a.0, b.1 - b.0)), _ => None,
        })
    }
    /// Maximal exclusive runs and one range pair per common value, in sorted order.
    pub fn runs(&self) -> impl Iterator<Item = Run> + '_ {
        self.events().filter_map(|(k, a, b)| match k {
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
            START => self.reset(a.0, b.0),
            LEFT => self.side(LEFT, a.1 - a.0),
            RIGHT => self.side(RIGHT, b.1 - b.0),
            _ => self.tied(a.1 - a.0, b.1 - b.0),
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
    /// back in parent order. Each tied class has one lane or `MISS` if its list has ended.
    fn lanes(&mut self, n: usize, lanes: &[usize],
             mut descend: impl FnMut(usize, &mut Items)) {
        let mut batches: Vec<_> = (0..n).map(|_| Items::default()).collect();
        debug_assert_eq!(self.ties, lanes.len());
        for ((a, b), &lane) in self.intersection().zip(lanes) {
            if lane != MISS { batches[lane].group(a, b); }
        }
        if batches.iter().all(|s| s.ties == 0) { return; }
        for (l, s) in batches.iter_mut().enumerate() { if s.ties > 0 { descend(l, s); } }
        let mut answers: Vec<_> = batches.iter().map(|s| s.events().peekable()).collect();
        let mut lanes = lanes.iter();
        self.refine(|a, b, out| {
            let l = *lanes.next().unwrap();
            if l != MISS {
                let answer = &mut answers[l];
                debug_assert_eq!(answer.peek().map(|e| e.0), Some(START));
                answer.next();
                while let Some((k, a, b)) = answer.next_if(|e| e.0 != START) { out.append(k, a, b); }
            } else { out.append(TIED, a, b); }
        });
    }

    /// Only unfinished list prefixes advance to the next position. A saved stream marks
    /// the ties it handed forward; draining the streams in order copies each item once.
    fn positions(&mut self, step: impl Fn(usize, &mut Items), more: impl Fn(usize, &Items) -> Vec<bool>) {
        let mut active = std::mem::take(self);
        let mut levels = Vec::new();
        for p in 0.. {
            step(p, &mut active);
            let live = more(p, &active);
            if !live.contains(&true) {
                if levels.is_empty() { *self = active; return; }
                levels.push((active, live));
                break;
            }
            // No split or termination: reuse the same groups for the next position.
            if !live.contains(&false) && active.kinds.chunks(2).all(|c| matches!(c, [RESET, COMMON | SINGLE])) { continue; }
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

    /// For each class `(xs, ys)` of `classes`, rows `xs` of node `x` against rows `ys` of node
    /// `y`, each sorted: for each row of `x` there, `out[row]` is the range of `ys` equal to it, or
    /// the empty range where it would go. The classes need not be in any order among themselves.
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
                for f in 0..n {
                    if !items.has_matches() { break; }
                    self.survey_level(self.kids[sa + f], self.kids[sb + f], &pa, &pb, items);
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
                        return self.survey_level(self.kids[sa + s], self.kids[sb + s], &pa, &pb, items);
                    }
                }
                merge(|j| self.tag_at(x, pa.at(j)), |j| self.tag_at(y, pb.at(j)), items);
                let starts: Vec<_> = items.intersection().map(|(a, _)| a.0).collect();
                let (lanes, _) = self.lanes_of(x, &pa.map(&starts));
                items.lanes(k, &lanes, |l, group| {
                    let ((lx, la), (ly, lb)) = (self.lane_through(x, l, &pa), self.lane_through(y, l, &pb));
                    self.survey_level(lx, ly, &la, &lb, group);
                });
            }
            (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) => {
                let (ex, ey) = (self.ends(x), self.ends(y));
                match (ex.width(), ey.width()) {
                    // Rows of no elements are all equal (a miss too, as the empty list).
                    (Some(0), Some(0)) => return,
                    // A single element orders as its row unless a route can miss: a miss is an empty list.
                    (Some(1), Some(1)) if pa.is_top() && pb.is_top() =>
                        return self.survey_level(ea, eb, &pa, &pb, items),
                    _ => {}
                }
                // Elements of one value decide nothing: rows order by their lengths (a miss is empty).
                let len = |ends: Ends, row| { let (a, z) = ends.span(row); z - a };
                if self.one_value(ea) { return merge(|j| len(ex, pa.at(j)), |j| len(ey, pb.at(j)), items); }
                // Lists of leaves compare a row's elements as one slice, in one merge, rather than
                // in a round per element position.
                if self.survey_slices((ea, ex, &pa), (eb, ey, &pb), items) { return; }
                // Probe lengths lazily during a gallop. Read the known class endpoints in batches.
                let lengths = |group: &Items, last: bool| {
                    let row = |(lo, hi): Rows| if last { hi - 1 } else { lo };
                    let (a, b): (Vec<_>, Vec<_>) = group.intersection().map(|(a, b)| (row(a), row(b))).unzip();
                    let left = self.spans_of(x, &pa.map(&a));
                    let right = self.spans_of(y, &pb.map(&b));
                    left.into_iter().zip(right).map(|((a, z), (b, y))| (z - a, y - b))
                };
                items.positions(|p, group| {
                    let (xa, qa) = self.position_through(x, p, &pa);
                    let (yb, qb) = self.position_through(y, p, &pb);
                    let descend = |g: &mut Items| self.survey_level(xa, yb, &qa, &qb, g);
                    if lengths(group, false).all(|(a, b)| a > p && b > p) {
                        descend(group);
                    } else {
                        // Rows that end here come first in their class, and are equal to each other.
                        merge(|j| len(ex, pa.at(j)) > p, |j| len(ey, pb.at(j)) > p, group);
                        let starts: Vec<_> = group.intersection().map(|(a, _)| a.0).collect();
                        let lanes: Vec<_> = self.spans_of(x, &pa.map(&starts)).into_iter()
                            .map(|(a, z)| if z - a > p { 0 } else { MISS }).collect();
                        group.lanes(1, &lanes, |_, g| descend(g));
                    }
                }, |p, group| lengths(group, true).map(|(a, b)| a > p + 1 || b > p + 1).collect());
            }
            (p, q) => panic!("survey: shape mismatch, {p:?} against {q:?}"),
        }
    }

    /// Lists whose elements are leaves at one slice storage, or integers as bytes on one side and
    /// as `i64` on the other, read at the named rows through `pa` and `pb`: each row is the slice
    /// of its elements (a miss the empty list), in corgi's order, element by element and a proper
    /// prefix first. False, with `items` untouched, for lists of anything else, or of leaves that
    /// are affine or at other pairs of storages.
    fn survey_slices(&self, (ea, ex, pa): (usize, Ends, &Path), (eb, ey, pb): (usize, Ends, &Path), items: &mut Items) -> bool {
        let leaf = |e: usize| match self.hdrs[e].kind {
            NodeKind::Leaf { col, .. } if col != NONE => Some(self.col(col)),
            _ => None,
        };
        let (Some(ca), Some(cb)) = (leaf(ea), leaf(eb)) else { return false };
        let (sa, sb) = (ex.bounds(), ey.bounds());
        // At the top the named rows are the lists' rows, read with no path.
        let top = pa.is_top() && pb.is_top();
        // `$ka` and `$kb` each side's row key, one type, which compares the two sides' rows.
        macro_rules! slices {
            ($a:expr, $b:expr, $key:expr) => { slices!($a, $b, $key, $key) };
            ($a:expr, $b:expr, $ka:expr, $kb:expr) => {
                if top {
                    merge(|j| $ka(row($a, sa, j)), |j| $kb(row($b, sb, j)), items)
                } else {
                    merge(|j| $ka(row($a, sa, pa.at(j))), |j| $kb(row($b, sb, pb.at(j))), items)
                }
            };
        }
        match (ca, cb) {
            (ColRef::I64(a), ColRef::I64(b)) => slices!(a, b, |s| s),
            (ColRef::U8(a), ColRef::U8(b)) => slices!(a, b, |s| s),
            (ColRef::F64(a), ColRef::F64(b)) => slices!(a, b, Floats),
            (ColRef::U8(a), ColRef::I64(b)) => slices!(a, b, Ints::Bytes, Ints::Words),
            (ColRef::I64(a), ColRef::U8(b)) => slices!(a, b, Ints::Words, Ints::Bytes),
            _ => return false,
        }
        true
    }
}

/// Row `r`'s elements: its span of `elems`, empty for a miss.
#[inline]
fn row<'s, T>(elems: &'s [T], ends: Bounds, r: usize) -> &'s [T] {
    let (a, z) = ends.span(r);
    &elems[a..z]
}

/// A row of integers held as bytes or as `i64`, in corgi's order: a row of bytes against a row of
/// words compares element by element, each byte read as an integer, nothing widened ahead.
#[derive(Clone, Copy)]
enum Ints<'s> { Bytes(&'s [u8]), Words(&'s [i64]) }

impl Ord for Ints<'_> {
    fn cmp(&self, o: &Self) -> Ordering {
        match (*self, *o) {
            (Ints::Bytes(a), Ints::Bytes(b)) => a.cmp(b),
            (Ints::Words(a), Ints::Words(b)) => a.cmp(b),
            (Ints::Bytes(a), Ints::Words(b)) => a.iter().map(|&x| i64::from(x)).cmp(b.iter().copied()),
            (Ints::Words(a), Ints::Bytes(b)) => a.iter().copied().cmp(b.iter().map(|&x| i64::from(x))),
        }
    }
}
impl PartialOrd for Ints<'_> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) }
}
impl PartialEq for Ints<'_> {
    fn eq(&self, o: &Self) -> bool { self.cmp(o) == Ordering::Equal }
}
impl Eq for Ints<'_> {}

/// A row of floats in corgi's order: element by element by the floats' order key, a proper
/// prefix first.
#[derive(Clone, Copy)]
struct Floats<'s>(&'s [f64]);

impl Ord for Floats<'_> {
    fn cmp(&self, o: &Self) -> Ordering { self.0.iter().map(|&f| key(f)).cmp(o.0.iter().map(|&f| key(f))) }
}
impl PartialOrd for Floats<'_> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) }
}
impl PartialEq for Floats<'_> {
    fn eq(&self, o: &Self) -> bool { self.cmp(o) == Ordering::Equal }
}
impl Eq for Floats<'_> {}

/// Rank runs within each still-tied pair of ranges. Each gallop starts after a known match.
fn merge<K: Ord + Copy>(ka: impl Fn(usize) -> K, kb: impl Fn(usize) -> K, items: &mut Items) {
    if items.refine_singletons(|i, j| ka(i).cmp(&kb(j))) { return; }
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
            out.singleton(ka(i).cmp(&kb(j)));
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
                if m == 0 { out.side(small, n); } else if flip { out.tied(m, n); } else { out.tied(n, m); }
                (s, at) = (g.small.1, hi);
            }
            out.side(large, z - at);
            return;
        }
        // Only the first exclusive range can extend the previous parent’s last run.
        // Each gallop below consumes the entire range up to the opposing key.
        match out.last_kind() {
            Some(LEFT) if ka(i) < kb(j) => {
                let (start, bound) = (i, kb(j));
                i += 1;
                gallop(&mut i, ei, |r| ka(r) < bound);
                out.side(LEFT, i - start);
            }
            Some(RIGHT) if kb(j) < ka(i) => {
                let (start, bound) = (j, ka(i));
                j += 1;
                gallop(&mut j, ej, |r| kb(r) < bound);
                out.side(RIGHT, j - start);
            }
            _ => {}
        }
        let mut check_prefix = true;
        while i < ei && j < ej {
            let a = ka(i);
            let mut b = kb(j);
            if b < a {
                let start = j;
                j += 1;
                gallop(&mut j, ej, |r| kb(r) < a);
                out.exclusive(RIGHT, j - start);
                if j == ej { break; }
                b = kb(j);
            }
            let (si, sj) = (i, j);
            if a < b {
                i += 1;
                gallop(&mut i, ei, |r| ka(r) < b);
                out.exclusive(LEFT, i - si);
            } else {
                if check_prefix {
                    if let Some((x, y)) = shared_prefix(&ka, &kb, (i, ei), (j, ej), out) {
                        (i, j) = (x, y);
                        continue;
                    }
                    check_prefix = false;
                }
                i += 1;
                j += 1;
                gallop(&mut i, ei, |r| ka(r) == a);
                gallop(&mut j, ej, |r| kb(r) == b);
                out.tied(i - si, j - sj);
            }
        }
        out.side(LEFT, ei - i);
        out.side(RIGHT, ej - j);
    });
}

/// Starting at an equal key, emit a block on which both sorted sides agree. Distinct endpoints bound the work
/// per reported group. Gallop past any copies of the final key beyond the block.
fn shared_prefix<K: Ord + Copy>(a: impl Fn(usize) -> K, b: impl Fn(usize) -> K,
                                (i, ei): Rows, (j, ej): Rows, out: &mut Items) -> Option<(usize, usize)> {
    const N: usize = 64;
    if ei - i < N || ej - j < N || a(i + N - 1) == a(i) || !(1..N).all(|q| a(i + q) == b(j + q)) { return None; }
    let mut start = 0;
    if (1..N).all(|q| a(i + q - 1) != a(i + q)) {
        out.push_singletons(N - 1);
        start = N - 1;
    } else {
        for q in 1..N {
            if a(i + q - 1) != a(i + q) {
                out.tied(q - start, q - start);
                start = q;
            }
        }
    }
    let last = a(i + N - 1);
    let (mut x, mut y) = (i + N, j + N);
    gallop(&mut x, ei, |r| a(r) == last);
    gallop(&mut y, ej, |r| b(r) == last);
    out.tied(x - i - start, y - j - start);
    Some((x, y))
}

/// One side of a class at least this many times the other: the small side's keys are searched
/// for in the large side, rather than galloped to one after another. A tuned constant, not a bound
/// (DESIGN.md, "Independent loads"): on a large side far past the caches the search wins from
/// about this ratio, and on sides within 64x of each other the merge wins.
const SEARCH_RATIO: usize = 256;

fn searched(a: usize, b: usize) -> bool { a / SEARCH_RATIO >= b || b / SEARCH_RATIO >= a }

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
