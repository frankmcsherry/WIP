//! The survey of two leaves by blocks: each side's words are read a block at a time, and two blocks
//! are merged by one loop over slices of words. Only the reads know a column's storage, so the
//! code grows with the storages rather than their pairs.
//!
//! It is a merge with a galloping mode, as in Timsort. While runs are short, both sides are read
//! into windows, and the loop over them takes no branch on what the words are. While they are
//! long, each run is galloped over in the column, and not read, so a survey still costs in
//! proportion to its runs.
//!
//! Small classes are read many at a time, and merged one by one. A class with one side far smaller
//! than the other has that side's words searched for in the other, all such classes together.

use super::side::{singletons, Query, Side, ROWS};
use super::survey::{interleave, Items, Rows, LEFT, RIGHT, TIED};
use std::cmp::Ordering;

/// Classes of at most this many rows on each side are read whole.
const SMALL: usize = 256;
/// One side of a class at least this many times the other is searched, not read.
const RATIO: usize = 64;
/// The least and most rows of a window.
const WINDOW: (usize, usize) = (64, 1024);

/// How an item is refined: kept, as it is not a class, or its class read whole, searched for, or
/// streamed.
#[derive(Clone, Copy, PartialEq)]
enum Todo { Keep(u8), Read, Find, Stream }

fn len(r: Rows) -> usize { r.1 - r.0 }

/// Refine the tied classes of `items` by two leaves.
pub(super) fn refine(a: Side, b: Side, items: &mut Items) {
    if singletons(a, b, items) || uniform(a, b, items) { return; }
    let mut out = Items::with_room_of(items);
    {
        let mut events = items.events().peekable();
        // Items up to where their classes' rows to read fill the buffers, and how each is refined.
        let mut batch: Vec<(Todo, Rows, Rows)> = Vec::new();
        let (mut xs, mut ys) = (Vec::new(), Vec::new());
        let mut windows = (Window::default(), Window::default());
        while events.peek().is_some() {
            batch.clear();
            let (mut rows, mut skew) = (0, false);
            while rows < ROWS {
                let Some((k, a, b)) = events.next() else { break };
                let (n, m) = (len(a), len(b));
                let todo = if k != TIED { Todo::Keep(k) }
                    else if n.max(m) < RATIO { rows += n.max(m); Todo::Read }
                    else if n / RATIO >= m || m / RATIO >= n { rows += n.min(m); skew = true; Todo::Find }
                    else if n.max(m) <= SMALL { rows += n.max(m); Todo::Read }
                    else { rows = ROWS; Todo::Stream };
                batch.push((todo, a, b));
            }
            let read = || batch.iter().filter(|c| c.0 == Todo::Read);
            (xs.clear(), ys.clear());
            a.read_ranges(read().map(|c| c.1), &mut xs);
            b.read_ranges(read().map(|c| c.2), &mut ys);
            let find = || batch.iter().filter(|c| c.0 == Todo::Find);
            let found = if skew { [needles(a, b, find().map(|c| (c.1, c.2))), needles(b, a, find().map(|c| (c.2, c.1)))] } else { Default::default() };
            let mut found = found.each_ref().map(|q| q.iter());
            let (mut i, mut j) = (0, 0);
            for &(todo, ra, rb) in &batch {
                let (n, m) = (len(ra), len(rb));
                match todo {
                    Todo::Keep(k) => out.append(k, ra, rb),
                    Todo::Read => {
                        merge(&xs[i..i + n], &ys[j..j + m], &mut out);
                        (i, j) = (i + n, j + m);
                    }
                    Todo::Stream => stream((a, ra), (b, rb), &mut windows, &mut out),
                    Todo::Find => {
                        let flip = m < n;
                        let ((small, large), (s, l)) = if flip { ((rb, ra), (RIGHT, LEFT)) } else { ((ra, rb), (LEFT, RIGHT)) };
                        let (mut p, mut at) = (small.0, large.0);
                        while p < small.1 {
                            let q = found[flip as usize].next().expect("an answer for each distinct needle");
                            out.side(l, q.found.0 - at);
                            let (n, m) = (len(q.rows), len(q.found));
                            if m == 0 { out.side(s, n); } else if flip { out.tied(m, n); } else { out.tied(n, m); }
                            (p, at) = (q.rows.1, q.found.1);
                        }
                        out.side(l, large.1 - at);
                    }
                }
            }
        }
    }
    *items = out;
}

/// Whether every class has one word throughout both its sides, and so stays as it is. The sides
/// are sorted, so their ends decide.
fn uniform(a: Side, b: Side, items: &Items) -> bool {
    let mut classes = items.intersection().peekable();
    let (mut ra, mut rb, mut xs, mut ys) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut take = 16;
    while classes.peek().is_some() {
        (ra.clear(), rb.clear(), xs.clear(), ys.clear());
        for (a, b) in classes.by_ref().take(take) { ra.extend([a.0, a.1 - 1]); rb.extend([b.0, b.1 - 1]); }
        a.read(&ra, &mut xs);
        b.read(&rb, &mut ys);
        if xs != ys || !xs.chunks_exact(2).all(|x| x[0] == x[1]) { return false; }
        take = ROWS;
    }
    true
}

/// A distinct word's rows on the small side, and where the large side has it.
struct Found { rows: Rows, found: Rows }

/// For each class whose first side is far the smaller, that side's distinct words, found in the other.
fn needles(small: Side, large: Side, classes: impl Iterator<Item = (Rows, Rows)> + Clone) -> Vec<Found> {
    let skew = classes.filter(|(s, l)| len(*s) < len(*l));
    let mut xs = Vec::new();
    small.read_ranges(skew.clone().map(|c| c.0), &mut xs);
    let (mut rows, mut queries) = (Vec::new(), Vec::new());
    let mut p = 0;
    for (s, within) in skew {
        let ws = &xs[p..p + len(s)];
        let mut at = 0;
        for i in 1..=ws.len() {
            if i == ws.len() || ws[i] != ws[at] {
                rows.push((s.0 + at, s.0 + i));
                queries.push(Query { within, x: ws[at], found: (0, 0) });
                at = i;
            }
        }
        p += ws.len();
    }
    large.search(&mut queries);
    rows.into_iter().zip(queries).map(|(rows, q)| Found { rows, found: q.found }).collect()
}

/// Words read ahead, of which those before `at` are done with.
#[derive(Default)]
struct Window { words: Vec<u64>, at: usize }

impl Window {
    /// The words from row `row` on, up to `end`: those left, or if none `want` more.
    fn fill(&mut self, side: Side, row: usize, end: usize, want: usize) {
        if self.at < self.words.len() { return; }
        self.words.clear();
        self.at = 0;
        side.read_ranges(std::iter::once((row, end.min(row + want))), &mut self.words);
    }
    fn left(&self) -> &[u64] { &self.words[self.at..] }
    /// Rows `n` past `row` are done with, some of them maybe never read.
    fn pass(&mut self, n: usize) { self.at = (self.at + n).min(self.words.len()); }
}

/// Merge rows `i .. ei` of one side with rows `j .. ej` of the other.
fn stream((a, (mut i, ei)): (Side, Rows), (b, (mut j, ej)): (Side, Rows), (wa, wb): &mut (Window, Window), out: &mut Items) {
    (wa.words.clear(), wb.words.clear());
    (wa.at, wb.at) = (0, 0);
    let mut want = WINDOW.0;
    while i < ei && j < ej {
        wa.fill(a, i, ei, want);
        wb.fill(b, j, ej, want);
        let (xs, ys) = (wa.left(), wb.left());
        let (more_x, more_y) = (i + xs.len() < ei, j + ys.len() < ej);
        // Rows equal to the last word of a window may go on past it.
        let last = |s: &[u64], more: bool| if more { s.last().copied() } else { None };
        let stop = match (last(xs, more_x), last(ys, more_y)) { (Some(x), Some(y)) => Some(x.min(y)), (x, y) => x.or(y) };
        let before = |s: &[u64]| stop.map_or(s.len(), |t| s.partition_point(|&x| x < t));
        let (p, q) = (before(xs), before(ys));
        let items = out.items();
        merge(&xs[..p], &ys[..q], out);
        let (mut n, mut m) = (p, q);
        if let Some(t) = stop {
            // All rows of the word `t`, on both sides.
            let run = |side: Side, s: &[u64], from: usize, row: usize, end: usize| {
                let k = from + s[from..].partition_point(|&x| x == t);
                if k == s.len() && row + k < end { side.advance(row + k, end, t, true).0 - row } else { k }
            };
            (n, m) = (run(a, xs, p, i, ei), run(b, ys, q, j, ej));
            match (n - p, m - q) { (n, 0) => out.side(LEFT, n), (0, m) => out.side(RIGHT, m), (n, m) => out.tied(n, m) }
        }
        let (few, rows) = (out.items() - items, n + m);
        // A window all on one side of the other's next word: a run, which may be long.
        if m == 0 && n == xs.len() && i + n < ei {
            let (z, _) = a.advance(i + n, ei, ys[0], false);
            out.side(LEFT, z - i - n);
            n = z - i;
        } else if n == 0 && m == ys.len() && j + m < ej {
            let (z, _) = b.advance(j + m, ej, xs[0], false);
            out.side(RIGHT, z - j - m);
            m = z - j;
        }
        (i, j) = (i + n, j + m);
        (wa.pass(n), wb.pass(m));
        want = (2 * want).min(WINDOW.1);
        if few * LONG < rows && i < ei && j < ej {
            (i, j) = long((a, (i, ei)), (b, (j, ej)), out);
            (wa.words.clear(), wb.words.clear());
            (wa.at, wb.at, want) = (0, 0, WINDOW.0);
        }
    }
    out.side(LEFT, ei - i);
    out.side(RIGHT, ej - j);
}

/// Runs of more rows than this are galloped over in place, rather than read.
const LONG: usize = 8;

/// Merge as [`stream`], a gallop to a run, for as long as runs are long, and return how far it came.
fn long((a, (mut i, ei)): (Side, Rows), (b, (mut j, ej)): (Side, Rows), out: &mut Items) -> (usize, usize) {
    let (mut x, mut y) = (a.advance(i, i + 1, 0, false).1, b.advance(j, j + 1, 0, false).1);
    // Rows passed beyond `LONG` to a run, a long run counting for a few short ones.
    let mut ahead = 4 * LONG;
    while i < ei && j < ej {
        let (at, bt) = (i, j);
        match x.cmp(&y) {
            Ordering::Less => { (i, x) = a.advance(i + 1, ei, y, false); out.side(LEFT, i - at); }
            Ordering::Greater => { (j, y) = b.advance(j + 1, ej, x, false); out.side(RIGHT, j - bt); }
            Ordering::Equal => {
                ((i, x), (j, y)) = (a.advance(i + 1, ei, x, true), b.advance(j + 1, ej, y, true));
                out.tied(i - at, j - bt);
            }
        }
        let rows = (i - at) + (j - bt);
        if ahead + rows < LONG { break; }
        ahead = (ahead + rows - LONG).min(16 * LONG);
    }
    (i, j)
}

/// Merge two short sorted runs of words.
fn merge(xs: &[u64], ys: &[u64], out: &mut Items) {
    if let ([x], [y]) = (xs, ys) { out.singleton(x.cmp(y)); return; }
    let distinct = |s: &[u64]| !s.iter().zip(&s[1..]).fold(false, |d, (x, y)| d | (x == y));
    let (mut i, mut j) = (0, 0);
    if xs.len().min(ys.len()) >= 8 && distinct(xs) && distinct(ys) { (i, j) = alternate(xs, ys, out); }
    interleave(|r| xs[r], |r| ys[r], (i, xs.len()), (j, ys.len()), out);
}

/// Merge two sorted runs of distinct words for as long as their rows alternate often, with no
/// branch on what the words are, and return how far it came.
fn alternate(xs: &[u64], ys: &[u64], out: &mut Items) -> (usize, usize) {
    // No run within so many steps is too long for an inline item.
    const STEPS: usize = 63;
    let (mut i, mut j) = (0, 0);
    let mut codes = [0u8; STEPS + 1];
    loop {
        let steps = STEPS.min(xs.len() - i).min(ys.len() - j);
        if steps == 0 { return (i, j); }
        // `codes[0]` is not an item: a step of a new kind starts the next.
        let (mut at, mut kind, mut len, mut ties) = (0, 0u8, 0u8, 0);
        for _ in 0..steps {
            let (x, y) = (xs[i], ys[j]);
            let (le, ge) = (x <= y, x >= y);
            let k = le as u8 * LEFT | ge as u8 * RIGHT;
            let same = (k == kind) & (k != TIED);
            len = if same { len } else { 0 } + 1;
            at += !same as usize;
            codes[at] = ((len - 1) << 2) | k;
            kind = k;
            ties += (k == TIED) as usize;
            i += le as usize;
            j += ge as usize;
        }
        out.inline(&codes[1..=at], ties);
        // Pairs all tied go on being so.
        while ties == steps && i + STEPS <= xs.len() && j + STEPS <= ys.len() && xs[i..i + STEPS] == ys[j..j + STEPS] {
            out.push_singletons(STEPS);
            (i, j) = (i + STEPS, j + STEPS);
        }
        if at * 6 < steps { return (i, j); }
    }
}
