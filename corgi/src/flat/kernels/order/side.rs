//! One side of a survey of two leaves: a column read through a path as order words. Everything
//! compiled for a storage is here, and sees one side, so none of it is compiled for a pair.

use super::survey::{gallop, Items, Rows};
use crate::flat::col::ColRef;
use crate::flat::heap::path::Path;

/// A leaf column read through a path as order words, a miss as `zero`.
#[derive(Clone, Copy)]
pub(super) struct Side<'s, 'h> { pub col: ColRef<'s>, pub path: &'s Path<'h>, pub zero: u64 }

/// Rows `within`, sorted, searched for the word `x`; then `found`, the rows equal to it, or the
/// point where it would go.
pub(super) struct Query { pub within: Rows, pub x: u64, pub found: Rows }

/// Searches in flight together.
const LANES: usize = 16;

impl Side<'_, '_> {
    /// The words at `rows`, appended to `out`.
    pub(super) fn read(&self, rows: &[usize], out: &mut Vec<u64>) {
        let (n, zero) = (self.col.len(), self.zero);
        if self.path.is_top() {
            with_words!(self.col, |w| out.extend(rows.iter().map(|&r| w(r))));
        } else {
            let rows = self.path.map(rows);
            with_words!(self.col, |w| out.extend(rows.iter().map(|&r| if r < n { w(r) } else { zero })));
        }
    }

    /// The words at each range of `ranges` in turn, appended to `out`.
    pub(super) fn read_ranges(&self, ranges: impl Iterator<Item = Rows>, out: &mut Vec<u64>) {
        if self.path.is_top() {
            // Adjacent ranges are read as one.
            let mut ranges = ranges.peekable();
            with_words!(self.col, |w| while let Some((a, mut z)) = ranges.next() {
                while let Some(r) = ranges.next_if(|r| r.0 == z) { z = r.1; }
                out.extend((a..z).map(&w));
            });
        } else {
            let rows: Vec<usize> = ranges.flat_map(|(a, z)| a..z).collect();
            self.read(&rows, out);
        }
    }

    /// Answer each query: a batch of binary searches a lane each, every halving a select, and
    /// then a gallop over the rows equal to the word, mostly one or none.
    pub(super) fn search(&self, queries: &mut [Query]) {
        let (n, zero, path) = (self.col.len(), self.zero, self.path);
        with_words!(self.col, |w| {
            let word = |r: usize| { let r = path.at(r); if r < n { w(r) } else { zero } };
            for batch in queries.chunks_mut(LANES) {
                let (mut base, mut size) = ([0usize; LANES], [0usize; LANES]);
                for (l, q) in batch.iter().enumerate() { (base[l], size[l]) = (q.within.0, q.within.1 - q.within.0); }
                let longest = size.iter().copied().max().unwrap_or(0);
                // Enough halvings for the longest; a range at one row stays where it is.
                for _ in 0..usize::BITS - longest.leading_zeros() {
                    for (l, q) in batch.iter().enumerate() {
                        let half = size[l] / 2;
                        base[l] = std::hint::select_unpredictable(word(base[l] + half) < q.x, base[l] + half, base[l]);
                        size[l] -= half;
                    }
                }
                for (l, q) in batch.iter_mut().enumerate() {
                    let lo = base[l] + (word(base[l]) < q.x) as usize;
                    let mut hi = lo;
                    gallop(&mut hi, q.within.1, |r| word(r) == q.x);
                    q.found = (lo, hi);
                }
            }
        });
    }

    /// The first row of `from .. end` past those below `x` (or at most `x`, if `through`), which
    /// come first; and its word, zero if there is none.
    pub(super) fn advance(&self, from: usize, end: usize, x: u64, through: bool) -> (usize, u64) {
        #[inline]
        fn go(word: impl Fn(usize) -> u64, mut at: usize, end: usize, x: u64, through: bool) -> (usize, u64) {
            if through { gallop(&mut at, end, |r| word(r) <= x) } else { gallop(&mut at, end, |r| word(r) < x) }
            (at, if at < end { word(at) } else { 0 })
        }
        let (n, zero, path) = (self.col.len(), self.zero, self.path);
        with_words!(self.col, |w| if path.is_top() { go(w, from, end, x, through) } else {
            go(|r| { let r = path.at(r); if r < n { w(r) } else { zero } }, from, end, x, through)
        })
    }
}

/// Rows read together.
pub(super) const ROWS: usize = 4096;

/// Consolidated inputs so far: one contiguous range of pairs of single rows, compared directly.
pub(super) fn singletons(a: Side, b: Side, items: &mut Items) -> bool {
    let Some((i, j, n)) = items.singletons() else { return false };
    let (mut xs, mut ys) = (Vec::new(), Vec::new());
    let mut done = 0;
    // Pairs that stay tied leave the items as they are, up to the first that does not.
    let mut split = false;
    while done < n {
        let z = (done + ROWS).min(n);
        (xs.clear(), ys.clear());
        a.read_ranges(std::iter::once((i + done, i + z)), &mut xs);
        b.read_ranges(std::iter::once((j + done, j + z)), &mut ys);
        let mut from = 0;
        if !split {
            match xs.iter().zip(&ys).position(|(x, y)| x != y) {
                None => { done = z; continue; }
                Some(q) => { items.cut_singletons(done + q, n); (split, from) = (true, q); }
            }
        }
        for (x, y) in xs[from..].iter().zip(&ys[from..]) { items.singleton(x.cmp(y)); }
        done = z;
    }
    true
}
