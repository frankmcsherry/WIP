//! A merge plan has two bit planes. Left, right, both and neither mean take left, take
//! right, consume both and take left, and consume both and discard. Padding is never read.

use super::{Heap, Lens, NodeKind, NONE, V};
use crate::flat::col::{by_kind, with_ints, ColData, ColRef, Elem, Kind};
use std::borrow::Cow;
use std::hint::select_unpredictable;
use std::num::NonZeroUsize;

/// A reusable interleaving of two inputs, including the positions consumed by cancellations.
#[derive(Default)]
pub(crate) struct Interleave {
    words: Vec<(u64, u64)>,
    len: usize,
}

fn mask(n: usize) -> u64 {
    u64::MAX >> (64 - n)
}

impl Interleave {
    pub(crate) const LEFT: u8 = 1;
    pub(crate) const RIGHT: u8 = 2;
    pub(crate) const BOTH: u8 = Self::LEFT | Self::RIGHT;
    #[cfg(test)]
    pub(crate) const CANCEL: u8 = 0;

    /// Append `n` consecutive candidates of one kind.
    pub(crate) fn push(&mut self, code: u8, mut n: usize) {
        while n > 0 {
            let shift = self.len % 64;
            if shift == 0 {
                self.words.push((0, 0));
            }
            let count = n.min(64 - shift);
            let bits = mask(count) << shift;
            let (l, r) = self.words.last_mut().unwrap();
            if code & Self::LEFT != 0 {
                *l |= bits;
            }
            if code & Self::RIGHT != 0 {
                *r |= bits;
            }
            self.len += count;
            n -= count;
        }
    }

    pub(crate) fn with_capacity(rows: usize) -> Self {
        Self { words: Vec::with_capacity(rows.div_ceil(64)), len: 0 }
    }
    pub(crate) fn words_mut(&mut self) -> &mut [(u64, u64)] {
        &mut self.words
    }

    /// Write up to 64 codes at the current (possibly unaligned) position.
    pub(crate) fn append_codes(&mut self, codes: &[u8]) {
        let n = codes.len();
        if n == 0 { return; }
        let mut partial = [0u8; 64];
        let bytes = if n == 64 {
            codes
        } else {
            partial[..n].copy_from_slice(codes);
            &partial
        };
        let (mut left, mut right) = (0u64, 0u64);
        // Gather the low bit of each byte into one output byte, in input order.
        let pack = |x: u64| ((x & 0x0101_0101_0101_0101).wrapping_mul(0x0102_0408_1020_4080)) >> 56;
        for (i, octet) in bytes.chunks_exact(8).enumerate() {
            let x = u64::from_le_bytes(octet.try_into().unwrap());
            left |= pack(x) << (8 * i);
            right |= pack(x >> 1) << (8 * i);
        }
        let shift = self.len % 64;
        if shift == 0 {
            self.words.push((left, right));
        } else {
            let last = self.words.last_mut().unwrap();
            last.0 |= left << shift;
            last.1 |= right << shift;
            if n > 64 - shift {
                self.words.push((left >> (64 - shift), right >> (64 - shift)));
            }
        }
        self.len += n;
    }

    pub(crate) fn pieces(&self, size: Option<NonZeroUsize>) -> (Vec<Piece>, [usize; 2]) {
        let limit = size.map_or(usize::MAX, NonZeroUsize::get);
        let (mut pieces, mut piece) = (Vec::new(), Piece::default());
        let (mut a, mut b) = (0, 0);
        for (w, &(mut l, mut r)) in self.words.iter().enumerate() {
            let mut rem = (self.len - w * 64).min(64);
            while rem > 0 {
                let room = limit - piece.rows;
                let live = l | r;
                let n = if live.count_ones() as usize <= room {
                    rem
                } else {
                    // Only the word straddling a piece boundary needs a select.
                    let mut after = live;
                    for _ in 0..room {
                        after &= after - 1;
                    }
                    after.trailing_zeros() as usize
                };
                // A word with at most two switches consists of at most three ranges.
                // Cut at the first change of payload side or keep bit so blocks can join
                // across word boundaries, including when a cancelled match separates them.
                let switches = ((l ^ (l << 1)) | (live ^ (live << 1))) & mask(n) & !1;
                let n = if switches != 0 && switches.count_ones() <= 2 {
                    switches.trailing_zeros() as usize
                } else {
                    n
                };
                let valid = mask(n);
                let dead = !(l | r) & valid;
                let (left, right, keep) = ((l & valid) | dead, (r & valid) | dead, live & valid);
                if keep != 0 {
                    if keep == valid && (left == valid || left == 0) {
                        let side = usize::from(left == 0);
                        piece.block(side, [a, b][side], n);
                    } else {
                        piece.ops.push(Op::Mixed(Word { a, b, left, right, keep, n }));
                    }
                    piece.rows += keep.count_ones() as usize;
                }
                a += left.count_ones() as usize;
                b += right.count_ones() as usize;
                if piece.rows == limit {
                    pieces.push(std::mem::take(&mut piece));
                }
                rem -= n;
                if rem > 0 {
                    l >>= n;
                    r >>= n;
                }
            }
        }
        if piece.rows != 0 {
            pieces.push(piece);
        }
        (pieces, [a, b])
    }
}

#[derive(Clone, Copy)]
enum Op {
    Block { side: usize, start: usize, n: usize },
    Mixed(Word),
}
#[derive(Clone, Copy)]
struct Word {
    a: usize,
    b: usize,
    left: u64,
    right: u64,
    keep: u64,
    n: usize,
}

impl Word {
    /// For a full mixed word, each source and the destination have 64 addressable slots.
    /// Rank within an eight-bit mask gives each lane its offset independently. The low
    /// six bits suffice even for the unselected source. Kept rows precede the next store.
    fn write_ranked<T: Copy>(self, dst: &mut [T; 64], a: &[T; 64], b: &[T; 64]) {
        const RANK: [u64; 256] = {
            let mut table = [0u64; 256];
            let mut mask = 0usize;
            while mask < 256 {
                let mut j = 0;
                while j < 8 {
                    table[mask] |= ((mask & ((1 << j) - 1)).count_ones() as u64) << (8 * j);
                    j += 1;
                }
                mask += 1;
            }
            table
        };
        let (mut l, mut r, mut keep) = (self.left, self.right, self.keep);
        let (mut i, mut j, mut k) = (0, 0, 0);
        for _ in 0..8 {
            let (x, y, z) = (l as u8, r as u8, keep as u8);
            // Each byte holds its rank plus the cursor at the start of this octet.
            // All offsets are at most 64, so adding the base cannot carry between bytes.
            const BYTES: u64 = 0x0101_0101_0101_0101;
            let mut lp = RANK[x as usize] + i * BYTES;
            let mut rp = RANK[y as usize] + j * BYTES;
            let mut kp = RANK[z as usize] + k * BYTES;
            for q in 0..8 {
                dst[(kp & 63) as usize] = *select_unpredictable(
                    x & (1 << q) != 0, &a[(lp & 63) as usize], &b[(rp & 63) as usize],
                );
                lp >>= 8;
                rp >>= 8;
                kp >>= 8;
            }
            i += x.count_ones() as u64;
            j += y.count_ones() as u64;
            k += z.count_ones() as u64;
            l >>= 8;
            r >>= 8;
            keep >>= 8;
        }
    }
    /// One spare slot allows the final cancelled candidate to store unconditionally.
    fn write<T>(self, out: &mut [T], at: impl Fn(usize, usize) -> T) -> usize {
        let Self { mut a, mut b, mut left, mut right, mut keep, n } = self;
        let mut k = 0;
        for _ in 0..n {
            let from_left = left & 1 != 0;
            let i = select_unpredictable(from_left, a, b);
            out[k] = at(usize::from(!from_left), i);
            k += (keep & 1) as usize;
            a += (left & 1) as usize;
            b += (right & 1) as usize;
            left >>= 1;
            right >>= 1;
            keep >>= 1;
        }
        k
    }
}
#[derive(Default)]
pub(crate) struct Piece {
    rows: usize,
    ops: Vec<Op>,
}

impl Piece {
    fn block(&mut self, side: usize, start: usize, n: usize) {
        if let Some(Op::Block { side: s, start: off, n: count }) = self.ops.last_mut() {
            if *s == side && *off + *count == start {
                *count += n;
                return;
            }
        }
        self.ops.push(Op::Block { side, start, n });
    }

    fn write<T: Copy + Default>(
        &self,
        at: impl Fn(usize, usize) -> T,
        block: impl Fn(usize, usize, &mut [T]),
    ) -> Vec<T> {
        // A trailing cancellation may overwrite the slot just beyond the last survivor.
        let mut out = vec![T::default(); self.rows + 1];
        let mut k = 0;
        for &op in &self.ops {
            match op {
                Op::Block { side, start, n } => {
                    block(side, start, &mut out[k..k + n]);
                    k += n;
                }
                Op::Mixed(w) => k += w.write(&mut out[k..], &at),
            }
        }
        debug_assert_eq!(k, self.rows);
        out.truncate(k);
        out
    }

    /// The rows the piece reads from each side, as a range of that side's rows. It holds every
    /// op's start on each side too, reading none or not, so that [`Piece::shifted`] is exact.
    fn range(&self) -> [(usize, usize); 2] {
        let mut r = [(usize::MAX, 0); 2];
        let mut see = |side: usize, start: usize, n: usize| {
            r[side] = (r[side].0.min(start), r[side].1.max(start + n));
        };
        for &op in &self.ops {
            match op {
                Op::Block { side, start, n } => see(side, start, n),
                Op::Mixed(w) => {
                    see(0, w.a, w.left.count_ones() as usize);
                    see(1, w.b, w.right.count_ones() as usize);
                }
            }
        }
        r.map(|(lo, hi)| if lo > hi { (0, 0) } else { (lo, hi) })
    }

    /// The piece with every side's row numbers less `base[side]`: its rows read from slices that
    /// start at those rows.
    fn shifted(&self, base: [usize; 2]) -> Piece {
        let ops = self.ops.iter().map(|&op| match op {
            Op::Block { side, start, n } => Op::Block { side, start: start - base[side], n },
            Op::Mixed(w) => Op::Mixed(Word { a: w.a - base[0], b: w.b - base[1], ..w }),
        }).collect();
        Piece { ops, rows: self.rows }
    }

    fn slices<T: Elem>(&self, src: [&[T]; 2]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.rows + 64);
        for &op in &self.ops {
            match op {
                Op::Block { side, start, n } => out.extend_from_slice(&src[side][start..start + n]),
                Op::Mixed(w) => {
                    let start = out.len();
                    let end = start + w.keep.count_ones() as usize;
                    let a = src[0][w.a..].first_chunk::<64>();
                    let b = src[1][w.b..].first_chunk::<64>();
                    if let (64, Some(a), Some(b)) = (w.n, a, b) {
                        out.resize(start + 64, T::default());
                        w.write_ranked(out[start..].first_chunk_mut::<64>().unwrap(), a, b);
                    } else {
                        out.resize(end + 1, T::default());
                        w.write(&mut out[start..], |s, i| src[s][i]);
                    }
                    out.truncate(end);
                }
            }
        }
        out
    }
}

impl Heap<'_> {
    /// Integer leaf `id`'s rows `lo .. hi` as `T`, and the row the result starts at: the column
    /// itself, from row 0, when it is stored as `T`; otherwise those rows read at its storage and
    /// written through `to`.
    fn side_at<T: Elem>(&self, id: usize, (lo, hi): (usize, usize), to: impl Fn(i64) -> T) -> (Cow<'_, [T]>, usize) {
        let col = self.leaf_col(&V(id));
        if col == NONE { return (Cow::Borrowed(&[]), 0); }
        let c = self.col(col);
        match T::of_ref(c) {
            Some(s) => (Cow::Borrowed(s), 0),
            None => (Cow::Owned(with_ints!(c, |f| (lo..hi).map(|i| to(f(i))).collect())), lo),
        }
    }

    /// The piece of two integer leaves not at one slice storage. Kept out of
    /// [`Heap::interleave_piece`], so that its slice path compiles as it did before.
    #[inline(never)]
    fn interleave_ints(&self, ids: [usize; 2], p: &Piece) -> ColData {
        if ids.iter().all(|&id| matches!(self.int_col(&V(id)), ColRef::Affine(_))) {
            // Both sides affine: each row is computed, with no storage to choose.
            let [a, b] = ids.map(|id| self.int_col(&V(id)));
            macro_rules! ints {
                ($ty:ty) => {
                    with_ints!(a, |left| with_ints!(b, |right| p.write(
                        |s, i| if s == 0 { left(i) as $ty } else { right(i) as $ty },
                        |s, i, dst| if s == 0 {
                            for (j, d) in dst.iter_mut().enumerate() { *d = left(i + j) as $ty; }
                        } else {
                            for (j, d) in dst.iter_mut().enumerate() { *d = right(i + j) as $ty; }
                        },
                    )))
                };
            }
            match self.common_kind(&ids) {
                Some(Kind::U8) => ColData::u8(ints!(u8)),
                _ => ColData::i64(ints!(i64)),
            }
        } else {
            // Sides at different storages: each side's rows this piece reads, at the
            // output's storage (a side already there borrowed, bytes widened and an affine
            // column written out, in one block), then the slice path.
            let range = p.range();
            match self.common_kind(&ids) {
                Some(Kind::U8) => { let [(a, x), (b, y)] = [0, 1].map(|s| self.side_at(ids[s], range[s], |v| v as u8)); ColData::u8(p.shifted([x, y]).slices([&a, &b])) }
                _ => { let [(a, x), (b, y)] = [0, 1].map(|s| self.side_at(ids[s], range[s], |v| v)); ColData::i64(p.shifted([x, y]).slices([&a, &b])) }
            }
        }
    }

    pub(crate) fn interleave_piece(&mut self, ids: [usize; 2], p: &Piece) -> V {
        match (self.hdrs[ids[0]].kind, self.hdrs[ids[1]].kind) {
            (NodeKind::Leaf { .. }, NodeKind::Leaf { .. }) => {
                let data = if let Some(kind) = self.slice_kind(&ids) {
                    by_kind!(kind, T => {
                        let src = ids.map(|id| {
                            let col = self.leaf_col(&V(id));
                            if col == NONE { &[][..] } else { self.col(col).get::<T>() }
                        });
                        ColData::new(p.slices(src))
                    })
                } else {
                    self.interleave_ints(ids, p)
                };
                self.leaf(data)
            }
            (NodeKind::Prod { start: a, n }, NodeKind::Prod { start: b, .. }) => {
                if n == 0 {
                    return self.unit(p.rows);
                }
                let fields: Vec<_> =
                    (0..n).map(|f| self.interleave_piece([self.kids[a + f], self.kids[b + f]], p)).collect();
                self.prod(fields)
            }
            _ => {
                let picks = p.write(|s, i| (s, i), |s, i, dst| {
                    for (j, d) in dst.iter_mut().enumerate() { *d = (s, i + j); }
                });
                let (tags, rows): (Vec<_>, Vec<_>) = picks.into_iter().unzip();
                V(self.gather_runs(&ids, &tags, &rows, Lens::All(1)))
            }
        }
    }
}
