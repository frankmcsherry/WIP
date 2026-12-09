//! A merge plan has two bit planes. Left, right, both and neither mean take left, take
//! right, consume both and take left, and consume both and discard. Padding is never read.

use super::{BoundsIn, Bounds, Heap, Lens, NodeKind, NONE, V};
use crate::flat::col::{by_kind, with_int_slice, with_ints, ColData, ColRef, Elem, Kind};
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
    /// Each kept row's side and row, in order. A row from the left where its left bit is set:
    /// a row both sides hold too, and a cancelled pair, which is not kept.
    #[inline]
    fn kept(self, mut f: impl FnMut(usize, usize)) {
        let Self { mut a, mut b, mut left, mut right, mut keep, n } = self;
        for _ in 0..n {
            let s = usize::from(left & 1 == 0);
            if keep & 1 != 0 { f(s, select_unpredictable(s == 0, a, b)); }
            a += (left & 1) as usize;
            b += (right & 1) as usize;
            left >>= 1;
            right >>= 1;
            keep >>= 1;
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

    /// Rows of two lists of leaves: each row's elements copied from its side as one slice, a
    /// block of rows as one slice, and with `ends` the rows' ends, rebased to the output.
    /// `copy(side, range, out)` appends a range of a side's elements to `out`, widening them
    /// there if that side is stored narrower than the output.
    fn lists<T>(&self, bounds: [Bounds; 2], mut copy: impl FnMut(usize, std::ops::Range<usize>, &mut Vec<T>), ends: bool) -> (Vec<i64>, Vec<T>) {
        let mut out = Vec::with_capacity(if ends { self.rows } else { 0 });
        let mut elems = Vec::new();
        for &op in &self.ops {
            match op {
                Op::Block { side, start, n } => {
                    let e = bounds[side];
                    let lo = e.start(start);
                    if ends {
                        let shift = elems.len() as i64 - lo as i64;
                        out.extend((start..start + n).map(|r| e.end(r) as i64 + shift));
                    }
                    copy(side, lo..e.end(start + n - 1), &mut elems);
                }
                Op::Mixed(w) => w.kept(|s, r| {
                    copy(s, bounds[s].start(r)..bounds[s].end(r), &mut elems);
                    if ends { out.push(elems.len() as i64); }
                }),
            }
        }
        (out, elems)
    }
}

impl Heap<'_> {
    /// Whether elements `ea` and `eb` are integer leaves held as bytes on one side and as `i64`
    /// on the other.
    fn byte_and_word_elems(&self, ea: usize, eb: usize) -> bool {
        let kind = |e: usize| match self.hdrs[e].kind {
            NodeKind::Leaf { col, .. } if col != NONE => match self.col(col) { ColRef::U8(_) => 1, ColRef::I64(_) => 2, _ => 0 },
            _ => 0,
        };
        kind(ea) * kind(eb) == 2
    }

    /// The storage of elements `ea` and `eb`, if both are leaves and share it as slices.
    fn leaf_elems(&self, ea: usize, eb: usize) -> Option<Kind> {
        let leaves = matches!((self.hdrs[ea].kind, self.hdrs[eb].kind), (NodeKind::Leaf { .. }, NodeKind::Leaf { .. }));
        if leaves { self.slice_kind(&[ea, eb]) } else { None }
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
            (NodeKind::List { elems: ea, .. }, NodeKind::List { elems: eb, .. }) if self.leaf_elems(ea, eb).is_some() || self.byte_and_word_elems(ea, eb) => {
                // Rows of one length `k` on every side that has rows stay so.
                let widths: Vec<_> = ids.iter().filter(|&&s| self.hdrs[s].rows > 0).map(|&s| self.ends(s).width()).collect();
                let stride = match widths[..] {
                    [Some(k)] => Some(k),
                    [Some(j), Some(k)] if j == k => Some(k),
                    _ => None,
                };
                let bounds = ids.map(|id| self.ends(id).bounds());
                let (ends, elems) = match self.leaf_elems(ea, eb) {
                    Some(kind) => by_kind!(kind, T => {
                        let src = [ea, eb].map(|id| {
                            let col = self.leaf_col(&V(id));
                            if col == NONE { &[][..] } else { self.col(col).get::<T>() }
                        });
                        let (ends, elems) = p.lists(bounds, |s, r, out| out.extend_from_slice(&src[s][r]), stride.is_none());
                        (ends, ColData::new(elems))
                    }),
                    // Bytes on one side and `i64` on the other: each copied range is widened as
                    // it is copied, so only the elements the piece takes are read.
                    None => {
                        let [a, b] = [ea, eb].map(|id| self.int_col(&V(id)));
                        with_int_slice!(a, |xa| with_int_slice!(b, |xb| {
                            let (ends, elems) = p.lists(bounds, |s, r, out: &mut Vec<i64>| if s == 0 {
                                out.extend(xa[r].iter().map(|&x| i64::from(x)))
                            } else {
                                out.extend(xb[r].iter().map(|&x| i64::from(x)))
                            }, stride.is_none());
                            (ends, ColData::i64(elems))
                        }))
                    }
                };
                let elems = self.leaf(elems);
                let bounds = match stride {
                    Some(k) => BoundsIn::Stride { k, rows: p.rows },
                    None => BoundsIn::Ends(ColData::i64(ends).into()),
                };
                self.list(bounds, elems)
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
