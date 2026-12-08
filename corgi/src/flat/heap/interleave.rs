//! A merge plan has two bit planes. Left, right, both and neither mean take left, take
//! right, consume both and take left, and consume both and discard. Padding is never read.

use super::{Heap, Lens, NodeKind, NONE, V};
use crate::flat::col::{by_kind, ColData, Elem, Kind};
use std::hint::select_unpredictable;
use std::num::NonZeroUsize;

/// Run-length input to the two-bit writer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Take {
    Left,
    Right,
    Both,
    Cancel,
}

/// A reusable interleaving of two inputs, including the positions consumed by cancellations.
#[derive(Default)]
pub struct Interleave {
    words: Vec<(u64, u64)>,
    len: usize,
}

fn mask(n: usize) -> u64 {
    u64::MAX >> (64 - n)
}

impl Interleave {
    /// Append `n` consecutive candidates of one kind.
    pub fn push(&mut self, take: Take, mut n: usize) {
        while n > 0 {
            let shift = self.len % 64;
            if shift == 0 {
                self.words.push((0, 0));
            }
            let count = n.min(64 - shift);
            let bits = mask(count) << shift;
            let (l, r) = self.words.last_mut().unwrap();
            if matches!(take, Take::Left | Take::Both) {
                *l |= bits;
            }
            if matches!(take, Take::Right | Take::Both) {
                *r |= bits;
            }
            self.len += count;
            n -= count;
        }
    }

    pub(crate) fn with_capacity(rows: usize) -> Self {
        Self { words: Vec::with_capacity(rows.div_ceil(64)), len: 0 }
    }
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Write up to 64 codes at the current (possibly unaligned) position.
    fn append_codes(&mut self, codes: &[u8]) {
        let n = codes.len();
        let mut partial = [0u8; 64];
        let bytes = if n == 64 {
            codes
        } else {
            partial[..n].copy_from_slice(codes);
            &partial
        };
        let (mut right, mut both) = (0u64, 0u64);
        // Gather the low bit of each byte into one output byte, in input order.
        let pack = |x: u64| ((x & 0x0101_0101_0101_0101).wrapping_mul(0x0102_0408_1020_4080)) >> 56;
        for (i, octet) in bytes.chunks_exact(8).enumerate() {
            let x = u64::from_le_bytes(octet.try_into().unwrap());
            right |= pack(x) << (8 * i);
            both |= pack(x >> 1) << (8 * i);
        }
        let left = (!right | both) & mask(n);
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

    /// Expand a block of at most 64 inline items. Each low bit pair encodes the source
    /// and the high bits encode length minus one. Eight speculative bytes are in scratch.
    pub(crate) fn short_runs(&mut self, block: &[u8], max: u8, scratch: &mut [u8; 64 * 32 + 8]) {
        if max < 4 {
            self.append_codes(block);
        } else if max < 128 {
            let mut end = 0;
            for &tag in block {
                scratch[end..end + 8].fill(tag & 3);
                let n = usize::from(tag >> 2) + 1;
                if n > 8 {
                    scratch[end + 8..end + n].fill(tag & 3);
                }
                end += n;
            }
            for word in scratch[..end].chunks(64) {
                self.append_codes(word);
            }
        } else {
            for &tag in block {
                let take = match tag & 3 {
                    0 => Take::Left,
                    1 => Take::Right,
                    _ => Take::Both,
                };
                self.push(take, usize::from(tag >> 2) + 1);
            }
        }
    }

    /// Mark cancellations, record surviving diff updates, and translate segment ends to
    /// survivor positions. Rank within a word locates a match in both source columns.
    pub(crate) fn consolidate(
        &mut self,
        a: crate::flat::col::ColRef,
        b: crate::flat::col::ColRef,
        ends: &mut [usize],
    ) -> Vec<(usize, i64)> {
        let (mut i, mut j, mut dropped, mut segment) = (0, 0, 0, 0);
        let mut sums = Vec::new();
        for (word, (left, right)) in self.words.iter_mut().enumerate() {
            let (l, r) = (*left, *right);
            let mut hits = l & r;
            while hits != 0 {
                let bit = hits & hits.wrapping_neg();
                let pos = word * 64 + bit.trailing_zeros() as usize;
                let lower = bit - 1;
                let sum = a
                    .int(i + (l & lower).count_ones() as usize)
                    .wrapping_add(b.int(j + (r & lower).count_ones() as usize));
                if sum == 0 {
                    while segment < ends.len() && ends[segment] <= pos {
                        ends[segment] -= dropped;
                        segment += 1;
                    }
                    *left &= !bit;
                    *right &= !bit;
                    dropped += 1;
                } else {
                    sums.push((pos - dropped, sum));
                }
                hits -= bit;
            }
            i += l.count_ones() as usize;
            j += r.count_ones() as usize;
        }
        for end in &mut ends[segment..] {
            *end -= dropped;
        }
        sums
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
        const RANK: [[u8; 8]; 256] = {
            let mut table = [[0; 8]; 256];
            let mut mask = 0usize;
            while mask < 256 {
                let mut j = 0;
                while j < 8 {
                    table[mask][j] = (mask & ((1 << j) - 1)).count_ones() as u8;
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
            let (lp, rp, kp) = (&RANK[x as usize], &RANK[y as usize], &RANK[z as usize]);
            for q in 0..8 {
                dst[(k + kp[q] as usize) & 63] = *select_unpredictable(
                    x & (1 << q) != 0,
                    &a[(i + lp[q] as usize) & 63],
                    &b[(j + rp[q] as usize) & 63],
                );
            }
            i += x.count_ones() as usize;
            j += y.count_ones() as usize;
            k += z.count_ones() as usize;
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

    fn slices<T: Elem>(&self, src: [&[T]; 2]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.rows + 64);
        for &op in &self.ops {
            match op {
                Op::Block { side, start, n } => out.extend_from_slice(&src[side][start..start + n]),
                Op::Mixed(mut w) if w.keep == mask(w.n) => {
                    out.extend((0..w.n).map(|_| {
                        let from_left = w.left & 1 != 0;
                        let i = select_unpredictable(from_left, w.a, w.b);
                        let x = src[usize::from(!from_left)][i];
                        w.a += (w.left & 1) as usize;
                        w.b += (w.right & 1) as usize;
                        w.left >>= 1;
                        w.right >>= 1;
                        x
                    }));
                }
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
    /// Interleave two row sets into independently owned pieces. A match takes the left payload.
    /// The optional size counts surviving rows. An empty output has no pieces.
    pub fn interleave(&mut self, a: &V, b: &V, plan: &Interleave, size: Option<NonZeroUsize>) -> Vec<V> {
        let (pieces, inputs) = plan.pieces(size);
        assert_eq!([self.rows(a), self.rows(b)], inputs, "interleave: source lengths");
        assert!(self.sh(a).same_type(self.sh(b)), "interleave: source types");
        pieces.iter().map(|p| self.interleave_piece([a.0, b.0], p)).collect()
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
                    let src = ids.map(|id| self.int_col(&V(id)));
                    let read = |s: usize, i: usize| src[s].int(i);
                    macro_rules! ints {
                        ($ty:ty) => {
                            p.write(
                                |s, i| read(s, i) as $ty,
                                |s, i, out| {
                                    for (j, d) in out.iter_mut().enumerate() {
                                        *d = read(s, i + j) as $ty;
                                    }
                                },
                            )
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
            _ => {
                // Gather already rebuilds list bounds, sum lanes and routes. Give it the
                // spans of selected payload, preserving long blocks without expanding them.
                let (mut tags, mut starts, mut lens) = (Vec::new(), Vec::new(), Vec::new());
                let mut span = |s, i, n| {
                    if tags.last() == Some(&s) && starts.last().unwrap() + lens.last().unwrap() == i {
                        *lens.last_mut().unwrap() += n;
                    } else {
                        tags.push(s);
                        starts.push(i);
                        lens.push(n);
                    }
                };
                for &op in &p.ops {
                    match op {
                        Op::Block { side, start, n } => span(side, start, n),
                        Op::Mixed(w) => {
                            let mut picks = [(0, 0); 65];
                            let n = w.write(&mut picks, |s, i| (s, i));
                            for &(s, i) in &picks[..n] {
                                span(s, i, 1);
                            }
                        }
                    }
                }
                V(self.gather_runs(&ids, &tags, &starts, Lens::Each(&lens)))
            }
        }
    }
}
