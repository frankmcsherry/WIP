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
    inputs: [usize; 2],
}

fn mask(n: usize) -> u64 {
    u64::MAX >> (64 - n)
}

impl Interleave {
    /// Append `n` consecutive candidates of one kind.
    pub fn push(&mut self, take: Take, mut n: usize) {
        if take != Take::Right {
            self.inputs[0] += n;
        }
        if take != Take::Left {
            self.inputs[1] += n;
        }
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

    fn pieces(&self, size: Option<NonZeroUsize>) -> Vec<Piece> {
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
        pieces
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
struct Piece {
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
        self.write(|s, i| src[s][i], |s, i, out| out.copy_from_slice(&src[s][i..i + out.len()]))
    }
}

impl Heap<'_> {
    /// Interleave two row sets into independently owned pieces. A match takes the left payload.
    /// The optional size counts surviving rows. An empty output has no pieces.
    pub fn interleave(&mut self, a: &V, b: &V, plan: &Interleave, size: Option<NonZeroUsize>) -> Vec<V> {
        assert_eq!([self.rows(a), self.rows(b)], plan.inputs, "interleave: source lengths");
        assert!(self.sh(a).same_type(self.sh(b)), "interleave: source types");
        plan.pieces(size).iter().map(|p| self.interleave_piece([a.0, b.0], p)).collect()
    }

    fn interleave_piece(&mut self, ids: [usize; 2], p: &Piece) -> V {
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
