//! Columns: the only data that is reference counted.
//!
//! A column the arena owns, or one that leaves it, is a `Vec` (behind an `Arc` once shared). A
//! column read from an input buffer is a [`Lane`]: a `&mut` range of that buffer, borrowed for
//! the life of the arena. Lanes never reach storage: `extract` copies the ones its output reaches.

use std::ops::Range;
use std::sync::Arc;

/// The element type of a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    I64,
    U8,
}

/// A lane borrowed from an input buffer: a writable range of it, held for the life of the arena
/// that evaluates over it. Lanes of one buffer never overlap ([`parcel`]).
pub enum Lane<'a> {
    I64(&'a mut [i64]),
    U8(&'a mut [u8]),
}

impl Lane<'_> {
    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match self {
            Lane::I64(s) => { let all = std::mem::take(s); *s = &mut all[..n]; }
            Lane::U8(s) => { let all = std::mem::take(s); *s = &mut all[..n]; }
        }
    }
    pub fn kind(&self) -> Kind { match self { Lane::I64(_) => Kind::I64, Lane::U8(_) => Kind::U8 } }
    pub fn len(&self) -> usize { match self { Lane::I64(s) => s.len(), Lane::U8(s) => s.len() } }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
}

/// Parcel one buffer of words into lanes: lane `i` is `(kind, words, len)`, the word range it
/// occupies and how many elements of `kind` it holds. Ranges must be disjoint and in bounds, and
/// `len` must fit in the range. Lanes come back in the order given. Nothing is copied or
/// allocated beyond the returned vector and a sort scratch.
///
/// Starting from words makes every lane 8-byte aligned: an `i64` lane is a subslice, and a `u8`
/// lane is cast down with bytemuck, which cannot fail. The lanes are disjoint `&mut` borrows,
/// made with `split_at_mut`, so the borrow checker guarantees what the slab version argued.
pub fn parcel<'a>(buf: &'a mut [i64], lanes: &[(Kind, Range<usize>, usize)]) -> Vec<Lane<'a>> {
    let mut order: Vec<usize> = (0..lanes.len()).collect();
    order.sort_by_key(|&i| lanes[i].1.start);
    let mut out: Vec<Option<Lane<'a>>> = (0..lanes.len()).map(|_| None).collect();
    let mut rest: &'a mut [i64] = buf;
    let mut at = 0;
    for i in order {
        let (kind, words, len) = (&lanes[i].0, &lanes[i].1, lanes[i].2);
        assert!(words.start >= at, "parcel: lanes overlap");
        assert!(words.end - at <= rest.len(), "parcel: lane past the buffer");
        let (_, tail) = std::mem::take(&mut rest).split_at_mut(words.start - at);
        let (mine, tail) = tail.split_at_mut(words.len());
        rest = tail;
        at = words.end;
        out[i] = Some(match kind {
            Kind::I64 => { assert!(len <= mine.len(), "parcel: lane length does not fit its words"); Lane::I64(&mut mine[..len]) }
            Kind::U8 => {
                let bytes: &mut [u8] = bytemuck::cast_slice_mut(mine);
                assert!(len <= bytes.len(), "parcel: lane length does not fit its words");
                Lane::U8(&mut bytes[..len])
            }
        });
    }
    out.into_iter().map(|l| l.expect("every lane is placed")).collect()
}

/// Where a column's elements live.
pub enum Store {
    I64(Vec<i64>),
    U8(Vec<u8>),
}

/// A column's buffer and its element type.
pub struct ColData {
    pub store: Store,
}

/// A shared column: the one reference-counted type.
pub type Col = Arc<ColData>;

impl ColData {
    pub fn i64(v: Vec<i64>) -> Self { ColData { store: Store::I64(v) } }
    pub fn u8(v: Vec<u8>) -> Self { ColData { store: Store::U8(v) } }

    pub fn kind(&self) -> Kind {
        match &self.store {
            Store::I64(_) => Kind::I64,
            Store::U8(_) => Kind::U8,
        }
    }

    pub fn len(&self) -> usize {
        match &self.store {
            Store::I64(v) => v.len(),
            Store::U8(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match &mut self.store { Store::I64(v) => v.truncate(n), Store::U8(v) => v.truncate(n) }
    }

    pub fn i64s(&self) -> &[i64] {
        match &self.store {
            Store::I64(v) => v,
            _ => panic!("column is not i64"),
        }
    }

    pub fn u8s(&self) -> &[u8] {
        match &self.store {
            Store::U8(v) => v,
            _ => panic!("column is not u8"),
        }
    }

    /// The elements, writable. The caller has `&mut`, so it holds the only reference.
    pub fn i64s_mut(&mut self) -> &mut [i64] {
        match &mut self.store {
            Store::I64(v) => v,
            _ => panic!("column is not i64"),
        }
    }

    pub fn u8s_mut(&mut self) -> &mut [u8] {
        match &mut self.store {
            Store::U8(v) => v,
            _ => panic!("column is not u8"),
        }
    }
}
