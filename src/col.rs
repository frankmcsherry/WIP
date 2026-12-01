//! Columns: the only data that is reference counted.
//!
//! A column is a run of primitive elements. Its buffer is either a `Vec` it owns, or a lane of a
//! slab: a range of one `Vec<i64>` that several columns share, each over a range of its own.
//! Lanes of one slab are disjoint by construction ([`Slab::parcel`]) and a lane is never
//! duplicated (`SlabLane` is not `Clone`), so a column that holds the only reference to its
//! lane may write it in place, exactly as a column with a unique `Vec` may.

use std::ops::Range;
use std::sync::Arc;

/// The element type of a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    I64,
    U8,
}

/// One input buffer of 64-bit words, to be parcelled into lanes.
///
/// Words make every lane start 8-byte aligned, so a lane can be read as `i64` or cast down to
/// `u8` with bytemuck; the reverse cast (bytes to words) is the one that can fail, and it never
/// happens here.
pub struct Slab {
    ptr: *mut i64,
    words: usize,
    // Holds the allocation; never touched after `ptr` is taken, so `ptr` stays valid.
    _owner: Vec<i64>,
}

// The raw pointer is only dereferenced through a `SlabLane`, under the rules in the module doc.
unsafe impl Send for Slab {}
unsafe impl Sync for Slab {}

/// A range of a slab's words that one column owns. Not `Clone`: a lane has one holder.
pub struct SlabLane {
    slab: Arc<Slab>,
    words: Range<usize>,
}

impl SlabLane {
    fn words(&self) -> &[i64] {
        // In bounds by `parcel`'s check; shared reads of a range are always allowed.
        unsafe { std::slice::from_raw_parts(self.slab.ptr.add(self.words.start), self.words.len()) }
    }
    fn words_mut(&mut self) -> &mut [i64] {
        // Sound: ranges of one slab are disjoint (`parcel`), this lane is not duplicated, and
        // `&mut self` proves the caller holds the only reference to the column holding it.
        unsafe { std::slice::from_raw_parts_mut(self.slab.ptr.add(self.words.start), self.words.len()) }
    }
}

impl Slab {
    /// Parcel one buffer of words into columns: lane `i` is `(kind, words, len)`, the word
    /// range it occupies and how many elements of `kind` it holds. Ranges must be disjoint and
    /// in bounds, and `len` must fit in the range. One `Arc` is allocated for the slab, and one
    /// for each column; no element is copied.
    pub fn parcel(buf: Vec<i64>, lanes: &[(Kind, Range<usize>, usize)]) -> Vec<Col> {
        let mut order: Vec<&Range<usize>> = lanes.iter().map(|l| &l.1).collect();
        order.sort_by_key(|r| r.start);
        for pair in order.windows(2) {
            assert!(pair[0].end <= pair[1].start, "Slab::parcel: lanes overlap");
        }
        for (kind, words, len) in lanes {
            assert!(words.end <= buf.len(), "Slab::parcel: lane past the buffer");
            let room = match kind { Kind::I64 => words.len(), Kind::U8 => words.len() * 8 };
            assert!(*len <= room, "Slab::parcel: lane length does not fit its words");
        }
        let mut buf = buf;
        let slab = Arc::new(Slab { ptr: buf.as_mut_ptr(), words: buf.len(), _owner: buf });
        lanes
            .iter()
            .map(|(kind, words, len)| {
                let lane = SlabLane { slab: slab.clone(), words: words.clone() };
                Arc::new(ColData { store: Store::Slab { lane, kind: *kind, len: *len } })
            })
            .collect()
    }

    /// The number of words in the slab.
    pub fn words(&self) -> usize { self.words }
}

/// Where a column's elements live.
pub enum Store {
    I64(Vec<i64>),
    U8(Vec<u8>),
    Slab { lane: SlabLane, kind: Kind, len: usize },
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
            Store::Slab { kind, .. } => *kind,
        }
    }

    pub fn len(&self) -> usize {
        match &self.store {
            Store::I64(v) => v.len(),
            Store::U8(v) => v.len(),
            Store::Slab { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Whether the elements live in a slab lane rather than a `Vec` of their own.
    pub fn in_slab(&self) -> bool { matches!(self.store, Store::Slab { .. }) }

    pub fn i64s(&self) -> &[i64] {
        match &self.store {
            Store::I64(v) => v,
            Store::Slab { lane, kind: Kind::I64, len } => &lane.words()[..*len],
            _ => panic!("column is not i64"),
        }
    }

    pub fn u8s(&self) -> &[u8] {
        match &self.store {
            Store::U8(v) => v,
            Store::Slab { lane, kind: Kind::U8, len } => &bytemuck::cast_slice(lane.words())[..*len],
            _ => panic!("column is not u8"),
        }
    }

    /// The elements, writable. The caller has `&mut`, so it holds the only reference.
    pub fn i64s_mut(&mut self) -> &mut [i64] {
        match &mut self.store {
            Store::I64(v) => v,
            Store::Slab { lane, kind: Kind::I64, len } => &mut lane.words_mut()[..*len],
            _ => panic!("column is not i64"),
        }
    }

    pub fn u8s_mut(&mut self) -> &mut [u8] {
        match &mut self.store {
            Store::U8(v) => v,
            Store::Slab { lane, kind: Kind::U8, len } => &mut bytemuck::cast_slice_mut(lane.words_mut())[..*len],
            _ => panic!("column is not u8"),
        }
    }
}
