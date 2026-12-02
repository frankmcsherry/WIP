//! Columns: the only data that is reference counted.
//!
//! A column the arena owns, or one that leaves it, is a `Vec` (behind an `Arc` once shared). A
//! column read from an input buffer is a [`Lane`]: a `&mut` range of that buffer, borrowed for
//! the life of the arena. Lanes never reach storage: `extract` copies the ones its output reaches.

use std::ops::Range;
use std::sync::Arc;

/// The element type of a column. This is storage, not meaning: whether a `u8` column holds
/// bytes of text or small integers is for the layer above to say.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    I64,
    U8,
    F64,
}

/// A lane borrowed from an input buffer: a writable range of it, held for the life of the arena
/// that evaluates over it. Lanes of one buffer never overlap ([`parcel`]).
pub enum Lane<'a> {
    I64(&'a mut [i64]),
    U8(&'a mut [u8]),
    F64(&'a mut [f64]),
}

/// Where a column's elements live.
pub enum Store {
    I64(Vec<i64>),
    U8(Vec<u8>),
    F64(Vec<f64>),
}

/// A column's elements, read-only, wherever they live.
#[derive(Clone, Copy)]
pub enum ColRef<'s> {
    I64(&'s [i64]),
    U8(&'s [u8]),
    F64(&'s [f64]),
}

/// An element type a column can hold: one line per type below, and the matches on `Kind`,
/// `Store`, `Lane` and `ColRef` are written once, generically, through it.
pub trait Elem: bytemuck::Pod + Default {
    const KIND: Kind;
    fn store(v: Vec<Self>) -> Store;
    fn of_store(s: &Store) -> Option<&[Self]>;
    fn of_store_mut(s: &mut Store) -> Option<&mut [Self]>;
    fn lane(s: &mut [Self]) -> Lane<'_>;
    fn of_lane<'b>(l: &'b Lane) -> Option<&'b [Self]>;
    fn of_lane_mut<'b>(l: &'b mut Lane) -> Option<&'b mut [Self]>;
    fn col_ref(s: &[Self]) -> ColRef<'_>;
    fn of_ref(r: ColRef<'_>) -> Option<&[Self]>;
}

macro_rules! elems {
    ($($t:ty => $V:ident),* $(,)?) => {$(
        impl Elem for $t {
            const KIND: Kind = Kind::$V;
            fn store(v: Vec<Self>) -> Store { Store::$V(v) }
            fn of_store(s: &Store) -> Option<&[Self]> { if let Store::$V(v) = s { Some(v) } else { None } }
            fn of_store_mut(s: &mut Store) -> Option<&mut [Self]> { if let Store::$V(v) = s { Some(v) } else { None } }
            fn lane(s: &mut [Self]) -> Lane<'_> { Lane::$V(s) }
            fn of_lane<'b>(l: &'b Lane) -> Option<&'b [Self]> { if let Lane::$V(s) = l { Some(s) } else { None } }
            fn of_lane_mut<'b>(l: &'b mut Lane) -> Option<&'b mut [Self]> { if let Lane::$V(s) = l { Some(s) } else { None } }
            fn col_ref(s: &[Self]) -> ColRef<'_> { ColRef::$V(s) }
            fn of_ref(r: ColRef<'_>) -> Option<&[Self]> { if let ColRef::$V(s) = r { Some(s) } else { None } }
        }
    )*};
}
elems! { i64 => I64, u8 => U8, f64 => F64 }

/// Run `$body` with `$T` bound to the element type that `$kind` names.
#[macro_export]
macro_rules! by_kind {
    ($kind:expr, $T:ident => $body:expr) => {
        match $kind {
            $crate::col::Kind::I64 => { type $T = i64; $body }
            $crate::col::Kind::U8 => { type $T = u8; $body }
            $crate::col::Kind::F64 => { type $T = f64; $body }
        }
    };
}

impl Lane<'_> {
    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match self {
            Lane::I64(s) => { let all = std::mem::take(s); *s = &mut all[..n]; }
            Lane::U8(s) => { let all = std::mem::take(s); *s = &mut all[..n]; }
            Lane::F64(s) => { let all = std::mem::take(s); *s = &mut all[..n]; }
        }
    }
    pub fn kind(&self) -> Kind { match self { Lane::I64(_) => Kind::I64, Lane::U8(_) => Kind::U8, Lane::F64(_) => Kind::F64 } }
    pub fn len(&self) -> usize { self.view().len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    pub fn view(&self) -> ColRef<'_> {
        match self { Lane::I64(s) => ColRef::I64(s), Lane::U8(s) => ColRef::U8(s), Lane::F64(s) => ColRef::F64(s) }
    }
}

impl<'s> ColRef<'s> {
    /// The elements, as type `T`; panics if the column holds another type.
    pub fn get<T: Elem>(self) -> &'s [T] { T::of_ref(self).unwrap_or_else(|| panic!("column is not {:?}", T::KIND)) }
    pub fn i64s(self) -> &'s [i64] { self.get() }
    pub fn u8s(self) -> &'s [u8] { self.get() }
    pub fn kind(self) -> Kind { match self { ColRef::I64(_) => Kind::I64, ColRef::U8(_) => Kind::U8, ColRef::F64(_) => Kind::F64 } }
    pub fn len(self) -> usize { by_kind!(self.kind(), T => self.get::<T>().len()) }
    pub fn is_empty(self) -> bool { self.len() == 0 }
    /// The first `n` elements, as an owned column.
    pub fn prefix(self, n: usize) -> ColData { by_kind!(self.kind(), T => ColData::new(self.get::<T>()[..n].to_vec())) }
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
        out[i] = Some(by_kind!(*kind, T => {
            let elems: &mut [T] = bytemuck::cast_slice_mut(mine);
            assert!(len <= elems.len(), "parcel: lane length does not fit its words");
            T::lane(&mut elems[..len])
        }));
    }
    out.into_iter().map(|l| l.expect("every lane is placed")).collect()
}


/// A column's buffer and its element type.
pub struct ColData {
    pub store: Store,
}

/// A shared column: the one reference-counted type.
pub type Col = Arc<ColData>;

impl ColData {
    pub fn new<T: Elem>(v: Vec<T>) -> Self { ColData { store: T::store(v) } }
    pub fn i64(v: Vec<i64>) -> Self { Self::new(v) }
    pub fn u8(v: Vec<u8>) -> Self { Self::new(v) }
    pub fn f64(v: Vec<f64>) -> Self { Self::new(v) }

    pub fn view(&self) -> ColRef<'_> {
        match &self.store { Store::I64(v) => ColRef::I64(v), Store::U8(v) => ColRef::U8(v), Store::F64(v) => ColRef::F64(v) }
    }
    pub fn kind(&self) -> Kind { self.view().kind() }
    pub fn len(&self) -> usize { self.view().len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match &mut self.store { Store::I64(v) => v.truncate(n), Store::U8(v) => v.truncate(n), Store::F64(v) => v.truncate(n) }
    }

    pub fn get<T: Elem>(&self) -> &[T] { self.view().get() }
    pub fn i64s(&self) -> &[i64] { self.get() }
    pub fn u8s(&self) -> &[u8] { self.get() }

    /// The elements, writable. The caller has `&mut`, so it holds the only reference.
    pub fn get_mut<T: Elem>(&mut self) -> &mut [T] {
        T::of_store_mut(&mut self.store).unwrap_or_else(|| panic!("column is not {:?}", T::KIND))
    }
    pub fn i64s_mut(&mut self) -> &mut [i64] { self.get_mut() }
}

impl std::fmt::Debug for ColData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Col({:?}, {} rows)", self.kind(), self.len())
    }
}

/// A float's order key: its bits, flipped so that unsigned order is the float's total order.
pub fn key(f: f64) -> u64 {
    let b = f.to_bits();
    if b >> 63 == 1 { !b } else { b ^ (1 << 63) }
}
