//! Columns: the only data that is reference counted.
//!
//! A column the arena owns, or one that leaves it, is a `Vec` (behind an `Arc` once shared). A
//! column read from an input buffer is a [`Lane`]: a `&mut` range of that buffer, borrowed for
//! the life of the arena. Lanes never reach storage: `extract` copies the ones its output reaches.
//!
//! An integer column is stored as `i64`, as `u8`, or affine. The ways to read one, by how much of
//! it a kernel reads:
//! - [`with_int_slice!`](crate::with_int_slice): every element, as a slice at the column's own storage, in a loop
//!   compiled per storage (an affine column is written out first).
//! - [`with_ints!`](crate::with_ints): elements at rows the kernel names, through a reader compiled per storage.
//! - [`ColRef::map_ints`]: every element through a function, collected.
//! - [`ColRef::int`]: one element, matching the storage on each call.
//! - `Heap::ints`: every element as `i64`, borrowed or widened into a copy.
//!
//! The order kernels read order words, which cover floats too, through `with_words!`
//! (`kernels/order.rs`).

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
    /// Integers that are a function of their position, held as that function.
    Affine(Affine),
}

/// A column of `len` integers whose element `i` is `a + b * i`, held without a buffer. It covers
/// every column whose values follow from their position: a constant (`b = 0`), the row numbers
/// (`a = 0, b = 1`), and the row ends of rows of one length `k` (`a = b = k`). Its kind is `I64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Affine {
    pub a: i64,
    pub b: i64,
    pub len: usize,
}

impl Affine {
    pub fn constant(a: i64, len: usize) -> Self { Affine { a, b: 0, len } }
    pub fn iota(len: usize) -> Self { Affine { a: 0, b: 1, len } }
    /// The row ends of `len` rows of `k` elements each.
    pub fn stride(k: usize, len: usize) -> Self { Affine { a: k as i64, b: k as i64, len } }
    #[inline]
    pub fn at(&self, i: usize) -> i64 { self.a + self.b * i as i64 }
    /// The values in a buffer (a constant as a fill, which a zero makes a zeroed allocation).
    pub fn to_vec(&self) -> Vec<i64> {
        if self.b == 0 { vec![self.a; self.len] } else { (0..self.len).map(|i| self.at(i)).collect() }
    }
}

/// A column's elements, read-only, wherever they live.
#[derive(Clone, Copy)]
pub enum ColRef<'s> {
    I64(&'s [i64]),
    U8(&'s [u8]),
    F64(&'s [f64]),
    /// No slice to borrow: read it with [`ColRef::int`], or materialize it.
    Affine(Affine),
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

/// Bind `$f` to a reader of an integer column's elements, `$f(i)` the `i`th as an `i64`, and
/// evaluate `$body`: the storage is matched once, and the body's loop is compiled per storage.
#[macro_export]
macro_rules! with_ints {
    ($c:expr, |$f:ident| $body:expr) => {
        match $c {
            $crate::col::ColRef::I64(s) => { let $f = |i: usize| s[i]; $body }
            $crate::col::ColRef::U8(s) => { let $f = |i: usize| s[i] as i64; $body }
            $crate::col::ColRef::Affine(a) => { let $f = |i: usize| a.at(i); $body }
            $crate::col::ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    };
}

/// Bind `$xs` to an integer column as a slice at its own storage (`&[i64]` or `&[u8]`; an affine
/// column is written out), and evaluate `$body`, which reads elements through `i64::from`: the
/// storage is matched once, and the body's loop is compiled per storage, with no widening copy.
#[macro_export]
macro_rules! with_int_slice {
    ($c:expr, |$xs:ident| $body:expr) => {
        match $c {
            $crate::col::ColRef::I64($xs) => $body,
            $crate::col::ColRef::U8($xs) => $body,
            $crate::col::ColRef::Affine(a) => { let v = a.to_vec(); let $xs = &v[..]; $body }
            $crate::col::ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    };
}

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
    /// The elements, as type `T`; panics if the column holds another type, or is affine.
    pub fn get<T: Elem>(self) -> &'s [T] { T::of_ref(self).unwrap_or_else(|| panic!("column is not a slice of {:?}", T::KIND)) }
    pub fn i64s(self) -> &'s [i64] { self.get() }
    pub fn kind(self) -> Kind {
        match self { ColRef::I64(_) | ColRef::Affine(_) => Kind::I64, ColRef::U8(_) => Kind::U8, ColRef::F64(_) => Kind::F64 }
    }
    pub fn len(self) -> usize {
        match self { ColRef::I64(s) => s.len(), ColRef::U8(s) => s.len(), ColRef::F64(s) => s.len(), ColRef::Affine(f) => f.len }
    }
    pub fn is_empty(self) -> bool { self.len() == 0 }
    /// Integer `i`, from any integer storage.
    #[inline]
    pub fn int(self, i: usize) -> i64 {
        match self { ColRef::I64(s) => s[i], ColRef::U8(s) => s[i] as i64, ColRef::Affine(f) => f.at(i), ColRef::F64(_) => panic!("integers expected, found floats") }
    }
    /// The integers, each through `f`, collected: one match on the storage, not one per element.
    pub fn map_ints<R>(self, f: impl Fn(i64) -> R) -> Vec<R> {
        match self {
            ColRef::I64(s) => s.iter().map(|&x| f(x)).collect(),
            ColRef::U8(s) => s.iter().map(|&x| f(x as i64)).collect(),
            ColRef::Affine(a) => (0..a.len).map(|i| f(a.at(i))).collect(),
            ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    }
    pub fn affine(self) -> Option<Affine> { if let ColRef::Affine(f) = self { Some(f) } else { None } }
    /// The first `n` elements, as an owned column (an affine column stays affine).
    pub fn prefix(self, n: usize) -> ColData {
        match self {
            ColRef::Affine(f) => ColData::affine(Affine { len: n, ..f }),
            _ => by_kind!(self.kind(), T => ColData::new(self.get::<T>()[..n].to_vec())),
        }
    }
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
    pub fn affine(f: Affine) -> Self { ColData { store: Store::Affine(f) } }

    pub fn view(&self) -> ColRef<'_> {
        match &self.store {
            Store::I64(v) => ColRef::I64(v), Store::U8(v) => ColRef::U8(v), Store::F64(v) => ColRef::F64(v),
            Store::Affine(f) => ColRef::Affine(*f),
        }
    }
    pub fn kind(&self) -> Kind { self.view().kind() }
    pub fn len(&self) -> usize { self.view().len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match &mut self.store {
            Store::I64(v) => v.truncate(n), Store::U8(v) => v.truncate(n), Store::F64(v) => v.truncate(n),
            Store::Affine(f) => f.len = f.len.min(n),
        }
    }

    pub fn get<T: Elem>(&self) -> &[T] { self.view().get() }

    /// The elements, writable. The caller has `&mut`, so it holds the only reference.
    pub fn get_mut<T: Elem>(&mut self) -> &mut [T] {
        T::of_store_mut(&mut self.store).unwrap_or_else(|| panic!("column is not a slice of {:?}", T::KIND))
    }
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
