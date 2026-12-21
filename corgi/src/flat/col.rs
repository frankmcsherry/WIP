//! Columns: the only data that is reference counted.
//!
//! A column may be owned by the arena, shared through an Arc or borrowed from an input
//! buffer as a read-only [`Lane`]. An op that would write to a lane in place writes
//! a new column instead.
//!
//! An integer column is stored as `i64`, as `u8`, or affine. The ways to read one, by how much of
//! it a kernel reads:
//! - `with_int_slice!`: every element, as a slice at the column's own storage, in a loop
//!   compiled per storage (an affine column is written out first).
//! - [`crate::with_ints!`]: elements at rows the kernel names, through a reader compiled per storage.
//! - [`ColRef::map_ints`]: every element through a function, collected.
//! - [`ColRef::int`]: one element, matching the storage on each call.
//! - `Heap::ints`: every element as `i64`, borrowed or widened into a copy.
//!
//! The order kernels read order words, which cover floats too, through `with_words!`
//! (`kernels/order.rs`).

use std::sync::Arc;

/// The element type of a column. This is storage, not meaning: whether a `u8` column holds
/// bytes of text or small integers is for the layer above to say.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    I64,
    U8,
    F64,
}

impl Kind {
    /// An integer storage (corgi's `Int`), of either width.
    pub fn is_int(self) -> bool { !matches!(self, Kind::F64) }
}

/// A lane borrowed from an input: a read-only range of its buffer, held for the life of the arena
/// that evaluates over it.
#[derive(Clone, Copy)]
pub enum Lane<'a> {
    I64(&'a [i64]),
    U8(&'a [u8]),
    F64(&'a [f64]),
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
/// (`a = 0, b = 1`), and the row ends of rows of one length `k` (`a = b = k`). Its kind is `I64`;
/// a leaf over a byte constant names `U8` in its header (see `Heap::affine_leaf`).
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

/// A borrowed integer column for [`crate::with_ints!`].
/// See [`crate::Field::int_reader`] and [`crate::Heap::int_reader`].
#[derive(Clone, Copy)]
pub struct IntReader<'a>(ColRef<'a>);

// Allow Corgi kernels to pass their ColRef directly to the same macro.
#[doc(hidden)]
impl<'a> From<ColRef<'a>> for IntReader<'a> {
    fn from(col: ColRef<'a>) -> Self {
        assert!(col.kind().is_int(), "integers expected, found floats");
        Self(col)
    }
}

impl<'a> IntReader<'a> {
    pub fn len(self) -> usize { self.0.len() }
    pub fn is_empty(self) -> bool { self.len() == 0 }

    // The public macro needs these projections. Keep the storage types private.
    #[doc(hidden)]
    pub fn __words(self) -> Option<impl Fn(usize) -> i64 + Copy + 'a> {
        let ColRef::I64(xs) = self.0 else { return None };
        Some(move |i| xs[i])
    }

    #[doc(hidden)]
    pub fn __bytes(self) -> Option<impl Fn(usize) -> i64 + Copy + 'a> {
        let ColRef::U8(xs) = self.0 else { return None };
        Some(move |i| i64::from(xs[i]))
    }

    #[doc(hidden)]
    pub fn __affine(self) -> Option<impl Fn(usize) -> i64 + Copy + 'a> {
        let ColRef::Affine(f) = self.0 else { return None };
        Some(move |i| { assert!(i < f.len, "integer index out of bounds"); f.at(i) })
    }

    // A common reader type lets the loop index sources without a storage match.
    #[doc(hidden)]
    pub fn __table<R: Fn(usize) -> i64>(cols: &[Self], project: impl Fn(Self) -> Option<R>)
        -> Option<impl Fn(usize, usize) -> i64>
    {
        let readers = cols.iter().copied().map(project).collect::<Option<Vec<_>>>()?;
        Some(move |s: usize, i| readers[s](i))
    }

    pub(crate) fn into_cow(self) -> std::borrow::Cow<'a, [i64]> {
        use std::borrow::Cow;
        match self.0 {
            ColRef::I64(xs) => Cow::Borrowed(xs),
            ColRef::U8(xs) => Cow::Owned(xs.iter().map(|&x| i64::from(x)).collect()),
            ColRef::Affine(f) => Cow::Owned(f.to_vec()),
            ColRef::F64(_) => unreachable!(),
        }
    }
}

/// An element type a column can hold: one line per type below, and the matches on `Kind`,
/// `Store`, `Lane` and `ColRef` are written once, generically, through it.
pub trait Elem: bytemuck::Pod + Default {
    const KIND: Kind;
    fn store(v: Vec<Self>) -> Store;
    fn of_store_mut(s: &mut Store) -> Option<&mut [Self]>;
    fn lane(s: &[Self]) -> Lane<'_>;
    fn of_ref(r: ColRef<'_>) -> Option<&[Self]>;
}

macro_rules! elems {
    ($($t:ty => $V:ident),* $(,)?) => {$(
        impl Elem for $t {
            const KIND: Kind = Kind::$V;
            fn store(v: Vec<Self>) -> Store { Store::$V(v) }
            fn of_store_mut(s: &mut Store) -> Option<&mut [Self]> { if let Store::$V(v) = s { Some(v) } else { None } }
            fn lane(s: &[Self]) -> Lane<'_> { Lane::$V(s) }
            fn of_ref(r: ColRef<'_>) -> Option<&[Self]> { if let ColRef::$V(s) = r { Some(s) } else { None } }
        }
    )*};
}
elems! { i64 => I64, u8 => U8, f64 => F64 }

/// Dispatch on storage once per invocation. Put the loop inside the macro.
/// For one [`IntReader`](crate::IntReader), `read(row)` returns an `i64` without allocating.
///
/// For a slice of readers, `read(source, row)` uses a table with one entry per
/// source. Both readers are `Copy`. Mixed storage runs the caller's `else`
/// expression. Neither form expands the columns. Out-of-bounds indices panic.
///
/// ```
/// use corgi::{Heap, with_ints};
/// let mut h = Heap::new();
/// let a = h.u8(vec![10, 20, 30]);
/// let b = h.i64(vec![1, 2, 3]);
/// let cols = [h.int_reader(&a), h.int_reader(&b)];
/// let sum = with_ints!(cols[0], |read| (0..cols[0].len()).map(read).sum::<i64>());
/// assert_eq!(sum, 60);
/// // For sparse picks, dispatch per pick on mixed storage. For dense scans,
/// // process each column with its own single-column invocation instead.
/// fn total(read: impl Fn(usize, usize) -> i64) -> i64 {
///     [(0, 2), (1, 0)].iter().map(|&(s, i)| read(s, i)).sum()
/// }
/// let sum = with_ints!(&cols, |read| total(read),
///     else total(|s, i| with_ints!(cols[s], |one| one(i))));
/// assert_eq!(sum, 31);
/// h.release(a);
/// h.release(b);
/// ```
#[macro_export]
macro_rules! with_ints {
    ($col:expr, |$read:ident| $body:expr) => {{
        // Keep the original type for the affine read. Public IntReader checks
        // the index. Internal ColRef callers have established bounds already.
        let source = $col;
        let col = $crate::IntReader::from(source);
        if let ::core::option::Option::Some($read) = col.__words() { $body }
        else if let ::core::option::Option::Some($read) = col.__bytes() { $body }
        else if let ::core::option::Option::Some($read) = source.__affine() { $body }
        else { ::core::unreachable!() }
    }};
    ($cols:expr, |$read:ident| $body:expr, else $mixed:expr) => {{
        let cols: &[$crate::IntReader<'_>] = $cols;
        if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__words) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__bytes) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__affine) { $body }
        else { $mixed }
    }};
}

/// Bind `$xs` to an integer column as a slice at its own storage (`&[i64]` or `&[u8]`; an affine
/// column is written out), and evaluate `$body`, which reads elements through `i64::from`: the
/// storage is matched once, and the body's loop is compiled per storage, with no widening copy.
macro_rules! with_int_slice {
    ($c:expr, |$xs:ident| $body:expr) => {
        match $c {
            $crate::flat::col::ColRef::I64($xs) => $body,
            $crate::flat::col::ColRef::U8($xs) => $body,
            $crate::flat::col::ColRef::Affine(a) => { let v = a.to_vec(); let $xs = &v[..]; $body }
            $crate::flat::col::ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    };
}

/// Run `$body` with `$T` bound to the element type that `$kind` names.
macro_rules! by_kind {
    ($kind:expr, $T:ident => $body:expr) => {
        match $kind {
            $crate::flat::col::Kind::I64 => { type $T = i64; $body }
            $crate::flat::col::Kind::U8 => { type $T = u8; $body }
            $crate::flat::col::Kind::F64 => { type $T = f64; $body }
        }
    };
}

pub(crate) use {by_kind, with_int_slice, with_ints};

impl<'a> Lane<'a> {
    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match self {
            Lane::I64(s) => *s = &s[..n],
            Lane::U8(s) => *s = &s[..n],
            Lane::F64(s) => *s = &s[..n],
        }
    }
    pub fn kind(&self) -> Kind { match self { Lane::I64(_) => Kind::I64, Lane::U8(_) => Kind::U8, Lane::F64(_) => Kind::F64 } }
    pub fn len(&self) -> usize { self.view().len() }
    pub fn view(&self) -> ColRef<'a> {
        match self { Lane::I64(s) => ColRef::I64(s), Lane::U8(s) => ColRef::U8(s), Lane::F64(s) => ColRef::F64(s) }
    }
}

impl<'s> ColRef<'s> {
    // Kernels establish bounds before reading. Check their invariant in debug builds.
    pub(crate) fn __affine(self) -> Option<impl Fn(usize) -> i64 + Copy> {
        let ColRef::Affine(f) = self else { return None };
        Some(move |i| { debug_assert!(i < f.len); f.at(i) })
    }

    /// The elements, as type `T`; panics if the column holds another type, or is affine.
    pub fn get<T: Elem>(self) -> &'s [T] { T::of_ref(self).unwrap_or_else(|| panic!("column is not a slice of {:?}", T::KIND)) }
    pub fn i64s(self) -> &'s [i64] { self.get() }
    pub fn kind(self) -> Kind {
        match self { ColRef::I64(_) | ColRef::Affine(_) => Kind::I64, ColRef::U8(_) => Kind::U8, ColRef::F64(_) => Kind::F64 }
    }
    pub fn len(self) -> usize {
        match self { ColRef::I64(s) => s.len(), ColRef::U8(s) => s.len(), ColRef::F64(s) => s.len(), ColRef::Affine(f) => f.len }
    }
    /// Integer `i`, from any integer storage.
    #[inline]
    pub fn int(self, i: usize) -> i64 {
        match self { ColRef::I64(s) => s[i], ColRef::U8(s) => s[i] as i64, ColRef::Affine(f) => f.at(i), ColRef::F64(_) => panic!("integers expected, found floats") }
    }
    /// Repeat entry zero without retaining a reference to this column.
    pub(crate) fn repeat_first(self, rows: usize) -> ColData {
        match self {
            ColRef::F64(xs) => ColData::f64(vec![xs[0]; rows]),
            _ => ColData::affine(Affine::constant(self.int(0), rows)),
        }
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

/// Borrow a lane of `len` elements from aligned words. The read-only
/// lanes may overlap. Word alignment suffices for each bytemuck cast.
pub(crate) fn parcel_lane(buf: &[i64], kind: Kind, len: usize) -> Lane<'_> {
    by_kind!(kind, T => {
        let elems: &[T] = bytemuck::cast_slice(buf);
        assert!(len <= elems.len(), "parcel: lane length does not fit its words");
        T::lane(&elems[..len])
    })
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

    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match &mut self.store {
            Store::I64(v) => v.truncate(n), Store::U8(v) => v.truncate(n), Store::F64(v) => v.truncate(n),
            Store::Affine(f) => f.len = f.len.min(n),
        }
    }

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

/// A computed float, with a NaN made the one positive quiet NaN: a NaN's sign and payload are
/// whatever the hardware gives, so a result keeps none of them (corgi's rule). Input data keeps
/// every bit.
#[inline]
pub fn canon(x: f64) -> f64 { if x.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else { x } }

/// The order key stored in float leaves and immediate constants.
/// Negatives flip every bit and the rest flip the sign bit, so unsigned order is `f64::total_cmp`.
pub fn key(f: f64) -> u64 {
    let b = f.to_bits();
    if b >> 63 == 1 { !b } else { b ^ (1 << 63) }
}

/// Decode a float order key without copying the column, preserving every input bit.
pub(crate) fn f64_of_key(k: u64) -> f64 {
    f64::from_bits(if k >> 63 == 1 { k ^ (1 << 63) } else { !k })
}
