//! Columns: the only data that is reference counted.
//!
//! A column may be owned by the arena, shared through an Arc or borrowed from an input
//! buffer as a read-only [`Lane`]. An op that would write to a lane in place writes
//! a new column instead.
//!
//! An integer column is stored by frame of reference ([`Ints`]); a constant is width zero. A frame-of-reference
//! column holds a base and unsigned offsets of one, two, four or eight bytes, with bounds `lo ..= hi` that hold every
//! element. Element `i` is `base + offs[i]`, and that sum never passes `i64::MAX`: the base is no
//! greater than any element, and offsets order as the elements do. The width is the
//! narrowest that holds the bounds' span; the base is zero where that costs no width, so bytes of
//! text, masks, small counts, positions and row ends read as their offsets ([`plan`]). The ways to
//! read one, by how much of it a kernel reads:
//! - `with_int_slice!`: every element, as a slice of offsets and a function from an offset to its
//!   integer, in a loop compiled per width.
//! - [`crate::with_ints!`]: elements at rows the kernel names, through a reader compiled per width.
//! - [`ColRef::decode`]: a range of elements as `i64`, into a buffer: kernels that compute in
//!   blocks read each operand this way, one match on the storage per block.
//! - [`ColRef::map_ints`]: every element through a function, collected.
//! - [`ColRef::int`]: one element, matching the storage on each call.
//! - `Heap::ints`: every element as `i64`, borrowed or widened into a copy.
//!
//! Integer results are written at a width planned from bounds, through an [`IntWriter`].
//!
//! The order kernels read order words, which cover floats too, through `with_words!`
//! (`kernels/order.rs`).

use std::sync::Arc;

/// The element type of a column: integers, or floats. Integer widths are storage inside an
/// integer column, not kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Int,
    F64,
}

impl Kind {
    /// An integer storage (corgi's `Int`).
    pub fn is_int(self) -> bool { !matches!(self, Kind::F64) }
}

/// The width of a column's offsets, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Width {
    /// No offsets: every element is the base, a constant.
    W0 = 0,
    W1 = 1,
    W2 = 2,
    W4 = 4,
    W8 = 8,
}

impl Width {
    /// The largest offset the width holds.
    pub fn max(self) -> u64 {
        match self { Width::W0 => 0, Width::W1 => u8::MAX as u64, Width::W2 => u16::MAX as u64, Width::W4 => u32::MAX as u64, Width::W8 => u64::MAX }
    }
    pub fn bytes(self) -> usize { self as usize }
    /// The narrowest width whose offsets hold `span`.
    pub fn of_span(span: u64) -> Width {
        if span == 0 { Width::W0 } else if span <= u8::MAX as u64 { Width::W1 } else if span <= u16::MAX as u64 { Width::W2 } else if span <= u32::MAX as u64 { Width::W4 } else { Width::W8 }
    }
}

/// The base and width that hold integers in `lo ..= hi`: the narrowest width that holds the span,
/// and a base no greater than `lo`, from which no offset wraps. The base is zero when the values
/// fit that width from zero; else the least signed integer of the width (`i8::MIN` at one byte,
/// `i64::MIN` at eight) when they fit from there, as at eight bytes they always do; else `lo`. The
/// first two are common to many columns, whose offsets then copy and compare as they are.
pub fn plan(lo: i64, hi: i64) -> (i64, Width) {
    debug_assert!(lo <= hi, "bounds out of order: {lo} > {hi}");
    let w = Width::of_span(hi.wrapping_sub(lo) as u64);
    // The width's greatest signed integer, and its least, one further from zero.
    let most = (w.max() / 2) as i64;
    let least = -most - 1;
    let base = if lo >= 0 && hi as u64 <= w.max() { 0 } else if least <= lo && hi <= most { least } else { lo };
    (base, w)
}

/// An unsigned offset type: `()` (width zero, a constant), `u8`, `u16`, `u32` or `u64`.
pub trait Off: bytemuck::Pod + Default + Ord + std::hash::Hash + std::fmt::Debug + Send + Sync + 'static {
    const WIDTH: Width;
    /// The offset as a word.
    fn get(self) -> u64;
    /// A word as an offset, keeping its low bits.
    fn new(x: u64) -> Self;
    fn wrap(v: Vec<Self>) -> Offs;
    fn wrap_ref(s: &[Self]) -> OffsRef<'_>;
    fn of_mut(o: &mut Offs) -> Option<&mut Vec<Self>>;
}

macro_rules! offs {
    ($($t:ty => $V:ident, $W:ident),* $(,)?) => {$(
        impl Off for $t {
            const WIDTH: Width = Width::$W;
            #[inline(always)]
            fn get(self) -> u64 { self as u64 }
            #[inline(always)]
            fn new(x: u64) -> Self { x as $t }
            fn wrap(v: Vec<Self>) -> Offs { Offs::$V(v) }
            fn wrap_ref(s: &[Self]) -> OffsRef<'_> { OffsRef::$V(s) }
            fn of_mut(o: &mut Offs) -> Option<&mut Vec<Self>> { if let Offs::$V(v) = o { Some(v) } else { None } }
        }
    )*};
}
offs! { u8 => U8, W1, u16 => U16, W2, u32 => U32, W4, u64 => U64, W8 }

// Offsets of width zero occupy no memory: a `Vec<()>` of any length allocates nothing.
impl Off for () {
    const WIDTH: Width = Width::W0;
    #[inline(always)]
    fn get(self) -> u64 { 0 }
    #[inline(always)]
    fn new(_: u64) -> Self {}
    fn wrap(v: Vec<Self>) -> Offs { Offs::U0(v) }
    fn wrap_ref(s: &[Self]) -> OffsRef<'_> { OffsRef::U0(s) }
    fn of_mut(o: &mut Offs) -> Option<&mut Vec<Self>> { if let Offs::U0(v) = o { Some(v) } else { None } }
}

/// `n` offsets of width zero, borrowed for any lifetime: a slice of `()` holds no memory.
pub fn units(n: usize) -> &'static [()] { Vec::leak(vec![(); n]) }

/// Offsets, owned, at one of the five widths.
pub enum Offs {
    U0(Vec<()>),
    U8(Vec<u8>),
    U16(Vec<u16>),
    U32(Vec<u32>),
    U64(Vec<u64>),
}

/// Offsets, borrowed, as a slice of the type they are stored at. A constant's are units: a slice
/// with the column's length and no memory.
#[derive(Clone, Copy, Debug)]
pub enum OffsRef<'s> {
    U0(&'s [()]),
    U8(&'s [u8]),
    U16(&'s [u16]),
    U32(&'s [u32]),
    U64(&'s [u64]),
}

/// Bind `$s` to the offsets as a slice of their own type, and evaluate `$body`, compiled per width.
macro_rules! with_offs {
    ($o:expr, |$s:ident| $body:expr) => {
        match $o {
            $crate::flat::col::OffsRef::U0($s) => $body,
            $crate::flat::col::OffsRef::U8($s) => $body,
            $crate::flat::col::OffsRef::U16($s) => $body,
            $crate::flat::col::OffsRef::U32($s) => $body,
            $crate::flat::col::OffsRef::U64($s) => $body,
        }
    };
}

impl<'s> OffsRef<'s> {
    pub fn len(self) -> usize { with_offs!(self, |s| s.len()) }
    pub fn is_empty(self) -> bool { self.len() == 0 }
    pub(crate) fn width(self) -> Width {
        match self { OffsRef::U0(_) => Width::W0, OffsRef::U8(_) => Width::W1, OffsRef::U16(_) => Width::W2, OffsRef::U32(_) => Width::W4, OffsRef::U64(_) => Width::W8 }
    }
    /// Offset `i`, matching the width on each call.
    #[inline]
    pub(crate) fn at(self, i: usize) -> u64 { with_offs!(self, |s| s[i].get()) }
    /// The offsets as bytes, as they lie in memory (none at width zero).
    pub(crate) fn bytes(self) -> &'s [u8] {
        match self { OffsRef::U0(_) => &[], o => with_offs!(o, |s| bytemuck::cast_slice(s)) }
    }
    fn slice(self, a: usize, z: usize) -> OffsRef<'s> {
        match self { OffsRef::U0(s) => OffsRef::U0(&s[a..z]), OffsRef::U8(s) => OffsRef::U8(&s[a..z]), OffsRef::U16(s) => OffsRef::U16(&s[a..z]), OffsRef::U32(s) => OffsRef::U32(&s[a..z]), OffsRef::U64(s) => OffsRef::U64(&s[a..z]) }
    }
    pub(crate) fn to_owned(self) -> Offs { with_offs!(self, |s| Off::wrap(s.to_vec())) }
    pub(crate) fn as_ptr(self) -> *const u8 { self.bytes().as_ptr() }
}

impl Offs {
    pub fn view(&self) -> OffsRef<'_> {
        match self { Offs::U0(v) => OffsRef::U0(v), Offs::U8(v) => OffsRef::U8(v), Offs::U16(v) => OffsRef::U16(v), Offs::U32(v) => OffsRef::U32(v), Offs::U64(v) => OffsRef::U64(v) }
    }
    fn truncate(&mut self, n: usize) {
        match self { Offs::U0(v) => v.truncate(n), Offs::U8(v) => v.truncate(n), Offs::U16(v) => v.truncate(n), Offs::U32(v) => v.truncate(n), Offs::U64(v) => v.truncate(n) }
    }
}

/// Integers by frame of reference, owned: element `i` is `base + offs[i]`, wrapping, and every
/// element lies in `lo ..= hi`. No element passes `i64::MAX`, so offsets order as the elements do.
pub struct Ints {
    pub base: i64,
    pub lo: i64,
    pub hi: i64,
    pub offs: Offs,
}

/// Integers by frame of reference, borrowed (see [`Ints`]).
#[derive(Clone, Copy, Debug)]
pub struct IntRef<'s> {
    pub base: i64,
    pub lo: i64,
    pub hi: i64,
    pub offs: OffsRef<'s>,
}

/// An integer column as it is stored: element `i` is `base` plus offset `i`.
///
/// No element passes `i64::MAX`, so `base` is no greater than any element, and the offsets order
/// as the elements do: a search for `k` can search the offsets for `k - base`. A column Corgi
/// hands out ([`IntReader::lane`]) is always so, and one a host lends
/// ([`Heap::borrow_ints`](crate::Heap::borrow_ints)) must be. `i64::MIN` is a base from which no
/// eight-byte offset passes `i64::MAX`.
///
/// ```
/// use corgi::{with_offsets, Heap, IntLane, Offset};
/// /// How many elements of a sorted column are less than `k`.
/// fn below(col: IntLane, k: i64) -> usize {
///     let Some(k) = col.offset(k) else { return 0 };
///     with_offsets!(col, |xs| xs.partition_point(|x| x.word() < k))
/// }
/// let mut h = Heap::new();
/// let v = h.i64(vec![1000, 1003, 1003, 1100]);
/// assert_eq!([0, 1003, 5000].map(|k| below(h.int_reader(&v).lane(), k)), [0, 1, 4]);
/// h.release(v);
/// ```
#[derive(Clone, Copy, Debug)]
pub struct IntLane<'a> {
    pub base: i64,
    pub offs: OffsRef<'a>,
}

impl IntLane<'_> {
    /// The offset `key` would have, or `None` for one below the base, which is less than every
    /// element. It may be greater than any offset of the column's width, and `key` is then
    /// greater than every element: compare it with offsets as words ([`Offset::word`]), and do
    /// not narrow it to theirs.
    #[inline]
    pub fn offset(self, key: i64) -> Option<u64> { (key >= self.base).then(|| key.abs_diff(self.base)) }
    /// The integer that `offset`, one of the column's, stands for.
    #[inline]
    pub fn value(self, offset: impl Offset) -> i64 { self.base.wrapping_add(offset.word() as i64) }
}

/// An offset as it is stored: `()`, `u8`, `u16`, `u32` or `u64`. Offsets of a column order as its integers do.
pub trait Offset: Copy + Ord {
    fn word(self) -> u64;
}
impl Offset for () { #[inline(always)] fn word(self) -> u64 { 0 } }
impl Offset for u8 { #[inline(always)] fn word(self) -> u64 { self as u64 } }
impl Offset for u16 { #[inline(always)] fn word(self) -> u64 { self as u64 } }
impl Offset for u32 { #[inline(always)] fn word(self) -> u64 { self as u64 } }
impl Offset for u64 { #[inline(always)] fn word(self) -> u64 { self } }

/// Bind `$xs` to the offsets of an [`IntLane`](crate::IntLane), a slice of `()`, `u8`, `u16`, `u32` or
/// `u64`,
/// and evaluate `$body`, compiled for each. The width is matched once: put the loop inside. The
/// body sees offsets, not integers: [`IntLane::offset`](crate::IntLane::offset) and
/// [`IntLane::value`](crate::IntLane::value) go between the two.
#[macro_export]
macro_rules! with_offsets {
    ($lane:expr, |$xs:ident| $body:expr) => {
        match $lane.offs {
            $crate::OffsRef::U0($xs) => $body,
            $crate::OffsRef::U8($xs) => $body,
            $crate::OffsRef::U16($xs) => $body,
            $crate::OffsRef::U32($xs) => $body,
            $crate::OffsRef::U64($xs) => $body,
        }
    };
}

/// The greatest offset from `base` that does not pass `i64::MAX`.
pub fn reach(base: i64) -> u64 { i64::MAX.wrapping_sub(base) as u64 }

/// Whether offsets `s` from `base` all stay within `i64::MAX`: a pass only where the width allows
/// one that does not.
pub fn in_reach(base: i64, s: OffsRef) -> bool {
    s.width().max() <= reach(base) || with_offs!(s, |s| s.iter().fold(0, |h, x| h.max(x.get()))) <= reach(base)
}

impl<'s> From<IntLane<'s>> for IntRef<'s> {
    /// The bounds are those the base and width allow, found without reading an offset.
    fn from(l: IntLane<'s>) -> Self {
        debug_assert!(in_reach(l.base, l.offs), "an element passes i64::MAX");
        let (lo, hi) = loose(l.base, l.offs.width());
        IntRef { base: l.base, lo, hi, offs: l.offs }
    }
}

impl<'s> IntRef<'s> {
    pub fn len(self) -> usize { self.offs.len() }
    pub fn lane(self) -> IntLane<'s> { IntLane { base: self.base, offs: self.offs } }
    /// Element `i`, matching the width on each call.
    #[inline]
    pub fn at(self, i: usize) -> i64 { self.base.wrapping_add(self.offs.at(i) as i64) }
    /// Append integers `a .. z`, as words, to `out`.
    fn decode_onto(self, a: usize, z: usize, out: &mut Vec<u64>) {
        with_offs!(self.offs, |s| out.extend(s[a..z].iter().map(|x| self.base.wrapping_add(x.get() as i64) as u64)));
    }
    /// `i64` words read in place: eight-byte offsets from a base of zero.
    pub fn as_i64s(self) -> Option<&'s [i64]> {
        match self.offs { OffsRef::U64(s) if self.base == 0 => Some(bytemuck::cast_slice(s)), _ => None }
    }
    /// Bytes read in place: one-byte offsets from a base of zero.
    pub fn as_bytes(self) -> Option<&'s [u8]> {
        match self.offs { OffsRef::U8(s) if self.base == 0 => Some(s), _ => None }
    }
    /// The offsets as type `W`, if they are stored so.
    pub fn offs_as<W: Off>(self) -> Option<&'s [W]> {
        if self.offs.width() != W::WIDTH { return None; }
        if W::WIDTH == Width::W0 { return Some(bytemuck::cast_slice(units(self.len()))); }
        Some(bytemuck::cast_slice(self.offs.bytes()))
    }
    /// Over a slice of `i64` words, none negative, as eight-byte offsets from zero.
    pub fn words(s: &'s [i64]) -> Self { IntLane { base: 0, offs: OffsRef::U64(bytemuck::cast_slice(s)) }.into() }
    /// Elements `a .. z`, with the same base and bounds.
    pub fn slice(self, a: usize, z: usize) -> Self { IntRef { offs: self.offs.slice(a, z), ..self } }
    pub fn to_owned(self) -> Ints { Ints { base: self.base, lo: self.lo, hi: self.hi, offs: self.offs.to_owned() } }
    /// Whether `other` has the same base and width, so that its offsets copy with these, and
    /// compare with them as the integers do.
    pub fn same_frame(self, other: IntRef<'_>) -> bool { self.base == other.base && self.offs.width() == other.offs.width() }
}

impl Ints {
    pub fn view(&self) -> IntRef<'_> { IntRef { base: self.base, lo: self.lo, hi: self.hi, offs: self.offs.view() } }
    /// `xs`, at the width their bounds need: one pass for the bounds and one to write.
    pub fn encode(xs: &[i64]) -> Ints {
        let (lo, hi) = bounds(xs);
        Ints::encode_within(xs, lo, hi)
    }
    /// `xs`, all of which lie in `lo ..= hi`, at the width those bounds need.
    pub fn encode_within(xs: &[i64], lo: i64, hi: i64) -> Ints {
        let mut w = IntWriter::new(lo, hi, xs.len());
        w.extend(xs);
        w.finish()
    }
    /// Whether the frame holds every integer in `lo ..= hi` as an offset, none wrapping.
    pub fn holds(&self, lo: i64, hi: i64) -> bool {
        lo >= self.base && (hi as i128 - self.base as i128) <= self.offs.view().width().max() as i128
    }
    /// The base at which results in `lo ..= hi` can be written over this column's offsets, if
    /// they can: its own where the frame [`holds`](Ints::holds) them, and otherwise, eight-byte
    /// offsets being wide enough for any `i64`, the one [`plan`] would choose.
    pub fn takes(&self, lo: i64, hi: i64) -> Option<i64> {
        if self.holds(lo, hi) { return Some(self.base); }
        (self.offs.view().width() == Width::W8).then_some(if lo >= 0 { 0 } else { i64::MIN })
    }
    /// Integers `a .. z` (at most [`BLOCK`]) decoded into `buf`, which a caller keeps from block to
    /// block, passed to `f`, and written back in place as offsets from `to`: the base
    /// the column [`takes`](Ints::takes) the results at, which the caller sets, with their
    /// bounds, once every block is written.
    pub fn rewrite_block(&mut self, a: usize, z: usize, to: i64, buf: &mut Vec<i64>, f: impl FnOnce(&mut [i64])) {
        // Words from zero are the integers themselves: rewritten in place, with no copy.
        if let (0, 0, Offs::U64(s)) = (self.base, to, &mut self.offs) { return f(bytemuck::cast_slice_mut(&mut s[a..z])); }
        fn go<W: Off>(s: &mut [W], base: i64, to: i64, buf: &mut Vec<i64>, f: impl FnOnce(&mut [i64])) {
            buf.resize(s.len(), 0);
            let b = &mut buf[..];
            for (o, x) in b.iter_mut().zip(s.iter()) { *o = base.wrapping_add(x.get() as i64); }
            f(b);
            for (x, &o) in s.iter_mut().zip(b.iter()) { *x = W::new(o.wrapping_sub(to) as u64); }
        }
        let base = self.base;
        match &mut self.offs {
            Offs::U0(s) => go(&mut s[a..z], base, to, buf, f),
            Offs::U8(s) => go(&mut s[a..z], base, to, buf, f),
            Offs::U16(s) => go(&mut s[a..z], base, to, buf, f),
            Offs::U32(s) => go(&mut s[a..z], base, to, buf, f),
            Offs::U64(s) => go(&mut s[a..z], base, to, buf, f),
        }
    }
    /// Integers in `lo ..= hi` (which the caller vouches for: no pass for bounds), at eight bytes
    /// in the frame [`plan`] chooses, reusing the allocation.
    pub fn wide(v: Vec<i64>, lo: i64, hi: i64) -> Ints {
        let base = if lo >= 0 { 0 } else { i64::MIN };
        Ints { base, lo, hi, offs: Offs::U64(v.into_iter().map(|x| x.wrapping_sub(base) as u64).collect()) }
    }
    /// `n` copies of `k`: width zero, no offsets.
    pub fn constant(k: i64, n: usize) -> Ints { Ints { base: k, lo: k, hi: k, offs: Offs::U0(vec![(); n]) } }
    /// Bytes, as offsets from zero, with bounds `lo ..= hi` (which the caller vouches for).
    pub fn bytes(v: Vec<u8>, lo: i64, hi: i64) -> Ints { Ints { base: 0, lo, hi, offs: Offs::U8(v) } }
}

/// The least and greatest of `xs`, `(0, 0)` when it is empty.
pub fn bounds(xs: &[i64]) -> (i64, i64) {
    if xs.is_empty() { return (0, 0); }
    xs.iter().fold((i64::MAX, i64::MIN), |(l, h), &x| (l.min(x), h.max(x)))
}

/// Integers written at a width planned from bounds: every value pushed must lie in the bounds.
pub struct IntWriter {
    base: i64,
    lo: i64,
    hi: i64,
    offs: Offs,
    /// The offsets written so far; `offs` holds zeros past them, up to the capacity asked for.
    len: usize,
}

impl IntWriter {
    /// A writer for `cap` integers in `lo ..= hi`, at [`plan`]'s base and width. The offsets are
    /// reserved, not zeroed: zeroing them was a pass over the output before it was written.
    pub fn new(lo: i64, hi: i64, cap: usize) -> IntWriter {
        let (base, w) = plan(lo, hi);
        let offs = match w {
            Width::W0 => Offs::U0(Vec::with_capacity(cap)),
            Width::W1 => Offs::U8(Vec::with_capacity(cap)),
            Width::W2 => Offs::U16(Vec::with_capacity(cap)),
            Width::W4 => Offs::U32(Vec::with_capacity(cap)),
            Width::W8 => Offs::U64(Vec::with_capacity(cap)),
        };
        IntWriter { base, lo, hi, offs, len: 0 }
    }
    /// Append `xs`, each written as its offset from the base: one match on the width per call.
    pub fn extend(&mut self, xs: &[i64]) {
        let (base, len) = (self.base, self.len);
        debug_assert!(xs.iter().all(|&x| self.lo <= x && x <= self.hi), "a value outside the planned bounds {}..={}", self.lo, self.hi);
        fn go<W: Off>(v: &mut Vec<W>, len: usize, base: i64, xs: &[i64]) {
            v.truncate(len);
            v.extend(xs.iter().map(|&x| W::new(x.wrapping_sub(base) as u64)));
        }
        match &mut self.offs { Offs::U0(v) => go(v, len, base, xs), Offs::U8(v) => go(v, len, base, xs), Offs::U16(v) => go(v, len, base, xs), Offs::U32(v) => go(v, len, base, xs), Offs::U64(v) => go(v, len, base, xs) }
        self.len += xs.len();
    }
    /// Append `f(x, y)` over pairs of `xs` and `ys`, written as offsets in the same loop that
    /// computes them: one match on the width per call.
    #[inline]
    pub fn extend_zip(&mut self, xs: &[i64], ys: &[i64], f: impl Fn(i64, i64) -> i64) {
        let (base, len, n) = (self.base, self.len, xs.len().min(ys.len()));
        #[inline(always)]
        fn go<W: Off>(v: &mut Vec<W>, len: usize, base: i64, xs: &[i64], ys: &[i64], f: impl Fn(i64, i64) -> i64) {
            v.truncate(len);
            v.extend(xs.iter().zip(ys).map(|(&x, &y)| W::new(f(x, y).wrapping_sub(base) as u64)));
        }
        let (xs, ys) = (&xs[..n], &ys[..n]);
        match &mut self.offs { Offs::U0(v) => go(v, len, base, xs, ys, f), Offs::U8(v) => go(v, len, base, xs, ys, f), Offs::U16(v) => go(v, len, base, xs, ys, f), Offs::U32(v) => go(v, len, base, xs, ys, f), Offs::U64(v) => go(v, len, base, xs, ys, f) }
        self.len += n;
    }
    /// Append `f(x)` over `xs`, written as offsets in the same loop that computes them.
    #[inline]
    pub fn extend_map(&mut self, xs: &[i64], f: impl Fn(i64) -> i64) {
        let (base, len) = (self.base, self.len);
        #[inline(always)]
        fn go<W: Off>(v: &mut Vec<W>, len: usize, base: i64, xs: &[i64], f: impl Fn(i64) -> i64) {
            v.truncate(len);
            v.extend(xs.iter().map(|&x| W::new(f(x).wrapping_sub(base) as u64)));
        }
        match &mut self.offs { Offs::U0(v) => go(v, len, base, xs, f), Offs::U8(v) => go(v, len, base, xs, f), Offs::U16(v) => go(v, len, base, xs, f), Offs::U32(v) => go(v, len, base, xs, f), Offs::U64(v) => go(v, len, base, xs, f) }
        self.len += xs.len();
    }
    /// Append rows `a .. z` (at most [`BLOCK`]) of `c`, decoded, to a writer of eight-byte
    /// offsets, passed to `f` where they lie, to become the offsets of the results: `f` is given
    /// the writer's base to subtract. `false`, with nothing done, at any other width, or where
    /// `c` holds words that can be read with no decode. Decoding into a buffer apart and
    /// writing from there took nearly twice the time (0.34 against 0.19 ns an element, four
    /// bytes to eight, at 2^20 rows).
    #[inline]
    pub fn extend_decoded(&mut self, c: ColRef<'_>, a: usize, z: usize, f: impl FnOnce(&mut [i64], i64)) -> bool {
        let (Offs::U64(v), ColRef::Int(r)) = (&mut self.offs, c) else { return false };
        if r.as_i64s().is_some() { return false; }
        v.truncate(self.len);
        r.decode_onto(a, z, v);
        f(bytemuck::cast_slice_mut(&mut v[self.len..]), self.base);
        self.len += z - a;
        true
    }
    /// Append `0 .. k` for each `k` of `ks` (nothing for `k <= 0`), and return the length after
    /// each: one match on the width per call.
    pub fn extend_iotas(&mut self, ks: &[i64]) -> Vec<usize> {
        let (base, len) = (self.base, self.len);
        fn go<W: Off>(v: &mut Vec<W>, len: usize, base: i64, ks: &[i64]) -> Vec<usize> {
            v.truncate(len);
            ks.iter().map(|&k| { v.extend((0..k.max(0)).map(|j| W::new(j.wrapping_sub(base) as u64))); v.len() }).collect()
        }
        let ends = match &mut self.offs { Offs::U0(v) => go(v, len, base, ks), Offs::U8(v) => go(v, len, base, ks), Offs::U16(v) => go(v, len, base, ks), Offs::U32(v) => go(v, len, base, ks), Offs::U64(v) => go(v, len, base, ks) };
        self.len = ends.last().copied().unwrap_or(len);
        ends
    }
    pub fn finish(mut self) -> Ints {
        let len = self.len;
        match &mut self.offs { Offs::U0(v) => v.truncate(len), Offs::U8(v) => v.truncate(len), Offs::U16(v) => v.truncate(len), Offs::U32(v) => v.truncate(len), Offs::U64(v) => v.truncate(len) }
        Ints { base: self.base, lo: self.lo, hi: self.hi, offs: self.offs }
    }
}

/// The number of elements a block kernel reads, decodes and writes at a time: the operands'
/// blocks as `i64` fit in the first-level cache together.
pub const BLOCK: usize = 1024;

/// A zeroed buffer for blocks of `n` integers: at most [`BLOCK`] long, so that a short column
/// zeroes only what it uses (a stack array of `BLOCK` zeroed 8 KiB on every call).
pub fn block_buf(n: usize) -> Vec<i64> { vec![0; n.min(BLOCK)] }

/// A lane borrowed from an input: a read-only range of its buffer, held for the life of the arena
/// that evaluates over it.
#[derive(Clone, Copy)]
pub enum Lane<'a> {
    Int(IntRef<'a>),
    F64(&'a [f64]),
}

/// Where a column's elements live.
pub enum Store {
    Int(Ints),
    F64(Vec<f64>),
}

/// A column's elements, read-only, wherever they live.
#[derive(Clone, Copy)]
pub enum ColRef<'s> {
    Int(IntRef<'s>),
    F64(&'s [f64]),
}

/// A borrowed integer column for [`crate::with_ints!`].
/// See [`crate::Field::int_reader`] and [`crate::Heap::int_reader`].
#[derive(Clone, Copy)]
pub struct IntReader<'a>(IntRef<'a>);

// Allow Corgi kernels to pass their ColRef directly to the same macro.
#[doc(hidden)]
impl<'a> From<ColRef<'a>> for IntReader<'a> {
    fn from(col: ColRef<'a>) -> Self { Self(col.ints_ref()) }
}

/// One projection of [`IntReader`] per offset width, for the public macro: a reader when the
/// column has that width.
macro_rules! width_readers {
    ($($name:ident => $V:ident),*) => {$(
        #[doc(hidden)]
        pub fn $name(self) -> Option<impl Fn(usize) -> i64 + Copy + 'a> {
            let OffsRef::$V(s) = self.0.offs else { return None };
            let base = self.0.base;
            Some(move |i: usize| base.wrapping_add(Off::get(s[i]) as i64))
        }
    )*};
}

impl<'a> IntReader<'a> {
    pub fn len(self) -> usize { self.0.len() }
    pub fn is_empty(self) -> bool { self.len() == 0 }

    /// The column as it is stored, borrowed whatever its width: for a loop that works on the
    /// offsets themselves, such as a search. [`crate::with_ints!`] is for one that wants integers.
    pub fn lane(self) -> IntLane<'a> { self.0.lane() }

    // The public macro needs these projections. Keep the storage types private. Each reads a
    // slice, so an index past the column panics, at width zero too (a slice of `()`).
    width_readers! { __w0 => U0, __w1 => U8, __w2 => U16, __w4 => U32, __w8 => U64 }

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
        match self.0.as_i64s() {
            Some(s) => Cow::Borrowed(s),
            None => { let mut v = vec![0; self.len()]; ColRef::Int(self.0).decode(0, &mut v); Cow::Owned(v) }
        }
    }
}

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
/// let b = h.i64(vec![1, 2, 3 << 40]);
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
        let col = $crate::IntReader::from($col);
        if let ::core::option::Option::Some($read) = col.__w0() { $body }
        else if let ::core::option::Option::Some($read) = col.__w1() { $body }
        else if let ::core::option::Option::Some($read) = col.__w2() { $body }
        else if let ::core::option::Option::Some($read) = col.__w4() { $body }
        else if let ::core::option::Option::Some($read) = col.__w8() { $body }
        else { ::core::unreachable!() }
    }};
    ($cols:expr, |$read:ident| $body:expr, else $mixed:expr) => {{
        let cols: &[$crate::IntReader<'_>] = $cols;
        if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__w0) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__w1) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__w2) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__w4) { $body }
        else if let ::core::option::Option::Some(ref $read) = $crate::IntReader::__table(cols, $crate::IntReader::__w8) { $body }
        else { $mixed }
    }};
}

/// Bind `$xs` to an integer column's offsets as a slice of their own type, and `$v` to the
/// function from an offset to its integer, and evaluate `$body`, which reads elements as
/// `$v(x)`: the storage is matched once, and the body's loop is compiled per width, with no
/// widening copy.
macro_rules! with_int_slice {
    ($c:expr, |$xs:ident, $v:ident| $body:expr) => {{
        let r = $crate::flat::col::ColRef::ints_ref($c);
        let base = r.base;
        match r.offs {
            $crate::flat::col::OffsRef::U0($xs) => { let $v = move |_: ()| base; $body }
            $crate::flat::col::OffsRef::U8($xs) => { let $v = move |x: u8| base.wrapping_add(x as i64); $body }
            $crate::flat::col::OffsRef::U16($xs) => { let $v = move |x: u16| base.wrapping_add(x as i64); $body }
            $crate::flat::col::OffsRef::U32($xs) => { let $v = move |x: u32| base.wrapping_add(x as i64); $body }
            $crate::flat::col::OffsRef::U64($xs) => { let $v = move |x: u64| base.wrapping_add(x as i64); $body }
        }
    }};
}

/// Run `$body` with `$W` bound to the offset type of width `$w`.
macro_rules! by_width {
    ($w:expr, $W:ident => $body:expr) => {
        match $w {
            $crate::flat::col::Width::W0 => { type $W = (); $body }
            $crate::flat::col::Width::W1 => { type $W = u8; $body }
            $crate::flat::col::Width::W2 => { type $W = u16; $body }
            $crate::flat::col::Width::W4 => { type $W = u32; $body }
            $crate::flat::col::Width::W8 => { type $W = u64; $body }
        }
    };
}

pub(crate) use {by_width, with_int_slice, with_ints, with_offs};

impl<'a> Lane<'a> {
    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match self {
            Lane::Int(r) => *r = r.slice(0, n),
            Lane::F64(s) => *s = &s[..n],
        }
    }
    pub fn kind(&self) -> Kind { match self { Lane::Int(_) => Kind::Int, Lane::F64(_) => Kind::F64 } }
    pub fn len(&self) -> usize { self.view().len() }
    pub fn view(&self) -> ColRef<'a> {
        match self { Lane::Int(r) => ColRef::Int(*r), Lane::F64(s) => ColRef::F64(s) }
    }
}

impl<'s> ColRef<'s> {
    pub fn f64s(self) -> &'s [f64] {
        if let ColRef::F64(s) = self { s } else { panic!("floats expected") }
    }
    /// The frame-of-reference view of an integer column; panics on floats.
    pub fn ints_ref(self) -> IntRef<'s> {
        if let ColRef::Int(r) = self { r } else { panic!("integers expected, found floats") }
    }
    pub fn kind(self) -> Kind {
        match self { ColRef::Int(_) => Kind::Int, ColRef::F64(_) => Kind::F64 }
    }
    pub fn len(self) -> usize {
        match self { ColRef::Int(r) => r.len(), ColRef::F64(s) => s.len() }
    }
    /// Integer `i`, from any integer storage.
    #[inline]
    pub fn int(self, i: usize) -> i64 {
        match self { ColRef::Int(r) => r.at(i), ColRef::F64(_) => panic!("integers expected, found floats") }
    }
    /// Bounds that hold every integer of the column.
    pub fn int_bounds(self) -> (i64, i64) {
        match self { ColRef::Int(r) => (r.lo, r.hi), ColRef::F64(_) => panic!("integers expected, found floats") }
    }
    /// Integers `a .. a + buf.len()` as `i64`: borrowed in place when they are words from zero,
    /// and otherwise decoded into `buf`.
    #[inline]
    pub fn block<'b>(self, a: usize, buf: &'b mut [i64]) -> &'b [i64] where 's: 'b {
        if let ColRef::Int(r) = self { if let Some(s) = r.as_i64s() { return &s[a..a + buf.len()]; } }
        self.decode(a, buf);
        buf
    }
    /// Integers `a .. a + out.len()`, as `i64`, into `out`: one match on the storage per call.
    #[inline]
    pub fn decode(self, a: usize, out: &mut [i64]) {
        fn go<W: Off>(s: &[W], base: i64, out: &mut [i64]) { for (o, &x) in out.iter_mut().zip(s) { *o = base.wrapping_add(x.get() as i64); } }
        let z = a + out.len();
        match self {
            ColRef::Int(r) => with_offs!(r.offs, |s| go(&s[a..z], r.base, out)),
            ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    }
    /// Repeat entry zero without retaining a reference to this column.
    pub(crate) fn repeat_first(self, rows: usize) -> ColData {
        match self {
            ColRef::F64(xs) => ColData::f64(vec![xs[0]; rows]),
            _ => ColData::constant(self.int(0), rows),
        }
    }
    /// The integers, each through `f`, collected: one match on the storage, not one per element.
    pub fn map_ints<R>(self, f: impl Fn(i64) -> R) -> Vec<R> {
        with_int_slice!(self, |xs, v| xs.iter().map(|&x| f(v(x))).collect())
    }
    /// The integer every element is, for a column held at width zero.
    pub fn constant(self) -> Option<i64> {
        match self {
            ColRef::Int(r) if r.offs.width() == Width::W0 => Some(r.base),
            _ => None,
        }
    }
    /// The first `n` elements, as an owned column (a constant stays a constant).
    pub fn prefix(self, n: usize) -> ColData {
        match self {
            ColRef::Int(r) => ColData::ints(r.slice(0, n).to_owned()),
            ColRef::F64(s) => ColData::f64(s[..n].to_vec()),
        }
    }
}

/// Borrow a lane of `len` elements from aligned words: floats, or integer offsets of width `w`
/// from `base`. The read-only lanes may overlap. Word alignment suffices for each bytemuck cast.
pub(crate) fn parcel_lane(buf: &[i64], kind: Kind, base: i64, w: Width, len: usize) -> Lane<'_> {
    match kind {
        Kind::F64 => {
            let elems: &[f64] = bytemuck::cast_slice(buf);
            assert!(len <= elems.len(), "parcel: lane length does not fit its words");
            Lane::F64(&elems[..len])
        }
        // Width zero has no words: the constant is the base.
        Kind::Int if w == Width::W0 => Lane::Int(IntRef { base, lo: base, hi: base, offs: OffsRef::U0(units(len)) }),
        Kind::Int => by_width!(w, W => {
            let elems: &[W] = bytemuck::cast_slice(buf);
            assert!(len <= elems.len(), "parcel: lane length does not fit its words");
            let (lo, hi) = loose(base, w);
            Lane::Int(IntRef { base, lo, hi, offs: W::wrap_ref(&elems[..len]) })
        }),
    }
}

/// The bounds a base and width allow, when nothing more is known: `base ..= base + max`, or to
/// `i64::MAX`, which no element passes.
pub fn loose(base: i64, w: Width) -> (i64, i64) {
    (base, base.wrapping_add(w.max().min(reach(base)) as i64))
}


/// A column's buffer and its element type.
pub struct ColData {
    pub store: Store,
}

/// A shared column: the one reference-counted type.
pub type Col = Arc<ColData>;

impl ColData {
    pub fn ints(i: Ints) -> Self {
        debug_assert!(in_reach(i.base, i.offs.view()), "an element passes i64::MAX");
        ColData { store: Store::Int(i) }
    }
    /// Integers from `i64` words, at the width their bounds need (a pass for the bounds): words
    /// that need eight bytes are rewritten where they are.
    pub fn i64(v: Vec<i64>) -> Self {
        let (lo, hi) = bounds(&v);
        Self::ints(if plan(lo, hi).1 == Width::W8 { Ints::wide(v, lo, hi) } else { Ints::encode_within(&v, lo, hi) })
    }
    /// Integers from bytes, as offsets from zero (a pass for the bounds).
    pub fn u8(v: Vec<u8>) -> Self {
        let (lo, hi) = if v.is_empty() { (0, 0) } else { v.iter().fold((u8::MAX, 0), |(l, h), &x| (l.min(x), h.max(x))) };
        Self::ints(Ints::bytes(v, lo as i64, hi as i64))
    }
    /// A mask: bytes 0 and 1.
    pub fn mask(v: Vec<u8>) -> Self { Self::ints(Ints::bytes(v, 0, 1)) }
    pub fn f64(v: Vec<f64>) -> Self { ColData { store: Store::F64(v) } }
    /// `n` copies of `k`, at width zero.
    pub fn constant(k: i64, n: usize) -> Self { Self::ints(Ints::constant(k, n)) }

    pub fn view(&self) -> ColRef<'_> {
        match &self.store {
            Store::Int(i) => ColRef::Int(i.view()), Store::F64(v) => ColRef::F64(v),
        }
    }
    pub fn kind(&self) -> Kind { self.view().kind() }
    pub fn len(&self) -> usize { self.view().len() }

    /// Keep the first `n` elements.
    pub fn truncate(&mut self, n: usize) {
        match &mut self.store {
            Store::Int(i) => i.offs.truncate(n), Store::F64(v) => v.truncate(n),
        }
    }

    /// Floats, writable. The caller has `&mut`, so it holds the only reference.
    pub fn f64s_mut(&mut self) -> Option<&mut [f64]> {
        if let Store::F64(v) = &mut self.store { Some(v) } else { None }
    }
    /// Integers by frame of reference, writable.
    pub fn ints_mut(&mut self) -> Option<&mut Ints> {
        if let Store::Int(i) = &mut self.store { Some(i) } else { None }
    }
}

impl std::fmt::Debug for ColData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.view() {
            ColRef::Int(r) => write!(f, "Col(Int {:?} from {}, {} rows)", r.offs.width(), r.base, self.len()),
            _ => write!(f, "Col({:?}, {} rows)", self.kind(), self.len()),
        }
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
