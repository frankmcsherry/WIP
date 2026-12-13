//! The columnar value model: a `Value` is a whole column (a SEQ). Every operator
//! is a single `T0 -> T1` on one element, lifted 1:1 across the column; all
//! cardinality change lives *inside* a `List`.

use crate::shape::{shape_of_value, Shape};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Value {
    Prim(Prim),                   // a leaf column at one byte width
    Prod(Vec<Value>),             // parallel columns, equal length
    Sum(Tags, Vec<Value>),        // per-row discriminant + within-variant offset (see `Tags`) + one
                                  // packed lane per variant (a variant no row carries is an empty
                                  // column of its shape — every lane is concrete).
    List(Bounds, Box<Value>),     // row partition (see `Bounds`) + flattened values
    Unit(usize),                  // a length-carrying unit column: `n` rows, no payload. The terminal
                                  // object as a COLUMN (a fieldless `Prod` has no length witness); the
                                  // `None` of `Option = Sum{Unit | T}`, and JSON `null`.
    Ref(Arc<Value>, Arc<Vec<usize>>),
                                  // a column of REFERENCED LIST ROWS (`&[T]`): row `j` is row
                                  // rows[j] of the shared list. The arena and row numbers
                                  // are shared on clone. Flat reads them as a route and
                                  // materializes the selected lists on return. The explicit
                                  // "by reference, not by value": a closure's `&ctx`, a `&str`
                                  // into a shared text. Only a list row is unbounded, so only a
                                  // list row is ever referenced.
}

/// how a `List`'s flattened `values` partition into rows. `Offsets` is the general end-offset-per-row
/// form (row `i` is `[ends[i-1]..ends[i])`, `ends[-1] = 0`). `Stride` is the UNIFORM case — `rows` rows
/// each exactly `stride` wide — a list carries it when its rows happen to be equal width. This is the
/// dynamic mirror of `columnar`'s `Strides`: detecting uniformity is O(1) (`strided`), so uniform data
/// recovers dense / array-language kernels for free, and the property PROPAGATES through a pipeline
/// instead of being re-derived per op. Equality/hash are by the partition, so a `Stride` and the
/// equivalent `Offsets` are interchangeable.
#[derive(Clone, Debug)]
pub enum Bounds {
    // end offset of each row. Behind an `Arc` for the same reason a leaf is: a partition is
    // write-once read-many and `eval` clones a value at every shared edge, so a clone must be a
    // refcount bump. A bare `Vec` here made cloning a `List<U64>` copy as many bytes as the data.
    Offsets(Arc<Vec<usize>>),
    Stride(usize, usize), // (stride, rows): row i spans [i*stride .. (i+1)*stride), total = stride*rows
}

impl Bounds {
    /// number of rows.
    pub(crate) fn len(&self) -> usize {
        match self {
            Bounds::Offsets(v) => v.len(),
            Bounds::Stride(_, rows) => *rows,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// end offset of row `i` (one past its last element).
    pub(crate) fn end(&self, i: usize) -> usize {
        match self {
            Bounds::Offsets(v) => v[i],
            Bounds::Stride(k, _) => (i + 1) * k,
        }
    }
    /// row `i`'s `[start, end)` span.
    pub(crate) fn span(&self, i: usize) -> (usize, usize) {
        match self {
            Bounds::Offsets(v) => (if i == 0 { 0 } else { v[i - 1] }, v[i]),
            Bounds::Stride(k, _) => (i * k, (i + 1) * k),
        }
    }
    /// the uniform stride, if this partition is uniform — the O(1) detection that recovers array kernels.
    pub fn strided(&self) -> Option<usize> {
        match self {
            Bounds::Stride(k, _) => Some(*k),
            Bounds::Offsets(_) => None,
        }
    }
    /// iterate the per-row end offsets (materialized for `Stride`). One iterator type for both
    /// forms, with the form decided once rather than per row: the offsets, or the stride's multiples.
    pub(crate) fn ends(&self) -> impl Iterator<Item = usize> + '_ {
        let (offsets, k, rows): (&[usize], usize, usize) = match self {
            Bounds::Offsets(v) => (v, 0, 0),
            Bounds::Stride(k, rows) => (&[], *k, *rows),
        };
        offsets.iter().copied().chain((1..=rows).map(move |i| i * k))
    }
    /// materialize the general end-offset form — for ops not yet stride-aware, and for eq/show.
    pub fn to_vec(&self) -> Vec<usize> {
        match self {
            Bounds::Offsets(v) => (**v).clone(),
            Bounds::Stride(..) => self.ends().collect(),
        }
    }

    /// the general end-offset form, verbatim — NO uniformity check. For a caller that must preserve
    /// which representation it was handed (the codec records the form the sender held); everyone
    /// else wants `From<Vec<usize>>`, which compacts a uniform partition to a `Stride`.
    pub fn offsets(ends: Vec<usize>) -> Bounds {
        Bounds::Offsets(Arc::new(ends))
    }

    /// the uniform stride of `ends`, if the partition is uniform (`ends[i] == (i+1)*k`).
    fn uniform(ends: &[usize]) -> Option<usize> {
        let &last = ends.last()?;
        let n = ends.len();
        if last % n != 0 {
            return None;
        }
        let k = last / n;
        ends.iter().enumerate().all(|(i, &e)| e == (i + 1) * k).then_some(k)
    }
}

impl From<Vec<usize>> for Bounds {
    fn from(v: Vec<usize>) -> Self {
        // One O(n) uniformity check at construction: a uniform partition becomes a `Stride`,
        // so `strided()` recovers the array kernels downstream at every `.into()` site for
        // free (and needs no allocation at all). Equality/hash are by the partition, so this
        // is representation-invisible.
        match Bounds::uniform(&v) {
            Some(k) => Bounds::Stride(k, v.len()),
            None => Bounds::Offsets(Arc::new(v)),
        }
    }
}

// equality/hash are by the PARTITION, so a `Stride` and the equivalent `Offsets` compare and hash equal.
impl PartialEq for Bounds {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            // one buffer is one partition: the common case where two columns descend from the
            // same list, which is exactly what `Zip` asserts about its operands.
            (Bounds::Offsets(a), Bounds::Offsets(b)) => Arc::ptr_eq(a, b) || a == b,
            // no rows is one partition whatever the stride: there is no row for the strides to differ on
            (Bounds::Stride(k0, n0), Bounds::Stride(k1, n1)) => n0 == n1 && (*n0 == 0 || k0 == k1),
            _ => self.len() == other.len() && self.ends().eq(other.ends()),
        }
    }
}
impl Eq for Bounds {}
impl std::hash::Hash for Bounds {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        for e in self.ends() {
            e.hash(state);
        }
    }
}

/// how a `Sum`'s rows are assigned to its lanes: each row's discriminant, plus its offset WITHIN
/// that lane (carried, so comparison/search/hash read a row's rank instead of rescanning for it).
///
/// `Const` is the UNIFORM case — every row carries one tag, so row `i` sits at offset `i` in that
/// lane — and it is what `inject`, `lift`, and any `Fail` column that has not actually failed
/// produce. This is the `Sum`-side twin of [`Bounds::Stride`]: uniformity is O(1) to detect
/// (match on `Tags::Const`), it costs no columns at all to represent, and it PROPAGATES — a gather of one
/// stays one, a lane map leaves it alone. It mirrors `columnar`'s `Discriminant`, whose
/// "homogeneous" state stores `[tag, count]` and synthesises the identity offsets, so the dynamic
/// and static columnar layouts agree on the case. Equality and hash are by the ASSIGNMENT, so a
/// `Const` and the equivalent `Column` are interchangeable.
#[derive(Clone, Debug)]
pub enum Tags {
    Const(usize, usize), // (tag, rows): every row carries `tag`, row i at offset i in that lane
    Column(Prim, Arc<Vec<usize>>), // per-row discriminant (a u8 leaf) + per-row within-lane offset
}

impl Tags {
    /// the general assignment from a discriminant column and its within-lane offsets. Compacts to
    /// `Const` when every row carries one tag (the offsets are then forced to be the identity), the
    /// same construction-time check `Bounds::from` makes.
    pub(crate) fn column(tags: Prim, offsets: Vec<usize>) -> Tags {
        debug_assert_eq!(tags.len(), offsets.len(), "Tags: discriminant/offset length");
        match Tags::uniform(&tags) {
            Some(t) => Tags::Const(t, tags.len()),
            None => Tags::Column(tags, Arc::new(offsets)),
        }
    }

    /// the general assignment from tags alone: the within-lane offsets are each row's rank among
    /// the rows sharing its tag, computed in one cursor pass. `arity` is the lane count.
    pub(crate) fn from_tags(tags: Vec<usize>, arity: usize) -> Tags {
        assert!(arity <= 256, "Value::sum: {arity} variants exceeds the u8 tag width");
        let offsets = within_offsets(tags.iter().copied(), arity);
        // tags are stored as a u8 discriminant, so the variant count must fit a u8 — else `t as u8`
        // would silently truncate a tag onto the wrong lane.
        Tags::column(Prim::U8(Arc::new(tags.iter().map(|&t| t as u8).collect())), offsets)
    }

    /// the one tag a discriminant column carries throughout, if any (an empty column carries none:
    /// `Const` names a lane, and no lane is named by no rows — `len` 0 compares equal either way).
    fn uniform(tags: &Prim) -> Option<usize> {
        let first = (tags.len() > 0).then(|| tags.usize_at(0))?;
        (0..tags.len()).all(|i| tags.usize_at(i) == first).then_some(first)
    }

    /// how many rows the assignment covers.
    pub fn len(&self) -> usize {
        match self {
            Tags::Const(_, rows) => *rows,
            Tags::Column(t, _) => t.len(),
        }
    }

    /// does the assignment cover no rows?
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// row `i`'s discriminant.
    #[inline]
    pub fn tag_at(&self, i: usize) -> usize {
        match self {
            Tags::Const(t, _) => *t,
            Tags::Column(t, _) => t.usize_at(i),
        }
    }

    /// row `i`'s offset within its lane — read, never recomputed.
    #[inline]
    pub fn offset_at(&self, i: usize) -> usize {
        match self {
            Tags::Const(..) => i, // one lane in row order: the offset IS the row index
            Tags::Column(_, o) => o[i],
        }
    }

    /// every row's discriminant, in row order.
    pub(crate) fn tags_iter(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len()).map(move |i| self.tag_at(i))
    }
}

// equality/hash are by the ASSIGNMENT, so a `Const` and the equivalent `Column` agree (as a
// `Bounds::Stride` does with its offsets). An empty sum is empty under either representation.
impl PartialEq for Tags {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Tags::Const(t0, n0), Tags::Const(t1, n1)) => n0 == n1 && (n0 == &0 || t0 == t1),
            _ => {
                self.len() == other.len()
                    && (0..self.len()).all(|i| {
                        self.tag_at(i) == other.tag_at(i) && self.offset_at(i) == other.offset_at(i)
                    })
            }
        }
    }
}
impl Eq for Tags {}
impl std::hash::Hash for Tags {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        for i in 0..self.len() {
            self.tag_at(i).hash(state);
            self.offset_at(i).hash(state);
        }
    }
}

/// a leaf's element type: how it orders, and what an integer it holds is. The three storages are
/// `u8` (an integer from 0 to 255: bytes, masks, tags), `i64` (an integer, two's complement) and a
/// float's total-order key (`u64`).
pub(crate) trait Elem: Copy + Ord + Default + std::fmt::Debug {
    /// the element's 64-bit word: an integer's two's complement, a float's key. Positions, tags
    /// and hashes read this, so a byte 5 and an `i64` 5 read alike.
    fn word(self) -> u64;
}

const SIGN: u64 = 1 << 63;

impl Elem for u8 {
    #[inline] fn word(self) -> u64 { self as u64 }
}
impl Elem for i64 {
    #[inline] fn word(self) -> u64 { self as u64 }
}
impl Elem for u64 {
    #[inline] fn word(self) -> u64 { self }
}

/// the order-preserving key of an `f64`: negatives flip every bit, the rest flip the sign bit, so
/// the unsigned order of keys is `f64::total_cmp`. A float leaf stores these.
pub(crate) fn f64_key(f: f64) -> u64 {
    let b = f.to_bits();
    if b >> 63 == 1 { !b } else { b ^ SIGN }
}

/// The float a [`Leaf::F64Keys`] word holds: corgi's own decoding, for a caller that reads
/// the keys without copying them.
pub fn f64_of_key(k: u64) -> f64 {
    f64::from_bits(if k >> 63 == 1 { k ^ SIGN } else { !k })
}

/// a one-row constant an immediate op carries: an integer, or a float as its total-order key
/// (a key, not an `f64`, so that ops holding it are `Eq` and `Hash`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scalar {
    Int(i64),
    Float(u64),
}

impl Scalar {
    /// row `i` of a leaf, as a constant.
    pub(crate) fn of(p: &Prim, i: usize) -> Scalar {
        match p {
            Prim::U8(v) => Scalar::Int(v[i] as i64),
            Prim::I64(v) => Scalar::Int(v[i]),
            Prim::F64(v) => Scalar::Float(v[i]),
        }
    }
}

/// a leaf column: one storage per variant, each a naturally aligned `Vec` behind an `Arc` (leaves
/// are write-once read-many, so a leaf clone shares the buffer). U8 and I64 both hold
/// integers at different widths. F64 holds floats as total-order keys. The macro lists the
/// storages ONCE and generates the enum and every per-storage method.
macro_rules! prim {
    ($($V:ident => $t:ty),+ $(,)?) => {
        #[derive(Clone, Debug)]
        pub enum Prim {
            $( $V(Arc<Vec<$t>>), )+
        }

        impl Prim {
            pub(crate) fn len(&self) -> usize {
                match self { $( Prim::$V(v) => v.len(), )+ }
            }

            /// row `i` as a `usize`, read in place — how a small-int column (a `Sum`'s
            /// discriminant) is read. There is deliberately no whole-column `Vec<usize>` decode:
            /// producing one to look at some of a column made a scalar comparison O(column).
            #[inline]
            pub(crate) fn usize_at(&self, i: usize) -> usize {
                match self { $( Prim::$V(v) => v[i].word() as usize, )+ }
            }

            /// row `i`'s word: an integer's two's complement, a float's key. A position or a tag
            /// is read this way, so a negative one is past every row.
            #[inline]
            pub(crate) fn word_at(&self, i: usize) -> u64 {
                match self { $( Prim::$V(v) => v[i].word(), )+ }
            }
        }
    };
}

prim! {
    U8 => u8,
    I64 => i64,
    F64 => u64,
}

impl Prim {
    /// does this leaf hold integers (rather than floats)?
    pub(crate) fn is_int(&self) -> bool {
        !matches!(self, Prim::F64(_))
    }

    /// an empty (zero-row) leaf: an integer one is `i64`, a float one is `F64`. Used to fill the
    /// unselected variants of an `Inject`.
    pub(crate) fn empty(int: bool) -> Prim {
        if int { Prim::I64(Arc::new(Vec::new())) } else { Prim::F64(Arc::new(Vec::new())) }
    }

    fn show(&self) -> String {
        match self {
            Prim::U8(xs) => format!("{xs:?}"),
            Prim::I64(xs) => format!("{xs:?}"),
            Prim::F64(xs) => format!("{:?}", xs.iter().map(|&k| f64_of_key(k)).collect::<Vec<_>>()),
        }
    }
}

// equality and hashing go by VALUE: an integer is the same whatever storage holds it, so a byte
// leaf and an `i64` leaf of the same integers are equal and hash alike.
impl PartialEq for Prim {
    fn eq(&self, other: &Prim) -> bool {
        match (self, other) {
            (Prim::U8(a), Prim::U8(b)) => a == b,
            (Prim::I64(a), Prim::I64(b)) => a == b,
            (Prim::F64(a), Prim::F64(b)) => a == b,
            (Prim::U8(a), Prim::I64(b)) | (Prim::I64(b), Prim::U8(a)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(&x, &y)| x as i64 == y)
            }
            _ => false,
        }
    }
}
impl Eq for Prim {}
impl std::hash::Hash for Prim {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.is_int().hash(state);
        self.len().hash(state);
        for i in 0..self.len() {
            self.word_at(i).hash(state);
        }
    }
}

/// within-variant offset of each row: `out[i]` = the index of row `i` inside `variants[tags[i]]`, in
/// one cursor pass. A `Sum` carries this (see [`Value::sum`]).
fn within_offsets(tags: impl Iterator<Item = usize>, k: usize) -> Vec<usize> {
    let mut cursor = vec![0usize; k];
    tags.map(|t| { let p = cursor[t]; cursor[t] += 1; p }).collect()
}

impl Value {
    /// leaf-column constructors — the funnel results pass through, so the representation lives in one place.
    /// Integers at the narrowest storage that holds them: bytes when every value is from 0 to 255
    /// (an empty column included, so it never widens a byte column it meets), else `i64`s. The
    /// constructor for integers from outside a program (constants, parsed text, fed rows), whose
    /// caller has no reason to pick a storage: storage is not type, and an integer is equal and
    /// hashes alike at either width. Values go straight into bytes; the first that does not fit
    /// widens those before it, once, and the rest go into `i64`s.
    pub fn int(xs: impl IntoIterator<Item = i64>) -> Value {
        let mut xs = xs.into_iter();
        let mut bytes = Vec::with_capacity(xs.size_hint().0);
        while let Some(x) = xs.next() {
            match u8::try_from(x) {
                Ok(b) => bytes.push(b),
                Err(_) => {
                    let mut wide = Vec::with_capacity(bytes.capacity());
                    wide.extend(bytes.iter().map(|&b| b as i64));
                    wide.push(x);
                    wide.extend(xs);
                    return Value::i64(wide);
                }
            }
        }
        Value::u8(bytes)
    }
    /// Integers held as bytes (each from 0 to 255): text, masks, tags.
    pub fn u8(xs: Vec<u8>) -> Value { Value::Prim(Prim::U8(Arc::new(xs))) }
    /// Integers held as `i64`s.
    pub fn i64(xs: Vec<i64>) -> Value { Value::Prim(Prim::I64(Arc::new(xs))) }
    /// Floats.
    pub fn f64(xs: Vec<f64>) -> Value { Value::Prim(Prim::F64(Arc::new(xs.into_iter().map(f64_key).collect()))) }

    /// a Sum from its discriminant `tags` (stored as a u8 leaf column — ≤256 variants) and the
    /// per-variant columns (every lane present; a variant no row carries is an empty column). The
    /// one place tags cross from `usize` into the `Prim` fold. The within-variant offset is computed
    /// here and carried, so comparison/search read it instead of re-deriving each row's rank.
    pub fn sum(tags: Vec<usize>, variants: Vec<Value>) -> Value {
        let arity = variants.len();
        assert!(arity > 0, "Value::sum: a sum needs at least one lane (a sum of none has no value, not even zero)");
        Value::Sum(Tags::from_tags(tags, arity), variants)
    }

    /// a Sum from a lane assignment and its lanes — the direct form for ops that computed the
    /// assignment themselves (`gather`, `Branch`, `inject`).
    pub(crate) fn sum_tagged(tags: Tags, lanes: Vec<Value>) -> Value {
        Value::Sum(tags, lanes)
    }

    /// a zero-row value of the given shape — the all-empty witness of each constructor. `Inject`
    /// fills the lanes it does not carry with this; the recursion mirrors `shape_of_value` inverted.
    pub fn empty(shape: &Shape) -> Value {
        match shape {
            Shape::Int => Value::Prim(Prim::empty(true)),
            Shape::Float => Value::Prim(Prim::empty(false)),
            Shape::Prod(ss) => Value::Prod(ss.iter().map(Value::empty).collect()),
            Shape::Sum(ss) => {
                Value::Sum(Tags::Const(0, 0), ss.iter().map(Value::empty).collect())
            }
            Shape::List(s) => Value::List(Bounds::offsets(Vec::new()), Box::new(Value::empty(s))),
            Shape::Unit => Value::Unit(0),
            Shape::Ref(s) => match &**s {
                Shape::List(_) => Value::Ref(Arc::new(Value::empty(s)), Arc::new(Vec::new())),
                other => panic!("Value::empty: Ref<{other}> — only list rows are referenced"),
            },
        }
    }

    /// SEQ length: how many rows this column holds.
    pub fn len(&self) -> usize {
        match self {
            Value::Prim(p) => p.len(),
            Value::Prod(c) => c.first().map_or(0, |c| c.len()),
            Value::Sum(t, _) => t.len(),
            Value::List(b, _) => b.len(),
            Value::Unit(n) => *n,
            Value::Ref(_, rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }
}

/// a `Sum` taken apart: its lane assignment and its lanes.
pub type SumParts = (Tags, Vec<Value>);

/// the shape error for an operand `got` that `who` cannot take, where `wanted` says what it takes and
/// `fits` whether a value is that. A one-field tuple holding what was wanted is noted as one: the
/// trap of writing `(e)` for `e`, as parentheses build a tuple wherever they appear.
fn wrong(who: &str, wanted: &str, got: &Value, fits: fn(&Value) -> bool) -> String {
    let note = match got {
        Value::Prod(fields) if fields.len() == 1 && fits(&fields[0]) => crate::shape::ONE_FIELD,
        _ => "",
    };
    format!("{who}: expected {wanted}, got {}{note}", shape_of_value(got))
}

// input accessors: destructure a `Value` to the shape an op expects; a mismatch is the shape ERROR
// the typer reports (an op's eval is `shape_of` when run on zero rows). `into_*` consume `self` and
// move the buffers out.
impl Value {
    pub fn into_prod(self, who: &str) -> Result<Vec<Value>, String> {
        match self {
            Value::Prod(cols) => Ok(cols),
            other => Err(format!("{who}: expected a product, got {}", shape_of_value(&other))),
        }
    }

    pub fn into_list(self, who: &str) -> Result<(Bounds, Value), String> {
        match self {
            Value::List(bounds, vals) => Ok((bounds, *vals)),
            other => Err(wrong(who, "a list", &other, |v| matches!(v, Value::List(..)))),
        }
    }

    pub fn into_sum(self, who: &str) -> Result<SumParts, String> {
        match self {
            Value::Sum(tags, variants) => Ok((tags, variants)),
            other => Err(wrong(who, "a sum", &other, |v| matches!(v, Value::Sum(..)))),
        }
    }

    /// borrow an integer leaf as `i64`s — for an op that only READS its operand. A byte leaf
    /// widens (a copy); an `i64` leaf is borrowed.
    ///
    /// `into_i64` forces ownership, and ownership is a full column COPY whenever anyone else still
    /// holds the buffer: a graph node with fan-out 2, or a caller that keeps its input. Measured on
    /// a one-pass `fold_add` at 1M rows, that copy was 7.9x the whole operation. Reading needs none
    /// of it; only an op that rewrites its operand in place has to consume it.
    pub fn as_i64(&self, who: &str) -> Result<std::borrow::Cow<'_, [i64]>, String> {
        use std::borrow::Cow;
        match self {
            Value::Prim(Prim::I64(xs)) => Ok(Cow::Borrowed(&xs[..])),
            Value::Prim(Prim::U8(xs)) => Ok(Cow::Owned(xs.iter().map(|&x| x as i64).collect())),
            other => Err(wrong(who, "Int", other, |v| matches!(v, Value::Prim(p) if p.is_int()))),
        }
    }

    /// take an integer leaf as an owned `i64` buffer — for an op that REWRITES its operand in
    /// place. Moves the buffer out at refcount 1, and copies it when shared or held as bytes.
    pub fn into_i64(self, who: &str) -> Result<Vec<i64>, String> {
        match self {
            Value::Prim(Prim::I64(xs)) => Ok(Arc::try_unwrap(xs).unwrap_or_else(|a| (*a).clone())),
            Value::Prim(Prim::U8(xs)) => Ok(xs.iter().map(|&x| x as i64).collect()),
            other => Err(wrong(who, "Int", &other, |v| matches!(v, Value::Prim(p) if p.is_int()))),
        }
    }

    /// a float leaf's values.
    pub fn as_f64(&self, who: &str) -> Result<Vec<f64>, String> {
        match self {
            Value::Prim(Prim::F64(ks)) => Ok(ks.iter().map(|&k| f64_of_key(k)).collect()),
            other => Err(wrong(who, "Float", other, |v| matches!(v, Value::Prim(Prim::F64(_))))),
        }
    }
}

/// human-readable rendering used by tests and demos.
pub fn show(v: &Value) -> String {
    match v {
        Value::Prim(p) => p.show(),
        Value::Prod(c) => format!("({})", c.iter().map(show).collect::<Vec<_>>().join(", ")),
        Value::Sum(t, vs) => {
            let lanes: Vec<String> = vs.iter().map(show).collect();
            format!("Sum tags={:?} [{}]", t.tags_iter().collect::<Vec<_>>(), lanes.join(", "))
        }
        Value::List(b, vals) => format!("List ends={:?} <{}>", b.to_vec(), show(vals)),
        Value::Unit(n) => format!("()x{n}"),
        Value::Ref(..) => {
            let mut h = crate::flat::heap::Heap::new();
            let x = crate::flat::bridge::view(&mut h, v);
            format!("Ref <{}>", show(&crate::flat::bridge::to_corgi(&mut h, &x)))
        }
    }
}

#[cfg(test)]
mod tests;

/// A leaf's elements as they are stored, borrowed: `i64`s, bytes, or floats as their order
/// keys (corgi holds a float as the word that sorts as it does).
pub enum Leaf<'a> { I64(&'a [i64]), U8(&'a [u8]), F64Keys(&'a [u64]) }

impl Value {
    /// Borrow a leaf held as native `i64`s. Returns `None` for narrow storage and every
    /// other shape, including products. This storage probe never allocates or widens values.
    pub fn borrowed_i64(&self) -> Option<&[i64]> {
        match self {
            Value::Prim(Prim::I64(xs)) => Some(xs.as_slice()),
            _ => None,
        }
    }

    /// Borrow a leaf at its storage, for a caller that builds its own view of corgi's columns
    /// without copying them. `None` for every other shape.
    pub fn borrowed_leaf(&self) -> Option<Leaf<'_>> {
        match self {
            Value::Prim(Prim::I64(xs)) => Some(Leaf::I64(xs.as_slice())),
            Value::Prim(Prim::U8(xs)) => Some(Leaf::U8(xs.as_slice())),
            Value::Prim(Prim::F64(xs)) => Some(Leaf::F64Keys(xs.as_slice())),
            _ => None,
        }
    }

    /// A column's integers as `i64`s, if it is an integer leaf — peeling single-field products,
    /// which order identically to the field they wrap. `None` for any other shape: whether a
    /// column is a bare integer is a question about its shape, never its storage.
    ///
    /// Borrowed where the integers are held as `i64`s, widened where they are held narrower.
    /// Without it every leaf inspection from outside corgi has to `gather(..).into_i64(..)` or
    /// clone, because a shared column's `Arc` cannot be unwrapped: callers pay a full column copy
    /// to look at values they only read.
    pub fn leaf_slice(&self) -> Option<std::borrow::Cow<'_, [i64]>> {
        match self {
            Value::Prim(p) if p.is_int() => self.as_i64("leaf_slice").ok(),
            Value::Prod(fs) if fs.len() == 1 => fs[0].leaf_slice(),
            _ => None,
        }
    }
}

impl Tags {
    /// A sum's tags (a byte per row) and within-lane offsets, borrowed, when they are columns;
    /// `None` for a constant tag.
    pub fn sum_columns(&self) -> Option<(&[u8], &[usize])> {
        match self {
            crate::Tags::Column(Prim::U8(t), offs) => Some((t.as_slice(), offs.as_slice())),
            _ => None,
        }
    }
}
