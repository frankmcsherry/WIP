//! Family 3: element-wise kernels on leaves, and the structural comparison that `eq`, `lt` and
//! `order`'s `adjacent` share.
//!
//! One loop shape: read each operand as a typed slice (integers of any storage widen to `i64`
//! as they are read), apply the scalar function, write a new column, or the first operand's
//! column in place when it is an `i64` column held alone. A constant operand is the same loop
//! with one slice replaced by the value.

use crate::flat::col::{canon, key, Affine, ColData, ColRef, Elem, Kind};
use crate::flat::col::{with_int_slice, with_ints};
use crate::flat::heap::{slot_mut, Ends, Heap, NodeKind, Slot, NONE, V};
use crate::flat::heap::path::Path;
use std::hint::select_unpredictable;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum WiseOp {
    /// Element-wise on leaves: two operands, or one and a constant (`x op k`, or `k op x` when
    /// the flag is set).
    Bin(Bin),
    BinK(Bin, Num, bool),
    Neg,
    ToFloat,
    Shift(Shift, u32),
    /// Structural comparison of two values, or of a leaf with a constant: a mask.
    Cmp(Pred),
    CmpK(Pred, Num),
    /// `(mask, then, else)`: per-row blend.
    Select,
}

/// A binary operation on numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bin {
    Add,
    Sub,
    Mul,
    /// Integer: truncating, `x / 0 = 0`, `MIN / -1` wraps. Float: IEEE.
    Div,
    /// Integer only: `x % 0 = x`.
    Rem,
    Min,
    Max,
    And,
    Or,
    Xor,
}

/// A comparison, read off the sign of a three-way compare.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pred { Eq, Ne, Lt, Le, Gt, Ge }

impl Pred {
    pub fn test(self, sign: i8) -> bool {
        match self {
            Pred::Eq => sign == 0,
            Pred::Ne => sign != 0,
            Pred::Lt => sign < 0,
            Pred::Le => sign <= 0,
            Pred::Gt => sign > 0,
            Pred::Ge => sign >= 0,
        }
    }
}

/// A shift or rotate of the integer as its 64-bit word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shift { Shl, Shr, Rotl, Rotr }

/// A constant operand.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Num { I(i64), F(f64) }

/// Run `$body` with `$f` bound to the integer function of `$op`, as a closure, so that each loop
/// is compiled for its operation (a function pointer would be called once per element).
macro_rules! with_int_op {
    ($op:expr, $f:ident => $body:expr) => {
        match $op {
            Bin::Add => { let $f = |a: i64, b: i64| a.wrapping_add(b); $body }
            Bin::Sub => { let $f = |a: i64, b: i64| a.wrapping_sub(b); $body }
            Bin::Mul => { let $f = |a: i64, b: i64| a.wrapping_mul(b); $body }
            Bin::Div => { let $f = |a: i64, b: i64| if b == 0 { 0 } else { a.wrapping_div(b) }; $body }
            Bin::Rem => { let $f = |a: i64, b: i64| if b == 0 { a } else { a.wrapping_rem(b) }; $body }
            Bin::Min => { let $f = |a: i64, b: i64| a.min(b); $body }
            Bin::Max => { let $f = |a: i64, b: i64| a.max(b); $body }
            Bin::And => { let $f = |a: i64, b: i64| a & b; $body }
            Bin::Or => { let $f = |a: i64, b: i64| a | b; $body }
            Bin::Xor => { let $f = |a: i64, b: i64| a ^ b; $body }
        }
    };
}

/// [`with_int_op`] for floats; arithmetic gives [`canon`]'s NaN. Min and max follow the total order of the floats' keys, as corgi's do.
macro_rules! with_float_op {
    ($op:expr, $f:ident => $body:expr) => {
        match $op {
            Bin::Add => { let $f = |a: f64, b: f64| canon(a + b); $body }
            Bin::Sub => { let $f = |a: f64, b: f64| canon(a - b); $body }
            Bin::Mul => { let $f = |a: f64, b: f64| canon(a * b); $body }
            Bin::Div => { let $f = |a: f64, b: f64| canon(a / b); $body }
            Bin::Min => { let $f = |a: f64, b: f64| if key(a) <= key(b) { a } else { b }; $body }
            Bin::Max => { let $f = |a: f64, b: f64| if key(a) >= key(b) { a } else { b }; $body }
            other => panic!("{other:?} on floats"),
        }
    };
}

/// [`with_int_op`] for predicates on a three-way comparison.
macro_rules! with_pred {
    ($p:expr, $t:ident => $body:expr) => {
        match $p {
            Pred::Eq => { let $t = |o: std::cmp::Ordering| o.is_eq(); $body }
            Pred::Ne => { let $t = |o: std::cmp::Ordering| o.is_ne(); $body }
            Pred::Lt => { let $t = |o: std::cmp::Ordering| o.is_lt(); $body }
            Pred::Le => { let $t = |o: std::cmp::Ordering| o.is_le(); $body }
            Pred::Gt => { let $t = |o: std::cmp::Ordering| o.is_gt(); $body }
            Pred::Ge => { let $t = |o: std::cmp::Ordering| o.is_ge(); $body }
        }
    };
}

/// [`with_ints`] for reads that may miss: `$f(i)` is the `i`th integer, or zero past the column.
macro_rules! with_ints_or_zero {
    ($c:expr, |$f:ident| $body:expr) => {
        match $c {
            ColRef::I64(s) => { let $f = |i: usize| s.get(i).map_or(0, |&x| x); $body }
            ColRef::U8(s) => { let $f = |i: usize| s.get(i).map_or(0, |&x| x as i64); $body }
            ColRef::Affine(a) => { let $f = |i: usize| if i < a.len { a.at(i) } else { 0 }; $body }
            ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    };
}

pub use crate::flat::heap::TypeError;

impl<'a> Heap<'a> {
    /// The shape rule of each op: what its operand must be, read from the headers in place, so it
    /// costs a few reads whatever the rows. Checked before the kernel runs, the kernel's own reads
    /// cannot then fail.
    pub fn check_wise(&self, op: &WiseOp, x: &V) -> Result<(), TypeError> {
        let s = self.sh(x);
        let floats_allow = |op: Bin| matches!(op, Bin::Add | Bin::Sub | Bin::Mul | Bin::Div | Bin::Min | Bin::Max);
        let err = |what: &str| TypeError::expected(&format!("{op:?}"), what, s);
        match op {
            WiseOp::Bin(b) => {
                if !s.is_prod_of(2) { return err("two operands"); }
                match (s.field(0).leaf(), s.field(1).leaf()) {
                    (Some(x), Some(y)) if x.is_int() && y.is_int() => Ok(()),
                    (Some(Kind::F64), Some(Kind::F64)) if floats_allow(*b) => Ok(()),
                    _ => err("two Ints or two Floats"),
                }
            }
            WiseOp::BinK(b, k, _) => match (s.leaf(), k) {
                (Some(x), Num::I(_)) if x.is_int() => Ok(()),
                (Some(Kind::F64), Num::F(_)) if floats_allow(*b) => Ok(()),
                _ => err(&format!("a leaf of the kind of {k:?}")),
            },
            WiseOp::Neg => if s.leaf().is_some() { Ok(()) } else { err("a leaf") },
            WiseOp::ToFloat | WiseOp::Shift(..) => if s.is_int() { Ok(()) } else { err("Int") },
            WiseOp::Cmp(_) => if s.is_prod_of(2) && s.field(0).same_type(s.field(1)) { Ok(()) } else { err("two operands of one type") },
            // In corgi's words, which name the op as it reads in a program.
            WiseOp::CmpK(_, k) => match (s.leaf(), k) {
                (Some(x), Num::I(_)) if x.is_int() => Ok(()),
                (Some(Kind::F64), Num::F(_)) => Ok(()),
                (None, _) => TypeError::expected("compare with a constant", "a leaf", s),
                (Some(_), Num::I(c)) => Err(TypeError(format!("compare with a constant: {s:?} against Int({c})"))),
                (Some(_), Num::F(c)) => Err(TypeError(format!("compare with a constant: {s:?} against Float({c})"))),
            },
            WiseOp::Select => if s.is_prod_of(3) && s.field(0).is_int() && s.field(1).same_type(s.field(2)) { Ok(()) } else { err("(Int mask, T, T)") },
        }
    }
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub fn apply_wise(&mut self, op: &WiseOp, x: V) -> V {
        match op {
            WiseOp::Bin(op) => { let (a, b) = self.unpair(x); self.bin(a, b, *op) }
            WiseOp::BinK(op, k, left) => self.bin_k(x, *op, *k, *left),
            WiseOp::Neg => self.neg(x),
            WiseOp::ToFloat => self.to_float(x),
            WiseOp::Shift(s, n) => self.shift(x, *s, *n),
            WiseOp::Cmp(p) => { let (a, b) = self.unpair(x); self.cmp(a, b, *p) }
            WiseOp::CmpK(p, k) => self.cmp_k(x, *p, *k),
            WiseOp::Select => {
                let m = self.field_of(&x, 0);
                let t = self.field_of(&x, 1);
                let e = self.field_of(&x, 2);
                self.release(x);
                self.select(m, t, e)
            }
        }
    }

    /// `f(x)` for each element of an `i64` leaf: in place when the leaf is unique, else into a
    /// new column.
    pub fn map_i64(&mut self, v: V, f: impl Fn(i64) -> i64) -> V {
        if let Some(xs) = self.leaf_i64s_mut(&v) {
            for x in xs.iter_mut() { *x = f(*x); }
            return v;
        }
        let out: Vec<i64> = self.ints(&v).iter().map(|&x| f(x)).collect();
        self.release(v);
        self.leaf(ColData::i64(out))
    }

    /// `f(x, y)` element by element over two `i64` leaves of one length: into `x` in place when
    /// it is unique and not the same column as `y`, else into a new column.
    pub fn zip_i64(&mut self, x: V, y: V, f: impl Fn(i64, i64) -> i64) -> V {
        let (cx, cy) = (self.leaf_col(&x), self.leaf_col(&y));
        if cx != NONE && cx != cy && self.leaf_i64s_mut(&x).is_some() {
            // Lift x's slot out of the vector, so y's column can be read while x's is written.
            let mut slot = std::mem::replace(&mut self.cols[cx], Slot::Dead);
            {
                let ys = self.ints(&y);
                let xs: &mut [i64] = slot_mut(&mut slot).expect("checked writable");
                for (a, &b) in xs.iter_mut().zip(ys.iter()) { *a = f(*a, b); }
            }
            self.cols[cx] = slot;
            self.release(y);
            return x;
        }
        let out: Vec<i64> = self.ints(&x).iter().zip(self.ints(&y).iter()).map(|(&a, &b)| f(a, b)).collect();
        self.release(x);
        self.release(y);
        self.leaf(ColData::i64(out))
    }

    /// `op` element by element over two leaves of one length.
    pub fn bin(&mut self, a: V, b: V, op: Bin) -> V {
        if self.is_float(&a) {
            let out: Vec<f64> = with_float_op!(op, f => self.floats(&a).iter().zip(self.floats(&b)).map(|(&x, &y)| f(x, y)).collect());
            self.release(a);
            self.release(b);
            return self.leaf(ColData::f64(out));
        }
        // An operand that is a constant is the op with a constant.
        if let Some(k) = self.const_int(&b) { self.release(b); return self.bin_k(a, op, Num::I(k), false); }
        if let Some(k) = self.const_int(&a) { self.release(a); return self.bin_k(b, op, Num::I(k), true); }
        if self.is_i64(&a) && self.is_i64(&b) { return with_int_op!(op, f => self.zip_i64(a, b, f)); }
        // Ops closed over bytes keep two byte columns as bytes: the result fits, and what follows
        // reads an eighth of the memory.
        if let (ColRef::U8(x), ColRef::U8(y)) = (self.int_col(&a), self.int_col(&b)) {
            // Each op its own loop (a function pointer per element would not vectorize).
            let out: Option<Vec<u8>> = match op {
                Bin::Min => Some(x.iter().zip(y).map(|(&p, &q)| p.min(q)).collect()),
                Bin::Max => Some(x.iter().zip(y).map(|(&p, &q)| p.max(q)).collect()),
                Bin::And => Some(x.iter().zip(y).map(|(&p, &q)| p & q).collect()),
                Bin::Or => Some(x.iter().zip(y).map(|(&p, &q)| p | q).collect()),
                Bin::Xor => Some(x.iter().zip(y).map(|(&p, &q)| p ^ q).collect()),
                _ => None,
            };
            if let Some(out) = out {
                self.release(a);
                self.release(b);
                return self.leaf(ColData::u8(out));
            }
        }
        let out: Vec<i64> = with_int_slice!(self.int_col(&a), |xs| with_int_slice!(self.int_col(&b), |ys|
            with_int_op!(op, f => xs.iter().zip(ys).map(|(&x, &y)| f(i64::from(x), i64::from(y))).collect())));
        self.release(a);
        self.release(b);
        self.leaf(ColData::i64(out))
    }

    /// `op` with a constant: `x op k`, or `k op x` when `left`.
    pub fn bin_k(&mut self, a: V, op: Bin, k: Num, left: bool) -> V {
        match k {
            Num::F(k) => {
                let xs = self.floats(&a);
                let out: Vec<f64> = with_float_op!(op, f => if left { xs.iter().map(|&x| f(k, x)).collect() } else { xs.iter().map(|&x| f(x, k)).collect() });
                self.release(a);
                self.leaf(ColData::f64(out))
            }
            Num::I(k) => {
                // By a constant, `div` and `rem` need no divide: a shift for a power of two, else a
                // multiply-high (see `Divisor`). Both truncate toward zero, as `wrapping_div` does.
                if !left && matches!(op, Bin::Div | Bin::Rem) && k.unsigned_abs() >= 2 && k != i64::MIN {
                    let rem = matches!(op, Bin::Rem);
                    if k > 1 && k.count_ones() == 1 {
                        // A negative dividend is biased by `k - 1` first, so the quotient rounds toward zero.
                        let s = k.trailing_zeros();
                        let q = move |x: i64| (x + ((x >> 63) & (k - 1))) >> s;
                        return if rem { self.map_ints(a, move |x| x - (q(x) << s)) } else { self.map_ints(a, q) };
                    }
                    let d = Divisor::new(k);
                    macro_rules! go {
                        ($fix:literal) => {
                            if rem { self.map_ints(a, move |x| x.wrapping_sub(d.div::<$fix>(x).wrapping_mul(k))) } else { self.map_ints(a, move |x| d.div::<$fix>(x)) }
                        };
                    }
                    return match d.fix { 1 => go!(1), -1 => go!(-1), _ => go!(0) };
                }
                if self.is_i64(&a) {
                    return with_int_op!(op, f => if left { self.map_i64(a, |x| f(k, x)) } else { self.map_i64(a, |x| f(x, k)) });
                }
                // Ops closed over bytes keep a byte column with a byte constant as bytes, as
                // corgi does. Each is commutative, so the side does not matter.
                if let (ColRef::U8(xs), Ok(c)) = (self.int_col(&a), u8::try_from(k)) {
                    let out: Option<Vec<u8>> = match op {
                        Bin::Min => Some(xs.iter().map(|&x| x.min(c)).collect()),
                        Bin::Max => Some(xs.iter().map(|&x| x.max(c)).collect()),
                        Bin::And => Some(xs.iter().map(|&x| x & c).collect()),
                        Bin::Or => Some(xs.iter().map(|&x| x | c).collect()),
                        Bin::Xor => Some(xs.iter().map(|&x| x ^ c).collect()),
                        _ => None,
                    };
                    if let Some(out) = out {
                        self.release(a);
                        return self.leaf(ColData::u8(out));
                    }
                }
                // Read at the column's own storage (bytes are not widened first).
                let out: Vec<i64> = with_int_slice!(self.int_col(&a), |xs| with_int_op!(op, f => if left { xs.iter().map(|&x| f(k, i64::from(x))).collect() } else { xs.iter().map(|&x| f(i64::from(x), k)).collect() }));
                self.release(a);
                self.leaf(ColData::i64(out))
            }
        }
    }

    /// `f` on each integer of `a`, read at its own storage, written as `i64`.
    fn map_ints(&mut self, a: V, f: impl Fn(i64) -> i64) -> V {
        if self.is_i64(&a) { return self.map_i64(a, f); }
        let out: Vec<i64> = with_int_slice!(self.int_col(&a), |xs| xs.iter().map(|&x| f(i64::from(x))).collect());
        self.release(a);
        self.leaf(ColData::i64(out))
    }

    pub fn neg(&mut self, a: V) -> V {
        if self.is_float(&a) {
            let out: Vec<f64> = self.floats(&a).iter().map(|&x| canon(-x)).collect();
            self.release(a);
            return self.leaf(ColData::f64(out));
        }
        if self.is_i64(&a) { return self.map_i64(a, i64::wrapping_neg); }
        let out: Vec<i64> = self.ints(&a).iter().map(|&x| x.wrapping_neg()).collect();
        self.release(a);
        self.leaf(ColData::i64(out))
    }

    pub fn to_float(&mut self, a: V) -> V {
        let out: Vec<f64> = self.ints(&a).iter().map(|&x| x as f64).collect();
        self.release(a);
        self.leaf(ColData::f64(out))
    }

    pub fn shift(&mut self, a: V, s: Shift, n: u32) -> V {
        let f = move |x: i64| -> i64 {
            let w = x as u64;
            (match s {
                Shift::Shl => w.checked_shl(n).unwrap_or(0),
                Shift::Shr => w.checked_shr(n).unwrap_or(0),
                Shift::Rotl => w.rotate_left(n),
                Shift::Rotr => w.rotate_right(n),
            }) as i64
        };
        if self.is_i64(&a) { return self.map_i64(a, f); }
        let out: Vec<i64> = self.ints(&a).iter().map(|&x| f(x)).collect();
        self.release(a);
        self.leaf(ColData::i64(out))
    }

    /// Rows compared with a constant: a mask of 0 and 1.
    pub fn cmp_k(&mut self, a: V, p: Pred, k: Num) -> V {
        let out: Vec<u8> = match k {
            Num::I(k) => with_int_slice!(self.int_col(&a), |xs| with_pred!(p, t => xs.iter().map(|&x| t(i64::from(x).cmp(&k)) as u8).collect())),
            Num::F(k) => { let xs = self.floats(&a); let k = key(k); with_pred!(p, t => xs.iter().map(|&x| t(key(x).cmp(&k)) as u8).collect()) }
        };
        self.release(a);
        self.leaf(ColData::u8(out))
    }

    /// Two values compared row by row, in structural order: a mask of 0 and 1.
    pub fn cmp(&mut self, a: V, b: V, p: Pred) -> V {
        // Two leaves: one loop over the pairs of elements.
        if matches!(self.hdrs[a.id()].kind, NodeKind::Leaf { .. }) && matches!(self.hdrs[b.id()].kind, NodeKind::Leaf { .. }) {
            let out: Vec<u8> = if self.is_float(&a) {
                let (x, y) = (self.floats(&a), self.floats(&b));
                with_pred!(p, t => x.iter().zip(y).map(|(&i, &j)| t(key(i).cmp(&key(j))) as u8).collect())
            } else {
                with_int_slice!(self.int_col(&a), |x| with_int_slice!(self.int_col(&b), |y|
                    with_pred!(p, t => x.iter().zip(y).map(|(&i, &j)| t(i64::from(i).cmp(&i64::from(j))) as u8).collect())))
            };
            self.release(a);
            self.release(b);
            return self.leaf(ColData::u8(out));
        }
        let rows = self.rows(&a);
        let at: Vec<usize> = (0..rows).collect();
        let signs = self.signs(a.id(), b.id(), &at, &at);
        self.release(a);
        self.release(b);
        self.leaf(ColData::u8(signs.into_iter().map(|s| p.test(s) as u8).collect()))
    }

    /// Per-row blend: row `i` is `then[i]` where `mask[i]` is set, else `other[i]`. Leaves blend
    /// element by element; other shapes gather from the two sources by the mask.
    pub fn select(&mut self, mask: V, then: V, other: V) -> V {
        // Two leaves at one storage: a branch-free blend written into whichever side is held
        // only here, as a conditional move would.
        if let (NodeKind::Leaf { kind: kt, .. }, NodeKind::Leaf { kind: ko, .. }) = (self.hdrs[then.id()].kind, self.hdrs[other.id()].kind) {
            let done = match (kt, ko) {
                (Kind::U8, Kind::U8) => self.blend_in_place::<u8>(&mask, &then, &other),
                (Kind::F64, Kind::F64) => self.blend_in_place::<f64>(&mask, &then, &other),
                // Integers into an i64 side, the other side read at its storage (or as a constant).
                (Kind::I64, k) | (k, Kind::I64) if k != Kind::F64 => {
                    if kt == Kind::I64 && self.blend_into_i64(&mask, &then, &other, true) { Some(true) }
                    else if ko == Kind::I64 && self.blend_into_i64(&mask, &other, &then, false) { Some(false) }
                    else { None }
                }
                _ => None,
            };
            if let Some(into_then) = done {
                self.release(mask);
                let (keep, drop) = if into_then { (then, other) } else { (other, then) };
                self.release(drop);
                return keep;
            }
        }
        if matches!(self.hdrs[then.id()].kind, NodeKind::Leaf { .. }) {
            let out = {
                let m = self.mask(&mask);
                if self.is_float(&then) {
                    let (t, o) = (self.floats(&then), self.floats(&other));
                    ColData::f64(m.iter().zip(t).zip(o).map(|((&b, &x), &y)| select_unpredictable(b != 0, x, y)).collect())
                } else if let (ColRef::U8(xs), ColRef::U8(ys)) = (self.int_col(&then), self.int_col(&other)) {
                    // Two byte columns blend as bytes.
                    ColData::u8(m.iter().zip(xs).zip(ys).map(|((&b, &x), &y)| select_unpredictable(b != 0, x, y)).collect())
                } else {
                    // A constant on either side is read as itself, not filled first; a column at its
                    // own storage. Each choice is a select: with two storages, an `if` compiled to
                    // a branch on each mask byte.
                    let out: Vec<i64> = match (self.const_int(&then), self.const_int(&other)) {
                        (Some(x), Some(y)) => m.iter().map(|&b| select_unpredictable(b != 0, x, y)).collect(),
                        (Some(x), None) => with_int_slice!(self.int_col(&other), |ys| m.iter().zip(ys).map(|(&b, &y)| select_unpredictable(b != 0, x, i64::from(y))).collect()),
                        (None, Some(y)) => with_int_slice!(self.int_col(&then), |xs| m.iter().zip(xs).map(|(&b, &x)| select_unpredictable(b != 0, i64::from(x), y)).collect()),
                        (None, None) => with_int_slice!(self.int_col(&then), |xs| with_int_slice!(self.int_col(&other), |ys|
                            m.iter().zip(xs).zip(ys).map(|((&b, &x), &y)| select_unpredictable(b != 0, i64::from(x), i64::from(y))).collect())),
                    };
                    // Two sides that stand for bytes (a byte constant among them) blend to bytes,
                    // as corgi's do.
                    if self.is_u8(&then) && self.is_u8(&other) { ColData::u8(out.into_iter().map(|x| x as u8).collect()) } else { ColData::i64(out) }
                }
            };
            self.release(mask);
            self.release(then);
            self.release(other);
            return self.leaf(out);
        }
        let tags: Vec<usize> = self.mask(&mask).iter().map(|&b| if b != 0 { 0 } else { 1 }).collect();
        self.release(mask);
        let rows: Vec<usize> = (0..tags.len()).collect();
        let out = self.gather_copy(&[&then, &other], &tags, &rows);
        self.release(then);
        self.release(other);
        out
    }

    /// Blend into `dst`, an `i64` leaf, in place when it can be written: position `i` keeps `dst`'s
    /// value where the mask says `dst`'s side (`then` when `into_then`), else takes `src`'s, read at
    /// its storage, or as its one value when it is a constant. Whether it was written.
    fn blend_into_i64(&mut self, mask: &V, dst: &V, src: &V, into_then: bool) -> bool {
        let (cm, cd, cs) = (self.leaf_col(mask), self.leaf_col(dst), self.leaf_col(src));
        if cd == NONE || cs == NONE || cd == cs || cd == cm || self.leaf_mut::<i64>(dst).is_none() { return false; }
        // Lift the written column out of the arena, so the other side and the mask can be read.
        let mut slot = std::mem::replace(&mut self.cols[cd], Slot::Dead);
        {
            let d: &mut [i64] = slot_mut(&mut slot).expect("checked writable");
            let m = self.mask(mask);
            match self.col(cs) {
                ColRef::Affine(f) if f.b == 0 => {
                    for (x, &b) in d.iter_mut().zip(m.iter()) { *x = if (b != 0) == into_then { *x } else { f.a }; }
                }
                // Each position's choice as a mask of all ones or all zeros, so that it cannot
                // compile to a branch on the data (a branch here mispredicted on every other row).
                c => with_int_slice!(c, |s| if into_then {
                    for ((x, &y), &b) in d.iter_mut().zip(s).zip(m.iter()) { let k = -((b != 0) as i64); *x = (*x & k) | (i64::from(y) & !k); }
                } else {
                    for ((x, &y), &b) in d.iter_mut().zip(s).zip(m.iter()) { let k = -((b != 0) as i64); *x = (i64::from(y) & k) | (*x & !k); }
                }),
            }
        }
        self.cols[cd] = slot;
        true
    }

    /// Blend `then` and `other` (leaves stored as `T`) by `mask` into one of them in place: into
    /// `then` if it can be written, else into `other`. `Some(true)` if into `then`, `Some(false)` if
    /// into `other`, `None` if neither can be written (or they share a column with each other or
    /// the mask).
    fn blend_in_place<T: Elem + Copy>(&mut self, mask: &V, then: &V, other: &V) -> Option<bool> {
        let (cm, ct, co) = (self.leaf_col(mask), self.leaf_col(then), self.leaf_col(other));
        for (dst, into_then) in [(then, true), (other, false)] {
            let (cd, cs) = if into_then { (ct, co) } else { (co, ct) };
            // The other side must be stored as `T` too (an affine column is not).
            if cd == NONE || cs == NONE || cd == cs || cd == cm || T::of_ref(self.col(cs)).is_none() || self.leaf_mut::<T>(dst).is_none() { continue; }
            // Lift the written column out of the arena, so the other side and the mask can be read.
            let mut slot = std::mem::replace(&mut self.cols[cd], Slot::Dead);
            {
                let d: &mut [T] = slot_mut(&mut slot).expect("checked writable");
                let s: &[T] = T::of_ref(self.col(cs)).expect("one storage");
                let m = self.mask(mask);
                for ((x, &y), &b) in d.iter_mut().zip(s).zip(m.iter()) {
                    *x = if (b != 0) == into_then { *x } else { y };
                }
            }
            self.cols[cd] = slot;
            return Some(into_then);
        }
        None
    }

    /// A leaf's column at its own storage, or `None` for a node that is not a leaf. A leaf with
    /// no column has no elements.
    fn leaf_ref(&self, n: usize) -> Option<ColRef<'_>> {
        match self.hdrs[n].kind {
            NodeKind::Leaf { col, kind } if col == NONE => Some(if kind == Kind::F64 { ColRef::F64(&[]) } else { ColRef::I64(&[]) }),
            NodeKind::Leaf { col, .. } => Some(self.col(col)),
            _ => None,
        }
    }

    /// The order of element pairs of leaves `a` and `b`, read at their own storage: each side's
    /// storage matched once (an affine column read as `a + b * i`, a `u8` column widened per
    /// element), one element compare per pair, no widening copy. A row past a leaf's column (a
    /// miss) reads as the default, zero.
    fn leaf_signs<const EQ: bool>(&self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        fn go<const EQ: bool, K: Ord>(x: impl Fn(usize) -> K, y: impl Fn(usize) -> K, ia: &[usize], ib: &[usize]) -> Vec<i8> {
            ia.iter().zip(ib).map(|(&i, &j)| compare::<EQ, _>(&x(i), &y(j))).collect()
        }
        let (ca, cb) = (self.leaf_ref(a).expect("compare: shape mismatch"), self.leaf_ref(b).expect("compare: shape mismatch"));
        // The guard against a miss is the bounds check a read would make anyway.
        if let (ColRef::F64(x), ColRef::F64(y)) = (ca, cb) {
            return go::<EQ, _>(|i| key(x.get(i).copied().unwrap_or_default()), |j| key(y.get(j).copied().unwrap_or_default()), ia, ib);
        }
        with_ints_or_zero!(ca, |x| with_ints_or_zero!(cb, |y| go::<EQ, _>(x, y, ia, ib)))
    }

    /// The order of row pairs of lists whose elements are leaves `a` and `b`, rows given by row
    /// ends `ra` and `rb`, compared as slices up to their first difference: `None` when the
    /// elements are not leaves. The storages and the row ends are matched once, and each pair is
    /// one slice comparison (floats by their keys; integers at different storages, or affine,
    /// element by element through their readers). A missed row is empty.
    fn row_signs<const EQ: bool>(&self, a: usize, b: usize, ra: Ends, rb: Ends, ia: &[usize], ib: &[usize]) -> Option<Vec<i8>> {
        Some(match (self.leaf_ref(a)?, self.leaf_ref(b)?) {
            (ColRef::U8(x), ColRef::U8(y)) => by_ends(ra, rb, ia, ib, |(a0, a1), (b0, b1)| compare::<EQ, _>(&x[a0..a1], &y[b0..b1])),
            (ColRef::I64(x), ColRef::I64(y)) => by_ends(ra, rb, ia, ib, |(a0, a1), (b0, b1)| compare::<EQ, _>(&x[a0..a1], &y[b0..b1])),
            (ColRef::F64(x), ColRef::F64(y)) => by_ends(ra, rb, ia, ib, |(a0, a1), (b0, b1)| compare_iter::<EQ, _>(x[a0..a1].iter().copied().map(key), y[b0..b1].iter().copied().map(key))),
            (ca, cb) => with_ints!(ca, |x| with_ints!(cb, |y| by_ends(ra, rb, ia, ib, |(a0, a1), (b0, b1)| compare_iter::<EQ, _>((a0..a1).map(&x), (b0..b1).map(&y))))),
        })
    }

    /// The structural order of row pairs: for each `k`, the sign of comparing row `ia[k]` of node
    /// `a` with row `ib[k]` of node `b` (`-1`, `0`, `1`). Leaves compare by value (floats by their
    /// keys); products field by field; lists element by element, then by length; sums by tag,
    /// then by payload. One pass per level of the shape, over all pairs at once.
    ///
    /// Each level reads its nodes at the pairs it is handed only (DESIGN.md, "Reading a node at a
    /// level's rows"): a route is read through its positions at the pairs, never resolved, and a
    /// leaf at its own storage, never widened whole. A row that does not exist (a miss, from a
    /// route or past a node's rows) reads as the default of the node's type: zero, the empty
    /// list, a sum's first lane at its default.
    pub fn signs(&self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        self.compare_pairs::<false>(a, b, ia, ib)
    }

    /// Indexed structural equality of two values of the same shape. Each result is zero
    /// for equal rows and one otherwise. A missing row reads as its shape's default.
    pub fn equal_idx(&self, a: &V, b: &V, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        assert_eq!(ia.len(), ib.len(), "equal_idx: pair count");
        self.compare_pairs::<true>(a.id(), b.id(), ia, ib)
    }

    fn compare_pairs<const EQ: bool>(&self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        if EQ && a == b {
            let mut differ = vec![0; ia.len()];
            self.pairs_differ(a, super::order::Pairs::Explicit(ia, ib), &mut differ);
            return differ.into_iter().map(|d| d as i8).collect();
        }
        if matches!(self.hdrs[a].kind, NodeKind::Select { .. }) || matches!(self.hdrs[b].kind, NodeKind::Select { .. }) {
            // The pairs mapped through the routes' positions, a miss to `MISS`; then the bases.
            let (a, pa) = self.through(a, &Path::top());
            let (b, pb) = self.through(b, &Path::top());
            return self.compare_pairs::<EQ>(a, b, &pa.map(ia), &pb.map(ib));
        }
        let n = ia.len();
        match self.hdrs[a].kind {
            NodeKind::Leaf { .. } => self.leaf_signs::<EQ>(a, b, ia, ib),
            NodeKind::Prod { start: sa, n: k } => {
                let NodeKind::Prod { start: sb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
                let mut out = vec![0i8; n];
                for f in 0..k {
                    // Only the pairs still tied need the next field.
                    let tied: Vec<usize> = crate::flat::kernels::where_kept(n, |i| out[i] == 0);
                    if tied.is_empty() { break; }
                    let (ta, tb): (Vec<usize>, Vec<usize>) = tied.iter().map(|&i| (ia[i], ib[i])).unzip();
                    let s = self.compare_pairs::<EQ>(self.kids[sa + f], self.kids[sb + f], &ta, &tb);
                    for (&i, s) in tied.iter().zip(s) { out[i] = s; }
                }
                out
            }
            NodeKind::List { elems, .. } => self.list_signs::<EQ>(a, b, elems, ia, ib),
            NodeKind::Sum { .. } => self.sum_signs::<EQ>(a, b, ia, ib),
            NodeKind::Select { .. } => unreachable!("read through above"),
        }
    }

    /// [`Heap::signs`] for lists `a` and `b`, the elements of `a` being node `ea`.
    fn list_signs<const EQ: bool>(&self, a: usize, b: usize, ea: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        let n = ia.len();
        let NodeKind::List { elems: eb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
        // Lists of leaves: each pair of rows compared as two slices.
        let (ra, rb) = (self.ends(a), self.ends(b));
        if let Some(out) = self.row_signs::<EQ>(ea, eb, ra, rb, ia, ib) { return out; }
        let sa: Vec<(usize, usize)> = ia.iter().map(|&r| ra.span(r)).collect();
        let sb: Vec<(usize, usize)> = ib.iter().map(|&r| rb.span(r)).collect();
        // Elements of one value decide nothing: rows order by their lengths.
        if self.one_value(ea) { return sa.iter().zip(&sb).map(|(x, y)| compare::<EQ, _>(&(x.1 - x.0), &(y.1 - y.0))).collect(); }
        // Lists of anything else: position by position over the pairs still tied, so a
        // pair is read only up to its first difference, in windows of positions
        // (`by_windows`), doubling where an element has a bounded size (it holds no list).
        let doubling = !self.holds_list(ea) && !self.holds_list(eb);
        let mut out = vec![0i8; n];
        let live = if EQ {
            for k in 0..n { out[k] = ((sa[k].1 - sa[k].0) != (sb[k].1 - sb[k].0)) as i8; }
            crate::flat::kernels::where_kept(n, |k| out[k] == 0)
        } else { (0..n).collect() };
        crate::flat::kernels::by_windows(&mut out, |k| (sa[k], sb[k]), live, doubling, |out, owner, pa, pb| {
            let s = self.compare_pairs::<EQ>(ea, eb, pa, pb);
            // A pair's elements are in position order: its first nonzero sign decides it.
            for (&k, s) in owner.iter().zip(s) {
                out[k] = select_unpredictable(out[k] == 0, s, out[k]);
            }
        }, |out, k, ended| {
            // A pair still tied whose shorter row ended in the window is decided by length,
            // without a branch on the data, and stays live only if still tied with neither ended.
            let (la, lb) = (sa[k].1 - sa[k].0, sb[k].1 - sb[k].0);
            out[k] = select_unpredictable(out[k] == 0 && ended, compare::<EQ, _>(&la, &lb), out[k]);
            out[k] == 0 && !ended
        });
        out
    }

    /// [`Heap::signs`] for sums `a` and `b`.
    fn sum_signs<const EQ: bool>(&self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        let n = ia.len();
        let NodeKind::Sum { start: sa, n: lanes, .. } = self.hdrs[a].kind else { unreachable!() };
        let NodeKind::Sum { start: sb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
        let (la, oa) = self.lanes_of(a, ia);
        let (lb, ob) = self.lanes_of(b, ib);
        let ta: Vec<(usize, usize)> = la.into_iter().zip(oa).collect();
        let tb: Vec<(usize, usize)> = lb.into_iter().zip(ob).collect();
        let mut out: Vec<i8> = ta.iter().zip(&tb).map(|(x, y)| compare::<EQ, _>(&x.0, &y.0)).collect();
        // The pairs still tied, grouped by their lane in one pass: each lane reads only its own.
        let tied = crate::flat::kernels::by_lane(n, lanes, |k| std::hint::select_unpredictable(out[k] == 0, ta[k].0, lanes), |k| k, false);
        for l in 0..lanes {
            let same = tied.lane(l);
            if same.is_empty() { continue; }
            let (pa, pb): (Vec<usize>, Vec<usize>) = same.iter().map(|&k| (ta[k].1, tb[k].1)).unzip();
            let s = self.compare_pairs::<EQ>(self.kids[sa + l], self.kids[sb + l], &pa, &pb);
            for (&k, s) in same.iter().zip(s) { out[k] = s; }
        }
        out
    }
}

/// Pairs of rows compared by `f` on their element ranges, rows given by row ends `ra` and `rb`
/// (a row past the ends, a miss, is empty): one loop for each pairing of row-end storages.
fn by_ends(ra: Ends, rb: Ends, ia: &[usize], ib: &[usize], f: impl Fn((usize, usize), (usize, usize)) -> i8) -> Vec<i8> {
    fn go(sa: impl Fn(usize) -> (usize, usize), sb: impl Fn(usize) -> (usize, usize), ia: &[usize], ib: &[usize], f: impl Fn((usize, usize), (usize, usize)) -> i8) -> Vec<i8> {
        ia.iter().zip(ib).map(|(&i, &j)| f(sa(i), sb(j))).collect()
    }
    fn col(e: &[i64]) -> impl Fn(usize) -> (usize, usize) + '_ { move |r| if r < e.len() { (if r == 0 { 0 } else { e[r - 1] as usize }, e[r] as usize) } else { (0, 0) } }
    fn aff(f: Affine) -> impl Fn(usize) -> (usize, usize) { move |r| if r < f.len { (if r == 0 { 0 } else { f.at(r - 1) as usize }, f.at(r) as usize) } else { (0, 0) } }
    match (ra, rb) {
        (Ends::Col(p), Ends::Col(q)) => go(col(p), col(q), ia, ib, f),
        (Ends::Col(p), Ends::Affine(q)) => go(col(p), aff(q), ia, ib, f),
        (Ends::Affine(p), Ends::Col(q)) => go(aff(p), col(q), ia, ib, f),
        (Ends::Affine(p), Ends::Affine(q)) => go(aff(p), aff(q), ia, ib, f),
    }
}

/// Equality and ordering share the descent through fields, lanes and routes.
fn compare<const EQ: bool, T: Ord + ?Sized>(x: &T, y: &T) -> i8 {
    if EQ { (x != y) as i8 } else { x.cmp(y) as i8 }
}

fn compare_iter<const EQ: bool, T: Ord>(x: impl ExactSizeIterator<Item = T>, y: impl ExactSizeIterator<Item = T>) -> i8 {
    if EQ { (x.len() != y.len() || !x.eq(y)) as i8 } else { x.cmp(y) as i8 }
}

/// Division of an `i64` by a constant `d` with no divide: the multiplier `m` and shift `s` that make
/// `x / d` a multiply-high, a shift and a sign correction (Granlund and Montgomery; Hacker's
/// Delight, figure 10-1), as corgi's `ops/numeric.rs` has it.
/// Truncating, as `wrapping_div`, for `2 <= |d|` and `d != i64::MIN`.
#[derive(Clone, Copy)]
struct Divisor {
    m: i64,
    s: u32,
    /// `x` added (1) or taken (-1) from the high half: `m` came out with the wrong sign for `d`.
    fix: i64,
}

impl Divisor {
    fn new(d: i64) -> Divisor {
        debug_assert!(d.unsigned_abs() >= 2 && d != i64::MIN);
        let ad = d.unsigned_abs();
        let two63 = 1u64 << 63;
        let t = two63 + ((d as u64) >> 63);
        // |nc|, the largest multiple of `d`, less one, below 2^63.
        let anc = t - 1 - t % ad;
        let mut p = 63;
        let (mut q1, mut r1) = (two63 / anc, two63 % anc);
        let (mut q2, mut r2) = (two63 / ad, two63 % ad);
        loop {
            p += 1;
            (q1, r1) = (q1.wrapping_mul(2), r1.wrapping_mul(2));
            if r1 >= anc { (q1, r1) = (q1.wrapping_add(1), r1 - anc); }
            (q2, r2) = (q2.wrapping_mul(2), r2.wrapping_mul(2));
            if r2 >= ad { (q2, r2) = (q2.wrapping_add(1), r2 - ad); }
            let delta = ad - r2;
            if !(q1 < delta || (q1 == delta && r1 == 0)) { break; }
        }
        let m = q2.wrapping_add(1) as i64;
        let m = if d < 0 { m.wrapping_neg() } else { m };
        let fix = if d > 0 && m < 0 { 1 } else if d < 0 && m > 0 { -1 } else { 0 };
        Divisor { m, s: p - 64, fix }
    }

    /// `x / d`, with the correction `FIX` (this divisor's `fix`) fixed per loop.
    #[inline]
    fn div<const FIX: i64>(self, x: i64) -> i64 {
        let q = ((self.m as i128 * x as i128) >> 64) as i64;
        let q = match FIX { 1 => q.wrapping_add(x), -1 => q.wrapping_sub(x), _ => q } >> self.s;
        // Toward zero: a negative quotient rounds up.
        q + ((q as u64) >> 63) as i64
    }
}
