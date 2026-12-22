//! Family 3: element-wise kernels on leaves, and the structural comparison that `eq`, `lt` and
//! `order`'s `adjacent` share.
//!
//! One loop shape: read each operand as a typed slice (integers of any width widen to `i64`
//! as they are read), apply the scalar function, write a new column. A constant operand is the
//! same loop with one slice replaced by the value.

use crate::{Pred, Scalar, ShiftOp};
use crate::flat::col::{block_buf, canon, f64_of_key, key, ColData, ColRef, IntWriter, Ints, Kind, Off, Offs, Width, BLOCK, plan};
use crate::flat::col::{with_int_slice, with_ints, with_offs};
use crate::flat::heap::{slot_data_mut, Heap, NodeKind, Slot, EMPTY_INTS, NONE, V};
use crate::flat::heap::path::Path;
use std::hint::select_unpredictable;

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum WiseOp {
    /// Element-wise on leaves: two operands, or one and a constant (`x op k`, or `k op x` when
    /// the flag is set).
    Bin(Bin),
    BinK(Bin, Scalar, bool),
    Neg,
    ToFloat,
    Shift(ShiftOp, u32),
    /// Structural comparison of two values, or of a leaf with a constant: a mask.
    Cmp(Pred),
    CmpK(Pred, Scalar),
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

impl Bin {
    /// The bounds of `x op y` over `x` in `a` and `y` in `b`, as the integer op computes it,
    /// when no result can wrap: `None` when one might, or when the op has no rule here.
    pub(crate) fn bounds(self, (al, ah): (i64, i64), (bl, bh): (i64, i64)) -> Option<(i64, i64)> {
        let fit = |l: i128, h: i128| (l >= i64::MIN as i128 && h <= i64::MAX as i128).then_some((l as i64, h as i64));
        let (al, ah, bl, bh) = (al as i128, ah as i128, bl as i128, bh as i128);
        match self {
            Bin::Add => fit(al + bl, ah + bh),
            Bin::Sub => fit(al - bh, ah - bl),
            Bin::Mul => {
                let c = [al * bl, al * bh, ah * bl, ah * bh];
                fit(*c.iter().min().unwrap(), *c.iter().max().unwrap())
            }
            Bin::Min => fit(al.min(bl), ah.min(bh)),
            Bin::Max => fit(al.max(bl), ah.max(bh)),
            // A quotient is no larger than its dividend (and `x / 0` is zero), except `MIN / -1`.
            Bin::Div if al >= 0 && bl >= 0 => fit(0, ah),
            Bin::Div if al > i64::MIN as i128 => { let m = al.abs().max(ah.abs()); fit(-m, m) }
            // A remainder has its dividend's sign and is no larger (and `x % 0` is `x`).
            Bin::Rem => fit(al.min(0), ah.max(0)),
            Bin::And if al >= 0 && bl >= 0 => fit(0, ah.min(bh)),
            Bin::And if al >= 0 => fit(0, ah),
            Bin::And if bl >= 0 => fit(0, bh),
            // Bits of two nonnegative integers stay below the next power of two of the larger.
            Bin::Or | Bin::Xor if al >= 0 && bl >= 0 => fit(0, ((ah.max(bh) as u64 + 1).next_power_of_two() - 1) as i128),
            _ => None,
        }
    }
}

/// Bounds, or every `i64` when there are none.
fn all(b: Option<(i64, i64)>) -> (i64, i64) { b.unwrap_or((i64::MIN, i64::MAX)) }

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
            ColRef::Int(r) => { let base = r.base; with_offs!(r.offs, |s| { let $f = |i: usize| s.get(i).map_or(0, |&x| base.wrapping_add(x.get() as i64)); $body }) }
            ColRef::F64(_) => panic!("integers expected, found floats"),
        }
    };
}

pub use crate::flat::heap::TypeError;

impl<'a> Heap<'a> {
    /// The shape rule of each op: what its operand must be, read from the headers in place, so it
    /// costs a few reads whatever the rows. Checked before the kernel runs, the kernel's own reads
    /// cannot then fail.
    pub(crate) fn check_wise(&self, op: &WiseOp, x: &V) -> Result<(), TypeError> {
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
                (Some(x), Scalar::Int(_)) if x.is_int() => Ok(()),
                (Some(Kind::F64), Scalar::Float(_)) if floats_allow(*b) => Ok(()),
                (_, Scalar::Float(c)) => TypeError::expected(&format!("{b:?} with constant {}", f64_of_key(*c)), "a compatible float leaf", s),
                _ => err(&format!("a leaf of the kind of {k:?}")),
            },
            WiseOp::Neg => if s.leaf().is_some() { Ok(()) } else { err("a leaf") },
            WiseOp::ToFloat | WiseOp::Shift(..) => if s.is_int() { Ok(()) } else { err("Int") },
            WiseOp::Cmp(_) => if s.is_prod_of(2) && s.field(0).same_type(s.field(1)) { Ok(()) } else { err("two operands of one type") },
            // In corgi's words, which name the op as it reads in a program.
            WiseOp::CmpK(_, k) => match (s.leaf(), k) {
                (Some(x), Scalar::Int(_)) if x.is_int() => Ok(()),
                (Some(Kind::F64), Scalar::Float(_)) => Ok(()),
                (None, _) => TypeError::expected("compare with a constant", "a leaf", s),
                (Some(_), Scalar::Int(c)) => Err(TypeError(format!("compare with a constant: {s:?} against Int({c})"))),
                (Some(_), Scalar::Float(c)) => Err(TypeError(format!("compare with a constant: {s:?} against Float({})", f64_of_key(*c)))),
            },
            WiseOp::Select => if s.is_prod_of(3) && s.field(0).is_int() && s.field(1).same_type(s.field(2)) { Ok(()) } else { err("(Int mask, T, T)") },
        }
    }
}

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub(crate) fn apply_wise(&mut self, op: &WiseOp, x: V) -> V {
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

    /// `f(x)` for each integer of a leaf. A first pass a block at a time finds the results'
    /// bounds; the second writes them in place when the leaf is writable and its frame holds them,
    /// and otherwise into a new column at the width the bounds need.
    pub(crate) fn map_ints(&mut self, v: V, f: impl Fn(i64) -> i64) -> V {
        let c = self.int_col(&v);
        let n = c.len();
        let mut buf = block_buf(n);
        let (mut lo, mut hi) = if n == 0 { (0, 0) } else { (i64::MAX, i64::MIN) };
        for a in (0..n).step_by(BLOCK) {
            let b = &mut buf[..(n - a).min(BLOCK)];
            c.decode(a, b);
            for x in b.iter() { let y = f(*x); lo = lo.min(y); hi = hi.max(y); }
        }
        if let Some(ints) = self.leaf_ints_mut(&v) {
            let base = ints.base;
            if lo >= base && hi.wrapping_sub(base) as u64 <= ints.offs.view().width().max() {
                fn go<W: Off>(s: &mut [W], base: i64, f: impl Fn(i64) -> i64) {
                    for x in s.iter_mut() { *x = W::new(f(base.wrapping_add(x.get() as i64)).wrapping_sub(base) as u64); }
                }
                match &mut ints.offs {
                    Offs::U0(s) => go(s, base, &f),
                    Offs::U8(s) => go(s, base, &f),
                    Offs::U16(s) => go(s, base, &f),
                    Offs::U32(s) => go(s, base, &f),
                    Offs::U64(s) => go(s, base, &f),
                }
                (ints.lo, ints.hi) = (lo, hi);
                return v;
            }
        }
        let c = self.int_col(&v);
        let mut out = IntWriter::new(lo, hi, n);
        for a in (0..n).step_by(BLOCK) {
            let b = &mut buf[..(n - a).min(BLOCK)];
            c.decode(a, b);
            for x in b.iter_mut() { *x = f(*x); }
            out.extend(b);
        }
        self.release(v);
        self.leaf(ColData::ints(out.finish()))
    }

    /// `f(x)` for each integer of a leaf, every result in `lo ..= hi` (planned from the operand's
    /// bounds): written in place a block at a time when the leaf is writable and its column
    /// takes the bounds, and otherwise decoded, computed and written a block at a time at the width the
    /// bounds need.
    pub(crate) fn map_planned(&mut self, v: V, (lo, hi): (i64, i64), f: impl Fn(i64) -> i64) -> V {
        if let Some((ints, to)) = self.leaf_ints_mut(&v).and_then(|i| i.takes(lo, hi).map(|to| (i, to))) {
            let n = ints.offs.view().len();
            let mut buf = Vec::new();
            for a in (0..n).step_by(BLOCK) { ints.rewrite_block(a, (a + BLOCK).min(n), to, &mut buf, |b| for x in b.iter_mut() { *x = f(*x); }); }
            (ints.base, ints.lo, ints.hi) = (to, lo, hi);
            return v;
        }
        let c = self.int_col(&v);
        let n = c.len();
        let (mut out, mut buf) = (IntWriter::new(lo, hi, n), block_buf(n));
        for a in (0..n).step_by(BLOCK) {
            let z = (a + BLOCK).min(n);
            if out.extend_decoded(c, a, z, |b, base| for x in b.iter_mut() { *x = f(*x).wrapping_sub(base); }) { continue; }
            let b = c.block(a, &mut buf[..z - a]);
            out.extend_map(b, &f);
        }
        self.release(v);
        self.leaf(ColData::ints(out.finish()))
    }

    /// `f(x, y)` over two integer leaves of one length, every result in `lo ..= hi`: written into
    /// `x`'s column in place when it is writable and takes the bounds, and otherwise
    /// into a new column at the width the bounds need, a block at a time either way.
    pub(crate) fn zip_planned(&mut self, x: V, y: V, (lo, hi): (i64, i64), f: impl Fn(i64, i64) -> i64) -> V {
        let n = self.rows(&x);
        let mut ys = block_buf(n);
        if let Some(to) = self.leaf_ints_mut(&x).and_then(|i| i.takes(lo, hi)) {
            let mut buf = Vec::new();
            for a in (0..n).step_by(BLOCK) {
                let z = (a + BLOCK).min(n);
                let yb = &mut ys[..z - a];
                self.int_col(&y).decode(a, yb);
                let ints = self.leaf_ints_mut(&x).expect("writable");
                ints.rewrite_block(a, z, to, &mut buf, |b| for (p, &q) in b.iter_mut().zip(yb.iter()) { *p = f(*p, q); });
            }
            let ints = self.leaf_ints_mut(&x).expect("writable");
            (ints.base, ints.lo, ints.hi) = (to, lo, hi);
            self.release(y);
            return x;
        }
        let (cx, cy) = (self.int_col(&x), self.int_col(&y));
        let (mut out, mut xs) = (IntWriter::new(lo, hi, n), block_buf(n));
        for a in (0..n).step_by(BLOCK) {
            let m = (n - a).min(BLOCK);
            let yb = cy.block(a, &mut ys[..m]);
            if out.extend_decoded(cx, a, a + m, |b, base| for (p, &q) in b.iter_mut().zip(yb) { *p = f(*p, q).wrapping_sub(base); }) { continue; }
            let xb = cx.block(a, &mut xs[..m]);
            out.extend_zip(xb, yb, &f);
        }
        self.release(x);
        self.release(y);
        self.leaf(ColData::ints(out.finish()))
    }

    /// `op` element by element over two leaves of one length.
    pub(crate) fn bin(&mut self, a: V, b: V, op: Bin) -> V {
        if self.is_float(&a) {
            let out: Vec<f64> = with_float_op!(op, f => self.floats(&a).iter().zip(self.floats(&b)).map(|(&x, &y)| f(x, y)).collect());
            self.release(a);
            self.release(b);
            return self.leaf(ColData::f64(out));
        }
        // An operand that is a constant is the op with a constant.
        if let Some(k) = self.const_int(&b) { self.release(b); return self.bin_k(a, op, Scalar::Int(k), false); }
        if let Some(k) = self.const_int(&a) { self.release(a); return self.bin_k(b, op, Scalar::Int(k), true); }
        // Ops closed over bytes keep two byte columns as bytes: the result fits, and what follows
        // reads an eighth of the memory.
        if let (Some(x), Some(y)) = (self.bytes_of(&a), self.bytes_of(&b)) {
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
        // The output's bounds from the operands' (every `i64` when the op could wrap), written at
        // the width they need, a block at a time.
        let bounds = all(op.bounds(self.int_col(&a).int_bounds(), self.int_col(&b).int_bounds()));
        with_int_op!(op, f => self.zip_planned(a, b, bounds, f))
    }

    /// `op` with a constant: `x op k`, or `k op x` when `left`.
    pub(crate) fn bin_k(&mut self, a: V, op: Bin, k: Scalar, left: bool) -> V {
        match k {
            Scalar::Float(k) => {
                let k = f64_of_key(k);
                let xs = self.floats(&a);
                let out: Vec<f64> = with_float_op!(op, f => if left { xs.iter().map(|&x| f(k, x)).collect() } else { xs.iter().map(|&x| f(x, k)).collect() });
                self.release(a);
                self.leaf(ColData::f64(out))
            }
            Scalar::Int(k) => {
                // By a constant, `div` and `rem` need no divide: a shift for a power of two, else a
                // multiply-high (see `Divisor`). Both truncate toward zero, as `wrapping_div` does.
                if !left && matches!(op, Bin::Div | Bin::Rem) && k.unsigned_abs() >= 2 && k != i64::MIN {
                    let rem = matches!(op, Bin::Rem);
                    let db = all(op.bounds(self.int_col(&a).int_bounds(), (k, k)));
                    if k > 1 && k.count_ones() == 1 {
                        // A negative dividend is biased by `k - 1` first, so the quotient rounds toward zero.
                        let s = k.trailing_zeros();
                        let q = move |x: i64| (x + ((x >> 63) & (k - 1))) >> s;
                        return if rem { self.map_planned(a, db, move |x| x - (q(x) << s)) } else { self.map_planned(a, db, q) };
                    }
                    let d = Divisor::new(k);
                    macro_rules! go {
                        ($fix:literal) => {
                            if rem { self.map_planned(a, db, move |x| x.wrapping_sub(d.div::<$fix>(x).wrapping_mul(k))) } else { self.map_planned(a, db, move |x| d.div::<$fix>(x)) }
                        };
                    }
                    return match d.fix { 1 => go!(1), -1 => go!(-1), _ => go!(0) };
                }
                // Ops closed over bytes keep a byte column with a byte constant as bytes, as
                // corgi does. Each is commutative, so the side does not matter.
                if let (Some(xs), Ok(c)) = (self.bytes_of(&a), u8::try_from(k)) {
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
                // The output's bounds from the operand's and the constant (every `i64` when the op
                // could wrap). Adding a constant to a writable leaf moves its base, and the offsets stay
                // as they are. That gives the right integers even where a result wraps, but it is
                // done only when none can, so that the bounds stay tight and the offsets still
                // order as the integers do. Of a leaf that is not writable, narrow offsets are
                // copied as they are, unless the bounds fit narrower ones.
                let ab = self.int_col(&a).int_bounds();
                let bounds = if left { op.bounds((k, k), ab) } else { op.bounds(ab, (k, k)) };
                let shift = match (op, left) { (Bin::Add, _) => Some(k), (Bin::Sub, false) => k.checked_neg(), _ => None };
                if let (Some(d), Some((lo, hi))) = (shift, bounds) {
                    if let Some(ints) = self.leaf_ints_mut(&a) {
                        if let Some(base) = ints.base.checked_add(d) {
                            (ints.base, ints.lo, ints.hi) = (base, lo, hi);
                            return a;
                        }
                    } else {
                        let r = self.int_col(&a).ints_ref();
                        let w = r.offs.width();
                        if let (true, Some(base)) = (w < Width::W8 && w <= plan(lo, hi).1, r.base.checked_add(d)) {
                            let out = Ints { base, lo, hi, offs: r.offs.to_owned() };
                            self.release(a);
                            return self.leaf(ColData::ints(out));
                        }
                    }
                }
                let bounds = all(bounds);
                with_int_op!(op, f => if left { self.map_planned(a, bounds, |x| f(k, x)) } else { self.map_planned(a, bounds, |x| f(x, k)) })
            }
        }
    }

    /// A leaf's elements as bytes in place: one-byte offsets from zero.
    fn bytes_of(&self, v: &V) -> Option<&[u8]> {
        match self.int_col(v) { ColRef::Int(r) => r.as_bytes(), _ => None }
    }

    pub(crate) fn neg(&mut self, a: V) -> V {
        if self.is_float(&a) {
            let out: Vec<f64> = self.floats(&a).iter().map(|&x| canon(-x)).collect();
            self.release(a);
            return self.leaf(ColData::f64(out));
        }
        self.map_ints(a, i64::wrapping_neg)
    }

    pub(crate) fn to_float(&mut self, a: V) -> V {
        let out: Vec<f64> = self.ints(&a).iter().map(|&x| x as f64).collect();
        self.release(a);
        self.leaf(ColData::f64(out))
    }

    pub(crate) fn shift(&mut self, a: V, s: ShiftOp, n: u32) -> V {
        let f = move |x: i64| -> i64 {
            let w = x as u64;
            (match s {
                ShiftOp::ShlB64 => w.checked_shl(n).unwrap_or(0),
                ShiftOp::ShrB64 => w.checked_shr(n).unwrap_or(0),
                ShiftOp::RotlB64 => w.rotate_left(n),
                ShiftOp::RotrB64 => w.rotate_right(n),
            }) as i64
        };
        self.map_ints(a, f)
    }

    /// Rows compared with a constant: a mask of 0 and 1.
    pub(crate) fn cmp_k(&mut self, a: V, p: Pred, k: Scalar) -> V {
        let out: Vec<u8> = match k {
            // Offsets order as their integers, and are compared with the
            // constant's offset at their own width, so a narrow column compares in narrow lanes.
            Scalar::Int(k) => {
                let c = self.int_col(&a);
                with_int_slice!(c, |xs, v| with_pred!(p, t => cmp_offsets(xs, k as i128 - v(Default::default()) as i128, t)))
            }
            // The immediate is already in the order used for comparisons.
            Scalar::Float(k) => { let xs = self.floats(&a); with_pred!(p, t => xs.iter().map(|&x| t(key(x).cmp(&k)) as u8).collect()) }
        };
        self.release(a);
        self.leaf(ColData::mask(out))
    }

    /// Two values compared row by row, in structural order: a mask of 0 and 1.
    pub(crate) fn cmp(&mut self, a: V, b: V, p: Pred) -> V {
        // Two leaves: one loop over the pairs of elements.
        if matches!(self.hdrs[a.id()].kind, NodeKind::Leaf { .. }) && matches!(self.hdrs[b.id()].kind, NodeKind::Leaf { .. }) {
            let out: Vec<u8> = if self.is_float(&a) {
                let (x, y) = (self.floats(&a), self.floats(&b));
                with_pred!(p, t => x.iter().zip(y).map(|(&i, &j)| t(key(i).cmp(&key(j))) as u8).collect())
            } else {
                with_int_slice!(self.int_col(&a), |x, vx| with_int_slice!(self.int_col(&b), |y, vy|
                    with_pred!(p, t => x.iter().zip(y).map(|(&i, &j)| t(vx(i).cmp(&vy(j))) as u8).collect())))
            };
            self.release(a);
            self.release(b);
            return self.leaf(ColData::mask(out));
        }
        let rows = self.rows(&a);
        let at: Vec<usize> = (0..rows).collect();
        let signs = self.signs(a.id(), b.id(), &at, &at);
        self.release(a);
        self.release(b);
        self.leaf(ColData::mask(signs.into_iter().map(|s| p.test(s) as u8).collect()))
    }

    /// Per-row blend: row `i` is `then[i]` where `mask[i]` is set, else `other[i]`. Leaves blend
    /// element by element; other shapes gather from the two sources by the mask.
    pub(crate) fn select(&mut self, mask: V, then: V, other: V) -> V {
        // Two leaves at one storage (floats, or integers in one frame): a branch-free blend
        // written into whichever side is held only here, as a conditional move would.
        if matches!(self.hdrs[then.id()].kind, NodeKind::Leaf { .. }) && matches!(self.hdrs[other.id()].kind, NodeKind::Leaf { .. }) {
            if let Some(into_then) = self.blend_in_place(&mask, &then, &other) {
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
                } else {
                    // Each side at its own storage (a constant is made a block at a time, not filled
                    // first), the output at the width the two sides' bounds together need. Each
                    // choice is a select: with two storages, an `if` compiled to a branch on each
                    // mask byte.
                    let (ct, co) = (self.int_col(&then), self.int_col(&other));
                    let ((tl, th), (ol, oh)) = (ct.int_bounds(), co.int_bounds());
                    let n = m.len();
                    let mut w = IntWriter::new(tl.min(ol), th.max(oh), n);
                    let (mut tbuf, mut obuf, mut sel) = (block_buf(n), block_buf(n), block_buf(n));
                    for a in (0..n).step_by(BLOCK) {
                        let k = (n - a).min(BLOCK);
                        let (tb, ob) = (ct.block(a, &mut tbuf[..k]), co.block(a, &mut obuf[..k]));
                        for (((s, &b), &x), &y) in sel[..k].iter_mut().zip(&m[a..a + k]).zip(tb).zip(ob) { *s = select_unpredictable(b != 0, x, y); }
                        w.extend(&sel[..k]);
                    }
                    ColData::ints(w.finish())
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

    /// Blend `then` and `other` (two float leaves, or two integer leaves in one frame) by `mask`
    /// into one of them in place: into `then` if it can be written, else into `other`.
    /// `Some(true)` if into `then`, `Some(false)` if into `other`, `None` if neither can be written
    /// (or they share a column with each other or the mask, or are stored differently). Integers
    /// blend their offsets, and the written side's bounds take in the other's.
    fn blend_in_place(&mut self, mask: &V, then: &V, other: &V) -> Option<bool> {
        let (cm, ct, co) = (self.leaf_col(mask), self.leaf_col(then), self.leaf_col(other));
        for (dst, into_then) in [(then, true), (other, false)] {
            let (cd, cs) = if into_then { (ct, co) } else { (co, ct) };
            if cd == NONE || cs == NONE || cd == cs || cd == cm || self.writable(dst).is_none() { continue; }
            let same = match (self.col(cd), self.col(cs)) {
                (ColRef::F64(_), ColRef::F64(_)) => true,
                (ColRef::Int(x), ColRef::Int(y)) => x.same_frame(y),
                _ => false,
            };
            if !same { continue; }
            fn blend<T: Copy>(d: &mut [T], s: &[T], m: &[u8], into_then: bool) {
                for ((x, &y), &b) in d.iter_mut().zip(s).zip(m) { *x = if (b != 0) == into_then { *x } else { y }; }
            }
            // Lift the written column out of the arena, so the other side and the mask can be read.
            let mut slot = std::mem::replace(&mut self.cols[cd], Slot::Dead);
            {
                let d = slot_data_mut(&mut slot).expect("checked writable");
                let m = self.mask(mask);
                match (d.f64s_mut(), self.col(cs)) {
                    (Some(d), ColRef::F64(s)) => blend(d, s, &m, into_then),
                    _ => {
                        let ColRef::Int(s) = self.col(cs) else { unreachable!() };
                        let d: &mut Ints = d.ints_mut().expect("integers");
                        d.lo = d.lo.min(s.lo);
                        d.hi = d.hi.max(s.hi);
                        fn go<W: Off>(d: &mut Ints, s: crate::flat::col::IntRef, m: &[u8], into_then: bool) {
                            let dv: &mut Vec<W> = W::of_mut(&mut d.offs).expect("one frame");
                            blend(dv, s.offs_as::<W>().expect("one frame"), m, into_then);
                        }
                        crate::flat::col::by_width!(s.offs.width(), W => go::<W>(d, s, &m, into_then));
                    }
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
            NodeKind::Leaf { col, kind } if col == NONE => Some(if kind == Kind::F64 { ColRef::F64(&[]) } else { EMPTY_INTS }),
            NodeKind::Leaf { col, .. } => Some(self.col(col)),
            _ => None,
        }
    }

    /// The order of element pairs of leaves `a` and `b`, read at their own storage: each side's
    /// storage matched once (offsets widened per element), one element compare per pair, no widening copy. A row past a leaf's column (a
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

    /// The order of pairs of ranges `sa` and `sb` of leaves `a` and `b` (list rows, as element
    /// ranges), compared as slices up to their first difference and appended to
    /// `out`. The storages are matched once, and each pair is
    /// one slice comparison (floats by their keys; integers in one frame by their offsets, which
    /// order as the integers do; integers in different frames element by element
    /// through their readers). A missed row is an empty range.
    fn row_signs<const EQ: bool>(&self, a: usize, b: usize, sa: &[(usize, usize)], sb: &[(usize, usize)], out: &mut Vec<i8>) {
        match (self.leaf_ref(a).expect("a leaf"), self.leaf_ref(b).expect("a leaf")) {
            (ColRef::Int(x), ColRef::Int(y)) if x.same_frame(y) => with_offs!(x.offs, |xs| {
                let ys = y.offs_as().expect("one frame");
                by_spans(sa, sb, out, |(a0, a1), (b0, b1)| compare::<EQ, _>(&xs[a0..a1], &ys[b0..b1]))
            }),
            (ColRef::F64(x), ColRef::F64(y)) => by_spans(sa, sb, out, |(a0, a1), (b0, b1)| compare_iter::<EQ, _>(x[a0..a1].iter().copied().map(key), y[b0..b1].iter().copied().map(key))),
            (ca, cb) => with_ints!(ca, |x| with_ints!(cb, |y| by_spans(sa, sb, out, |(a0, a1), (b0, b1)| compare_iter::<EQ, _>((a0..a1).map(&x), (b0..b1).map(&y))))),
        }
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
    pub(crate) fn signs(&self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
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
            NodeKind::Opaque(_) => { assert_eq!(n, 0); Vec::new() }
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
        // Lists of leaves: each pair of rows compared as two slices. The row ends are read in a
        // pass of their own, so that the comparison is compiled for the elements' storages only,
        // not for each pairing of those with the ends' storages. (Matching the ends' storage at
        // each read instead slowed equality of short text more.) A block of pairs at a time, into
        // the same two buffers, so that the ranges stay in cache whatever the number of pairs.
        if self.leaf_ref(ea).is_some() && self.leaf_ref(eb).is_some() {
            const PAIRS: usize = 1024;
            let mut out = Vec::with_capacity(n);
            let (mut sa, mut sb) = (Vec::with_capacity(n.min(PAIRS)), Vec::with_capacity(n.min(PAIRS)));
            for (ia, ib) in ia.chunks(PAIRS).zip(ib.chunks(PAIRS)) {
                (sa.clear(), sb.clear());
                self.spans_into(a, ia, &mut sa);
                self.spans_into(b, ib, &mut sb);
                self.row_signs::<EQ>(ea, eb, &sa, &sb, &mut out);
            }
            return out;
        }
        let (sa, sb) = (self.spans_of(a, ia), self.spans_of(b, ib));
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

/// Pairs of element ranges compared by `f`, appended to `out`.
fn by_spans(sa: &[(usize, usize)], sb: &[(usize, usize)], out: &mut Vec<i8>, f: impl Fn((usize, usize), (usize, usize)) -> i8) {
    out.extend(sa.iter().zip(sb).map(|(&x, &y)| f(x, y)));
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

/// Each offset of `xs` against `d`, the constant's offset from the frame's base: the offsets of
/// a frame order as their integers, so a constant below the base is less than every
/// integer and one past the width's largest offset is greater than every one.
fn cmp_offsets<T: Off>(xs: &[T], d: i128, t: impl Fn(std::cmp::Ordering) -> bool) -> Vec<u8> {
    use std::cmp::Ordering::{Greater, Less};
    if d < 0 { return vec![t(Greater) as u8; xs.len()]; }
    if d > T::WIDTH.max() as i128 { return vec![t(Less) as u8; xs.len()]; }
    let k = T::new(d as u64);
    xs.iter().map(|&x| t(x.cmp(&k)) as u8).collect()
}
