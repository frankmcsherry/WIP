//! Family 3: element-wise kernels on leaves, and the structural comparison that `eq`, `lt` and
//! the order kernels share.
//!
//! One loop shape: read each operand as a typed slice (integers of any storage widen to `i64`
//! as they are read), apply the scalar function, write a new column, or the first operand's
//! column in place when it is an `i64` column held alone. A constant operand is the same loop
//! with one slice replaced by the value.

use crate::col::{ColData, ColRef, Kind};
use crate::heap::{Heap, NodeKind, NONE, V};
use std::borrow::Cow;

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

fn int_op(op: Bin) -> fn(i64, i64) -> i64 {
    match op {
        Bin::Add => i64::wrapping_add,
        Bin::Sub => i64::wrapping_sub,
        Bin::Mul => i64::wrapping_mul,
        Bin::Div => |a, b| if b == 0 { 0 } else { a.wrapping_div(b) },
        Bin::Rem => |a, b| if b == 0 { a } else { a.wrapping_rem(b) },
        Bin::Min => i64::min,
        Bin::Max => i64::max,
        Bin::And => |a, b| a & b,
        Bin::Or => |a, b| a | b,
        Bin::Xor => |a, b| a ^ b,
    }
}

fn float_op(op: Bin) -> fn(f64, f64) -> f64 {
    match op {
        Bin::Add => |a, b| a + b,
        Bin::Sub => |a, b| a - b,
        Bin::Mul => |a, b| a * b,
        Bin::Div => |a, b| a / b,
        // Min and max by the order corgi uses for floats (the total order of their keys).
        Bin::Min => |a, b| if key(a) <= key(b) { a } else { b },
        Bin::Max => |a, b| if key(a) >= key(b) { a } else { b },
        other => panic!("{other:?} on floats"),
    }
}

/// A float's order key: its bits, flipped so that unsigned order is the float's total order.
pub fn key(f: f64) -> u64 {
    let b = f.to_bits();
    if b >> 63 == 1 { !b } else { b ^ (1 << 63) }
}

impl<'a> Heap<'a> {
    /// A leaf's elements as `i64`: borrowed when stored as `i64`, widened when stored narrower.
    pub fn ints(&self, v: &V) -> Cow<'_, [i64]> {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => Cow::Borrowed(&[]),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                ColRef::I64(s) => Cow::Borrowed(s),
                ColRef::U8(s) => Cow::Owned(s.iter().map(|&x| x as i64).collect()),
                ColRef::F64(_) => panic!("integers expected, found floats"),
            },
            k => panic!("integers expected, found {k:?}"),
        }
    }

    pub fn floats(&self, v: &V) -> &[f64] {
        match self.hdrs[v.id()].kind {
            NodeKind::Leaf { col, .. } if col == NONE => &[],
            NodeKind::Leaf { col, .. } => self.col(col).get(),
            k => panic!("floats expected, found {k:?}"),
        }
    }

    pub fn is_float(&self, v: &V) -> bool {
        matches!(self.hdrs[v.id()].kind, NodeKind::Leaf { kind: Kind::F64, .. })
    }

    fn is_i64(&self, v: &V) -> bool {
        matches!(self.hdrs[v.id()].kind, NodeKind::Leaf { kind: Kind::I64, .. })
    }

    /// `op` element by element over two leaves of one length.
    pub fn bin(&mut self, a: V, b: V, op: Bin) -> V {
        if self.is_float(&a) {
            let f = float_op(op);
            let out: Vec<f64> = self.floats(&a).iter().zip(self.floats(&b)).map(|(&x, &y)| f(x, y)).collect();
            self.release(a);
            self.release(b);
            return self.leaf(ColData::f64(out));
        }
        let f = int_op(op);
        if self.is_i64(&a) && self.is_i64(&b) { return self.zip_i64(a, b, f); }
        let out: Vec<i64> = self.ints(&a).iter().zip(self.ints(&b).iter()).map(|(&x, &y)| f(x, y)).collect();
        self.release(a);
        self.release(b);
        self.leaf(ColData::i64(out))
    }

    /// `op` with a constant: `x op k`, or `k op x` when `left`.
    pub fn bin_k(&mut self, a: V, op: Bin, k: Num, left: bool) -> V {
        match k {
            Num::F(k) => {
                let f = float_op(op);
                let out: Vec<f64> = self.floats(&a).iter().map(|&x| if left { f(k, x) } else { f(x, k) }).collect();
                self.release(a);
                self.leaf(ColData::f64(out))
            }
            Num::I(k) => {
                let f = int_op(op);
                if self.is_i64(&a) {
                    return if left { self.map_i64(a, |x| f(k, x)) } else { self.map_i64(a, |x| f(x, k)) };
                }
                let out: Vec<i64> = self.ints(&a).iter().map(|&x| if left { f(k, x) } else { f(x, k) }).collect();
                self.release(a);
                self.leaf(ColData::i64(out))
            }
        }
    }

    pub fn neg(&mut self, a: V) -> V {
        if self.is_float(&a) {
            let out: Vec<f64> = self.floats(&a).iter().map(|&x| -x).collect();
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
            Num::I(k) => self.ints(&a).iter().map(|&x| p.test(x.cmp(&k) as i8) as u8).collect(),
            Num::F(k) => self.floats(&a).iter().map(|&x| p.test(key(x).cmp(&key(k)) as i8) as u8).collect(),
        };
        self.release(a);
        self.leaf(ColData::u8(out))
    }

    /// Two values compared row by row, in structural order: a mask of 0 and 1.
    pub fn cmp(&mut self, a: V, b: V, p: Pred) -> V {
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
        let m: Vec<bool> = self.ints(&mask).iter().map(|&x| x != 0).collect();
        self.release(mask);
        if matches!(self.hdrs[then.id()].kind, NodeKind::Leaf { .. }) {
            let out = if self.is_float(&then) {
                let (t, o) = (self.floats(&then), self.floats(&other));
                ColData::f64(m.iter().enumerate().map(|(i, &b)| if b { t[i] } else { o[i] }).collect())
            } else {
                let (t, o) = (self.ints(&then), self.ints(&other));
                ColData::i64(m.iter().enumerate().map(|(i, &b)| if b { t[i] } else { o[i] }).collect())
            };
            self.release(then);
            self.release(other);
            return self.leaf(out);
        }
        let tags: Vec<usize> = m.iter().map(|&b| if b { 0 } else { 1 }).collect();
        let rows: Vec<usize> = (0..m.len()).collect();
        let out = self.gather_copy(&[&then, &other], &tags, &rows);
        self.release(then);
        self.release(other);
        out
    }

    /// The structural order of row pairs: for each `k`, the sign of comparing row `ia[k]` of node
    /// `a` with row `ib[k]` of node `b` (`-1`, `0`, `1`). Leaves compare by value (floats by their
    /// keys); products field by field; lists element by element, then by length; sums by tag,
    /// then by payload. One pass per level of the shape, over all pairs at once.
    pub fn signs(&mut self, a: usize, b: usize, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        self.flat_node(a);
        self.flat_node(b);
        let n = ia.len();
        match self.hdrs[a].kind {
            NodeKind::Leaf { kind, .. } => {
                let (va, vb) = (V(a), V(b));
                let out = if kind == Kind::F64 {
                    let (x, y) = (self.floats(&va), self.floats(&vb));
                    ia.iter().zip(ib).map(|(&i, &j)| key(x[i]).cmp(&key(y[j])) as i8).collect()
                } else {
                    let (x, y) = (self.ints(&va), self.ints(&vb));
                    ia.iter().zip(ib).map(|(&i, &j)| x[i].cmp(&y[j]) as i8).collect()
                };
                out
            }
            NodeKind::Prod { start: sa, n: k } => {
                let NodeKind::Prod { start: sb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
                let mut out = vec![0i8; n];
                for f in 0..k {
                    // Only the pairs still tied need the next field.
                    let tied: Vec<usize> = (0..n).filter(|&i| out[i] == 0).collect();
                    if tied.is_empty() { break; }
                    let (ta, tb): (Vec<usize>, Vec<usize>) = tied.iter().map(|&i| (ia[i], ib[i])).unzip();
                    let s = self.signs(self.kids[sa + f], self.kids[sb + f], &ta, &tb);
                    for (&i, s) in tied.iter().zip(s) { out[i] = s; }
                }
                out
            }
            NodeKind::List { elems: ea, .. } => {
                let NodeKind::List { elems: eb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
                let spans: Vec<((usize, usize), (usize, usize))> = ia.iter().zip(ib).map(|(&i, &j)| (self.span(a, i), self.span(b, j))).collect();
                // Element pairs up to the shorter row, with the pair each belongs to.
                let (mut owner, mut pa, mut pb) = (Vec::new(), Vec::new(), Vec::new());
                for (k, &((a0, a1), (b0, b1))) in spans.iter().enumerate() {
                    let m = (a1 - a0).min(b1 - b0);
                    owner.extend(std::iter::repeat_n(k, m));
                    pa.extend(a0..a0 + m);
                    pb.extend(b0..b0 + m);
                }
                let s = if owner.is_empty() { Vec::new() } else { self.signs(ea, eb, &pa, &pb) };
                let mut out = vec![0i8; n];
                let mut decided = vec![false; n];
                for (&k, s) in owner.iter().zip(s) {
                    if !decided[k] && s != 0 { out[k] = s; decided[k] = true; }
                }
                for (k, &((a0, a1), (b0, b1))) in spans.iter().enumerate() {
                    if !decided[k] { out[k] = (a1 - a0).cmp(&(b1 - b0)) as i8; }
                }
                out
            }
            NodeKind::Sum { start: sa, n: lanes, .. } => {
                let NodeKind::Sum { start: sb, .. } = self.hdrs[b].kind else { panic!("compare: shape mismatch") };
                let ta: Vec<(usize, usize)> = ia.iter().map(|&i| self.lane_at(a, i)).collect();
                let tb: Vec<(usize, usize)> = ib.iter().map(|&j| self.lane_at(b, j)).collect();
                let mut out: Vec<i8> = ta.iter().zip(&tb).map(|(x, y)| x.0.cmp(&y.0) as i8).collect();
                for l in 0..lanes {
                    let same: Vec<usize> = (0..n).filter(|&k| out[k] == 0 && ta[k].0 == l).collect();
                    if same.is_empty() { continue; }
                    let (pa, pb): (Vec<usize>, Vec<usize>) = same.iter().map(|&k| (ta[k].1, tb[k].1)).unzip();
                    let s = self.signs(self.kids[sa + l], self.kids[sb + l], &pa, &pb);
                    for (&k, s) in same.iter().zip(s) { out[k] = s; }
                }
                out
            }
            NodeKind::Select { .. } => unreachable!("resolved above"),
        }
    }
}
