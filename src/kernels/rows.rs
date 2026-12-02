//! Family 4: kernels per list row. Folds, scans and splits walk the row ends and work on each
//! row's slice of a leaf; `range` and `iota` make one list row per input row.

use crate::col::{key, ColData};
use crate::heap::{Heap, TagsIn, V};

/// The family's ops, as programs name them.
#[derive(Clone, Debug)]
pub enum RowsOp {
    Reduce(Red),
    Scan(Red),
    /// Split each row of bytes at a delimiter.
    Split(u8),
    /// Each row of bytes as a decimal: `{Int | ()}`.
    ParseInt,
    Range,
    Iota,
}

/// A monoid for per-row folds and scans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Red { Add, Mul, Min, Max, All, Any }

impl<'a> Heap<'a> {
    /// Apply one of the family's ops.
    pub fn apply_rows(&mut self, op: &RowsOp, x: V) -> V {
        match op {
            RowsOp::Reduce(r) => self.reduce(x, *r),
            RowsOp::Scan(r) => self.scan(x, *r),
            RowsOp::Split(d) => self.split(x, *d),
            RowsOp::ParseInt => self.parse_int(x),
            RowsOp::Range => self.range(x),
            RowsOp::Iota => self.iota(x),
        }
    }

    /// A handle to the list's elements, a leaf. The list is resolved, so its row ends can be read.
    fn elems_leaf(&mut self, x: &V) -> V {
        let e = self.elems_of(x.0);
        self.handle(e)
    }

    /// Each row's fold. An empty row gives 0 for `add`, 1 for `mul`, 0 for `min` and `max`
    /// (as corgi does), 1 for `all` and 0 for `any`. `all` and `any` give a mask.
    pub fn reduce(&mut self, x: V, r: Red) -> V {
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            let mut a = 0;
            let v: Vec<f64> = ends.iter().map(|z| {
                let s = &xs[a..z];
                a = z;
                match r {
                    Red::Add => s.iter().fold(0.0, |p, &q| p + q),
                    Red::Mul => s.iter().fold(1.0, |p, &q| p * q),
                    Red::Min => s.iter().copied().min_by_key(|&q| key(q)).unwrap_or(0.0),
                    Red::Max => s.iter().copied().max_by_key(|&q| key(q)).unwrap_or(0.0),
                    Red::All | Red::Any => panic!("all/any of floats"),
                }
            }).collect();
            ColData::f64(v)
        } else {
            let xs = self.ints(&e);
            let mut a = 0;
            match r {
                Red::All | Red::Any => ColData::u8(ends.iter().map(|z| {
                    let s = &xs[a..z];
                    a = z;
                    (if r == Red::All { s.iter().all(|&q| q != 0) } else { s.iter().any(|&q| q != 0) }) as u8
                }).collect()),
                _ => ColData::i64(ends.iter().map(|z| {
                    let s = &xs[a..z];
                    a = z;
                    match r {
                        Red::Add => s.iter().fold(0i64, |p, &q| p.wrapping_add(q)),
                        Red::Mul => s.iter().fold(1i64, |p, &q| p.wrapping_mul(q)),
                        Red::Min => s.iter().copied().min().unwrap_or(0),
                        Red::Max => s.iter().copied().max().unwrap_or(0),
                        _ => unreachable!(),
                    }
                }).collect()),
            }
        };
        self.release(e);
        self.release(x);
        self.leaf(out)
    }

    /// Each row's inclusive prefix fold, as a list with the same row ends.
    pub fn scan(&mut self, x: V, r: Red) -> V {
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            let mut v = Vec::with_capacity(xs.len());
            let mut a = 0;
            for z in ends.iter() {
                let mut acc: Option<f64> = None;
                for &q in &xs[a..z] {
                    let n = match (acc, r) {
                        (None, _) => q,
                        (Some(p), Red::Add) => p + q,
                        (Some(p), Red::Mul) => p * q,
                        (Some(p), Red::Min) => if key(q) < key(p) { q } else { p },
                        (Some(p), Red::Max) => if key(q) > key(p) { q } else { p },
                        _ => panic!("all/any of floats"),
                    };
                    acc = Some(n);
                    v.push(n);
                }
                a = z;
            }
            ColData::f64(v)
        } else {
            let xs = self.ints(&e);
            let mut v = Vec::with_capacity(xs.len());
            let mut a = 0;
            for z in ends.iter() {
                let mut acc: Option<i64> = None;
                for &q in &xs[a..z] {
                    let n = match (acc, r) {
                        (None, Red::All | Red::Any) => (q != 0) as i64,
                        (None, _) => q,
                        (Some(p), Red::Add) => p.wrapping_add(q),
                        (Some(p), Red::Mul) => p.wrapping_mul(q),
                        (Some(p), Red::Min) => p.min(q),
                        (Some(p), Red::Max) => p.max(q),
                        (Some(p), Red::All) => (p != 0 && q != 0) as i64,
                        (Some(p), Red::Any) => (p != 0 || q != 0) as i64,
                    };
                    acc = Some(n);
                    v.push(n);
                }
                a = z;
            }
            if matches!(r, Red::All | Red::Any) { ColData::u8(v.into_iter().map(|b| b as u8).collect()) } else { ColData::i64(v) }
        };
        self.release(e);
        let col = self.leaf(out);
        let out = self.list_like(x.0, col);
        self.release(x);
        out
    }

    /// Each row of bytes split at `d`, which is dropped: a list of pieces per row. Adjacent
    /// delimiters and delimiters at either end give empty pieces, and an empty row one empty piece.
    pub fn split(&mut self, x: V, d: u8) -> V {
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        let xs = self.ints(&e);
        let (mut keep, mut inner, mut outer) = (Vec::new(), Vec::new(), Vec::with_capacity(ends.rows()));
        let mut a = 0;
        for z in ends.iter() {
            for (i, &x) in xs.iter().enumerate().take(z).skip(a) {
                if x == d as i64 { inner.push(keep.len()); } else { keep.push(i); }
            }
            inner.push(keep.len());
            outer.push(inner.len());
            a = z;
        }
        self.release(x);
        let g = self.gather(&[&e], &vec![0; keep.len()], &keep);
        self.release(e);
        let inner = self.list_with(inner, g);
        self.list_with(outer, inner)
    }

    /// Each row of bytes read as a non-negative decimal: lane 0 holds the value, lane 1 (unit) the
    /// rows that are empty, hold a non-digit, or overflow. While every row parses the tags are
    /// one constant.
    pub fn parse_int(&mut self, x: V) -> V {
        let e = self.elems_leaf(&x);
        let (mut tags, mut oks, mut offs) = (Vec::new(), Vec::new(), Vec::new());
        let mut errs = 0;
        {
            let (xs, ends) = (self.ints(&e), self.ends(x.0));
            let mut a = 0;
            for z in ends.iter() {
                let mut acc = Some(0i64);
                for &d in &xs[a..z] {
                    acc = acc.filter(|_| (b'0' as i64..=b'9' as i64).contains(&d)).and_then(|v| v.checked_mul(10)?.checked_add(d - b'0' as i64));
                }
                match acc.filter(|_| z > a) {
                    Some(v) => { tags.push(0u8); offs.push(oks.len() as i64); oks.push(v); }
                    None => { tags.push(1); offs.push(errs); errs += 1; }
                }
                a = z;
            }
        }
        let rows = tags.len();
        self.release(e);
        self.release(x);
        let ok = self.leaf(ColData::i64(oks));
        let err = self.unit(errs as usize);
        let t = if errs == 0 && rows > 0 { TagsIn::Const { tag: 0, rows } } else { TagsIn::Column { tags, offs } };
        self.sum(t, [ok, err])
    }

    /// Per row the integers `lo .. hi`, empty when `lo >= hi`.
    pub fn range(&mut self, x: V) -> V {
        let (lo, hi) = self.unpair(x);
        let (l, h) = (self.ints(&lo).into_owned(), self.ints(&hi).into_owned());
        self.release(lo);
        self.release(hi);
        let (mut ends, mut xs) = (Vec::with_capacity(l.len()), Vec::new());
        for (&a, &b) in l.iter().zip(&h) {
            if b > a { xs.extend(a..b); }
            ends.push(xs.len());
        }
        let e = self.leaf(ColData::i64(xs));
        self.list_with(ends, e)
    }

    /// Per row the integers `0 .. n`.
    pub fn iota(&mut self, x: V) -> V {
        let rows = self.rows(&x);
        let zeros = self.leaf(ColData::i64(vec![0; rows]));
        let p = self.prod([zeros, x]);
        self.range(p)
    }
}
