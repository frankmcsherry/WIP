//! Family 4: kernels over each list row of a leaf. One shape: walk the row ends, and for each
//! row apply a scalar fold to the slice of elements in hand.

use crate::col::ColData;
use crate::heap::{Heap, V};
use crate::kernels::wise::key;

/// A monoid for per-row folds and scans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Red { Add, Mul, Min, Max, All, Any }

impl<'a> Heap<'a> {
    /// The list's row ends and its elements as a leaf handle.
    fn rows_and_leaf(&mut self, x: &V) -> (Vec<usize>, V) {
        let ends = self.ends_of(x.0);
        let e = self.elems_of(x.0);
        self.hdrs[e].refs += 1;
        (ends, V(e))
    }

    /// Each row's fold. An empty row gives 0 for `add`, 1 for `mul`, 0 for `min` and `max`
    /// (as corgi does), 1 for `all` and 0 for `any`. `all` and `any` give a mask.
    pub fn reduce(&mut self, x: V, r: Red) -> V {
        let (ends, e) = self.rows_and_leaf(&x);
        self.release(x);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            let mut a = 0;
            let v: Vec<f64> = ends.iter().map(|&z| {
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
                Red::All | Red::Any => ColData::u8(ends.iter().map(|&z| {
                    let s = &xs[a..z];
                    a = z;
                    (if r == Red::All { s.iter().all(|&q| q != 0) } else { s.iter().any(|&q| q != 0) }) as u8
                }).collect()),
                _ => ColData::i64(ends.iter().map(|&z| {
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
        self.leaf(out)
    }

    /// Each row's inclusive prefix fold, as a list with the same row ends.
    pub fn scan(&mut self, x: V, r: Red) -> V {
        let (ends, e) = self.rows_and_leaf(&x);
        self.release(x);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            let mut v = Vec::with_capacity(xs.len());
            let mut a = 0;
            for &z in &ends {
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
            for &z in &ends {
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
        self.list_with(ends, col)
    }

    /// Each row of bytes split at `d`, which is dropped: a list of pieces per row. Adjacent
    /// delimiters and delimiters at either end give empty pieces, and an empty row one empty piece.
    pub fn split(&mut self, x: V, d: u8) -> V {
        let (ends, e) = self.rows_and_leaf(&x);
        self.release(x);
        let xs = self.ints(&e).into_owned();
        let (mut keep, mut inner, mut outer) = (Vec::new(), Vec::new(), Vec::with_capacity(ends.len()));
        let mut a = 0;
        for &z in &ends {
            for i in a..z {
                if xs[i] == d as i64 { inner.push(keep.len()); } else { keep.push(i); }
            }
            inner.push(keep.len());
            outer.push(inner.len());
            a = z;
        }
        let g = self.gather(&[&e], &vec![0; keep.len()], &keep);
        self.release(e);
        let inner = self.list_with(inner, g);
        self.list_with(outer, inner)
    }
}
