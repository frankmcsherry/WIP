//! Family 4: kernels per list row. Folds, scans and splits walk the row ends and work on each
//! row's slice of a leaf; `range` and `iota` make one list row per input row.

use crate::flat::col::{canon, key, ColData, ColRef};
use crate::flat::col::with_int_slice;
use crate::flat::heap::{slot_mut, Ends, Heap, NodeKind, Slot, TagsIn, V};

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
    /// The shape rule of each op, read from the operand's headers (see `check_wise`).
    pub fn check_rows(&self, op: &RowsOp, x: &V) -> Result<(), crate::flat::heap::TypeError> {
        use crate::flat::heap::TypeError as E;
        let s = self.sh(x);
        let ok = |c: bool, who: &str, what: &str| if c { Ok(()) } else { E::expected(who, what, s) };
        match op {
            RowsOp::Reduce(_) | RowsOp::Scan(_) if s.elem().is_none() =>
                E::expected(if matches!(op, RowsOp::Reduce(_)) { "reduce" } else { "scan" }, "a list", s),
            RowsOp::Reduce(r) | RowsOp::Scan(r) => ok(
                s.elem().and_then(|e| e.leaf()).is_some_and(|k| k.is_int() || !matches!(r, Red::All | Red::Any)),
                "fold or scan", "a list of Int (or of Float, but for all and any)"),
            RowsOp::Split(_) | RowsOp::ParseInt => ok(s.elem().is_some_and(|e| e.is_int()), "text", "a list of Int bytes"),
            RowsOp::Range => ok(s.is_prod_of(2) && s.field(0).is_int() && s.field(1).is_int(), "range", "(Int, Int)"),
            RowsOp::Iota => ok(s.is_int(), "iota", "Int"),
        }
    }
}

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
    /// (as corgi does), 1 for `all` and 0 for `any`. `all` and `any` give a mask. The monoid is
    /// matched once, and each arm's loop is its own.
    pub fn reduce(&mut self, x: V, r: Red) -> V {
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            ColData::f64(match r {
                Red::Add => per_row(xs, &ends, |s| canon(s.iter().fold(0.0, |p, &q| p + q))),
                Red::Mul => per_row(xs, &ends, |s| canon(s.iter().fold(1.0, |p, &q| p * q))),
                Red::Min => per_row(xs, &ends, |s| s.iter().copied().min_by_key(|&q| key(q)).unwrap_or(0.0)),
                Red::Max => per_row(xs, &ends, |s| s.iter().copied().max_by_key(|&q| key(q)).unwrap_or(0.0)),
                Red::All | Red::Any => panic!("all/any of floats"),
            })
        } else {
            with_int_slice!(self.int_col(&e), |xs| match r {
                Red::Add => ColData::i64(per_row(xs, &ends, |s| s.iter().fold(0i64, |p, &q| p.wrapping_add(i64::from(q))))),
                Red::Mul => ColData::i64(per_row(xs, &ends, |s| s.iter().fold(1i64, |p, &q| p.wrapping_mul(i64::from(q))))),
                Red::Min => ColData::i64(per_row(xs, &ends, |s| s.iter().map(|&q| i64::from(q)).min().unwrap_or(0))),
                Red::Max => ColData::i64(per_row(xs, &ends, |s| s.iter().map(|&q| i64::from(q)).max().unwrap_or(0))),
                Red::All => ColData::u8(per_row(xs, &ends, |s| s.iter().all(|&q| i64::from(q) != 0) as u8)),
                Red::Any => ColData::u8(per_row(xs, &ends, |s| s.iter().any(|&q| i64::from(q) != 0) as u8)),
            })
        };
        self.release(e);
        self.release(x);
        self.leaf(out)
    }

    /// Each row's inclusive prefix fold, as a list with the same row ends. The monoid is matched
    /// once; `all` and `any` scan the elements as 0 and 1 by `min` and `max`.
    pub fn scan(&mut self, x: V, r: Red) -> V {
        if self.scan_in_place(&x, r) { return x; }
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        let out = if self.is_float(&e) {
            let xs = self.floats(&e);
            ColData::f64(match r {
                Red::Add => scan_rows(xs, &ends, 0.0, |p, q| canon(p + q)),
                Red::Mul => scan_rows(xs, &ends, 1.0, |p, q| canon(p * q)),
                Red::Min => scan_rows(xs, &ends, f64::from_bits(0x7fff_ffff_ffff_ffff), |p, q| if key(q) < key(p) { q } else { p }),
                Red::Max => scan_rows(xs, &ends, f64::from_bits(u64::MAX), |p, q| if key(q) > key(p) { q } else { p }),
                Red::All | Red::Any => panic!("all/any of floats"),
            })
        } else {
            let xs = self.ints(&e);
            match r {
                Red::Add => ColData::i64(scan_rows(&xs, &ends, 0, |p, q| p.wrapping_add(q))),
                Red::Mul => ColData::i64(scan_rows(&xs, &ends, 1, |p, q| p.wrapping_mul(q))),
                Red::Min => ColData::i64(scan_rows(&xs, &ends, i64::MAX, |p, q| p.min(q))),
                Red::Max => ColData::i64(scan_rows(&xs, &ends, i64::MIN, |p, q| p.max(q))),
                Red::All | Red::Any => {
                    let bits: Vec<u8> = xs.iter().map(|&q| (q != 0) as u8).collect();
                    ColData::u8(if r == Red::All { scan_rows(&bits, &ends, 1, |p, q| p.min(q)) } else { scan_rows(&bits, &ends, 0, |p, q| p.max(q)) })
                }
            }
        };
        self.release(e);
        let col = self.leaf(out);
        let out = self.list_like(x.0, col);
        self.release(x);
        out
    }

    /// [`Heap::scan`] written over the elements where it may be: a list held alone, whose elements
    /// are a leaf it alone holds, stored as `i64` or `f64` (a column held alone and not borrowed).
    /// `all` and `any`, which give bytes, are not. Whether it wrote.
    fn scan_in_place(&mut self, x: &V, r: Red) -> bool {
        if matches!(r, Red::All | Red::Any) || self.hdrs[x.0].refs != 1 { return false; }
        self.flat(x);
        let NodeKind::List { elems, .. } = self.hdrs[x.0].kind else { return false };
        let NodeKind::Leaf { col, .. } = self.hdrs[elems].kind else { return false };
        let float = self.is_float(&V(elems));
        let writable = if float { self.leaf_mut::<f64>(&V(elems)).is_some() } else { self.leaf_mut::<i64>(&V(elems)).is_some() };
        if !writable { return false; }
        // Lift the column's slot out, so the list's ends can be read while it is written.
        let mut slot = std::mem::replace(&mut self.cols[col], Slot::Dead);
        {
            let ends = self.ends(x.0);
            if float {
                let xs: &mut [f64] = slot_mut(&mut slot).expect("checked writable");
                match r {
                    Red::Add => scan_rows_in_place(xs, &ends, 0.0, |p, q| canon(p + q)),
                    Red::Mul => scan_rows_in_place(xs, &ends, 1.0, |p, q| canon(p * q)),
                    Red::Min => scan_rows_in_place(xs, &ends, f64::from_bits(0x7fff_ffff_ffff_ffff), |p, q| if key(q) < key(p) { q } else { p }),
                    Red::Max => scan_rows_in_place(xs, &ends, f64::from_bits(u64::MAX), |p, q| if key(q) > key(p) { q } else { p }),
                    Red::All | Red::Any => unreachable!(),
                }
            } else {
                let xs: &mut [i64] = slot_mut(&mut slot).expect("checked writable");
                match r {
                    Red::Add => scan_rows_in_place(xs, &ends, 0, |p, q| p.wrapping_add(q)),
                    Red::Mul => scan_rows_in_place(xs, &ends, 1, |p, q| p.wrapping_mul(q)),
                    Red::Min => scan_rows_in_place(xs, &ends, i64::MAX, |p, q| p.min(q)),
                    Red::Max => scan_rows_in_place(xs, &ends, i64::MIN, |p, q| p.max(q)),
                    Red::All | Red::Any => unreachable!(),
                }
            }
        }
        self.cols[col] = slot;
        true
    }

    /// Each row of bytes split at `d`, which is dropped: a list of pieces per row. Adjacent
    /// delimiters and delimiters at either end give empty pieces, and an empty row one empty piece.
    pub fn split(&mut self, x: V, d: u8) -> V {
        let e = self.elems_leaf(&x);
        let ends = self.ends(x.0);
        // One pass at the elements' storage: elements other than the delimiter copy straight
        // through, each delimiter and each row end closes a piece, each row end closes the row.
        let (elems, inner, outer) = match self.int_col(&e) {
            ColRef::U8(s) => { let (o, i, r) = split_rows(s, &ends, d); (ColData::u8(o), i, r) }
            ColRef::I64(s) => { let (o, i, r) = split_rows(s, &ends, d as i64); (ColData::i64(o), i, r) }
            c => { let v = c.map_ints(|x| x); let (o, i, r) = split_rows(&v, &ends, d as i64); (ColData::i64(o), i, r) }
        };
        self.release(e);
        self.release(x);
        let g = self.leaf(elems);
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
        // Both bounds read at their storage, with no widened copy.
        let (xs, ends) = with_int_slice!(self.int_col(&lo), |l| with_int_slice!(self.int_col(&hi), |h| {
            let (mut ends, mut xs) = (Vec::with_capacity(l.len()), Vec::new());
            for (&a, &b) in l.iter().zip(h) {
                let (a, b) = (i64::from(a), i64::from(b));
                if b > a { xs.extend(a..b); }
                ends.push(xs.len());
            }
            (xs, ends)
        }));
        self.release(lo);
        self.release(hi);
        let e = self.leaf(ColData::i64(xs));
        self.list_with(ends, e)
    }

    /// Per row the integers `0 .. n`: the counts read at their storage, with no column of zeros.
    pub fn iota(&mut self, x: V) -> V {
        let (xs, ends) = with_int_slice!(self.int_col(&x), |n| {
            let (mut ends, mut xs) = (Vec::with_capacity(n.len()), Vec::new());
            for &k in n {
                let k = i64::from(k);
                if k > 0 { xs.extend(0..k); }
                ends.push(xs.len());
            }
            (xs, ends)
        });
        self.release(x);
        let e = self.leaf(ColData::i64(xs));
        self.list_with(ends, e)
    }
}

/// `f` of each row's slice of `xs`.
fn per_row<T, U>(xs: &[T], ends: &Ends, f: impl Fn(&[T]) -> U) -> Vec<U> {
    let mut a = 0;
    ends.iter().map(|z| { let s = &xs[a..z]; a = z; f(s) }).collect()
}

/// [`scan_rows`] written over `xs` itself. The running value stays in a register: reading it
/// back from the element just written measured up to three times slower on long rows.
fn scan_rows_in_place<T: Copy>(xs: &mut [T], ends: &Ends, id: T, f: impl Fn(T, T) -> T) {
    let mut a = 0;
    for z in ends.iter() {
        let mut acc = id;
        for x in &mut xs[a..z] { acc = f(acc, *x); *x = acc; }
        a = z;
    }
}

/// Each row's inclusive prefix fold of `xs` by `f`, from `id` in every row, as corgi folds: for
/// floats `0.0 + x` is not always `x` (a negative zero, a NaN), so the identity is applied too.
fn scan_rows<T: Copy>(xs: &[T], ends: &Ends, id: T, f: impl Fn(T, T) -> T) -> Vec<T> {
    let mut out = Vec::with_capacity(xs.len());
    let mut a = 0;
    for z in ends.iter() {
        let mut acc = id;
        for &q in &xs[a..z] { acc = f(acc, q); out.push(acc); }
        a = z;
    }
    out
}

/// Split each row of `xs` at `d`: the elements kept, each piece's end in them, and each row's end
/// in the pieces.
fn split_rows<T: Copy + PartialEq>(xs: &[T], ends: &Ends, d: T) -> (Vec<T>, Vec<usize>, Vec<usize>) {
    // Without a branch on the data: each element is written to both, and each count advances
    // past it only where it belongs.
    let (mut out, mut pieces, mut rows) = (xs.to_vec(), vec![0usize; xs.len() + ends.rows()], Vec::with_capacity(ends.rows()));
    let (mut a, mut n, mut k) = (0, 0, 0);
    for z in ends.iter() {
        for &x in &xs[a..z] {
            let cut = x == d;
            pieces[k] = n;
            out[n] = x;
            k += cut as usize;
            n += !cut as usize;
        }
        pieces[k] = n;
        k += 1;
        rows.push(k);
        a = z;
    }
    out.truncate(n);
    pieces.truncate(k);
    (out, pieces, rows)
}
