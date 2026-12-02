//! A census of a host's resident integer columns, by role: what they take as stored, and what
//! they would take narrowed to the least signed width that holds their values (CBQN's rule) or,
//! where every value is `a + b * i`, as an affine column (no buffer). For DDIR, whose chunks hold
//! keys and values as corgi values and times and diffs as integer lanes beside them. Byte and float
//! leaves count as stored.
//!
//! A host reports each column when it is made ([`tally_value`], [`tally_ints`]) and adds the
//! tallies to the live total ([`add`]), and subtracts them when it is dropped ([`remove`]). With
//! `FLAT_CENSUS=<file>`, the table is written there: the live totals at their peak, and the total
//! ever made.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// What a column is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    /// Integer leaves of keys and values.
    Ints,
    /// Byte leaves (text) of keys and values.
    Bytes,
    Floats,
    /// List row ends in keys and values.
    Ends,
    /// Sum tags and lane offsets in keys and values.
    Tags,
    /// The row numbers of a reference into a shared list (corgi's `Ref`, a route).
    Positions,
    /// Time coordinate `j`.
    Time(usize),
    Diff,
}

/// Columns and their bytes, three ways.
#[derive(Clone, Copy, Debug, Default)]
pub struct Tally {
    pub cols: u64,
    pub elems: u64,
    /// Bytes as stored.
    pub stored: u64,
    /// Bytes at the least signed width that holds the values (non-integer columns as stored).
    pub narrow: u64,
    /// As `narrow`, with affine columns at zero.
    pub affine: u64,
    /// Columns that are affine, and of those, constant.
    pub affine_cols: u64,
    pub const_cols: u64,
}

impl Tally {
    fn add(&mut self, o: &Tally) {
        self.cols += o.cols; self.elems += o.elems; self.stored += o.stored; self.narrow += o.narrow;
        self.affine += o.affine; self.affine_cols += o.affine_cols; self.const_cols += o.const_cols;
    }
    fn sub(&mut self, o: &Tally) {
        self.cols -= o.cols; self.elems -= o.elems; self.stored -= o.stored; self.narrow -= o.narrow;
        self.affine -= o.affine; self.affine_cols -= o.affine_cols; self.const_cols -= o.const_cols;
    }
}

/// One integer column, stored at `width` bytes per element.
pub fn tally_ints(xs: &[i64], width: u64) -> Tally {
    let n = xs.len() as u64;
    let (lo, hi) = xs.iter().fold((0i64, 0i64), |(a, b), &x| (a.min(x), b.max(x)));
    let w = if lo >= i8::MIN as i64 && hi <= i8::MAX as i64 { 1 }
        else if lo >= i16::MIN as i64 && hi <= i16::MAX as i64 { 2 }
        else if lo >= i32::MIN as i64 && hi <= i32::MAX as i64 { 4 } else { 8 };
    let step = if xs.len() > 1 { xs[1].wrapping_sub(xs[0]) } else { 0 };
    let affine = xs.iter().enumerate().all(|(i, &x)| x == xs[0].wrapping_add(step.wrapping_mul(i as i64)));
    let constant = affine && step == 0;
    Tally {
        cols: 1, elems: n, stored: n * width, narrow: n * w, affine: if affine { 0 } else { n * w },
        affine_cols: affine as u64, const_cols: constant as u64,
    }
}

/// The columns of a corgi value, as corgi holds them. A `Ref`'s arena is counted with it, so an
/// arena two chunks share is counted twice.
pub fn tally_value(v: &corgi::Value, out: &mut Vec<(Role, Tally)>) {
    use corgi::{Bounds, Tags};
    use std::borrow::Cow;
    use corgi::Value;
    let usizes = |v: &[usize]| v.iter().map(|&x| x as i64).collect::<Vec<_>>();
    let flat = |n: usize, w: u64| Tally { cols: 1, elems: n as u64, stored: n as u64 * w, narrow: n as u64 * w, affine: n as u64 * w, ..Default::default() };
    match v {
        // Integers read back borrowed when stored as `i64`, copied when stored as bytes.
        Value::Prim(_) => match v.as_i64("census") {
            Ok(Cow::Borrowed(x)) => out.push((Role::Ints, tally_ints(x, 8))),
            Ok(Cow::Owned(x)) => out.push((Role::Bytes, flat(x.len(), 1))),
            Err(_) => out.push((Role::Floats, flat(v.len(), 8))),
        },
        Value::Unit(_) => {}
        Value::Prod(fs) => for f in fs { tally_value(f, out) },
        Value::List(b, xs) => {
            match b {
                Bounds::Offsets(e) => out.push((Role::Ends, tally_ints(&usizes(e), 8))),
                Bounds::Stride(..) => out.push((Role::Ends, Tally { cols: 1, affine_cols: 1, ..Default::default() })),
            }
            tally_value(xs, out);
        }
        Value::Sum(t, lanes) => {
            if let Tags::Column(_, offs) = t {
                // Tags are a byte leaf.
                let tv: Vec<i64> = (0..offs.len()).map(|i| t.tag_at(i) as i64).collect();
                out.push((Role::Tags, tally_ints(&tv, 1)));
                out.push((Role::Tags, tally_ints(&usizes(offs), 8)));
            }
            for l in lanes { tally_value(l, out) }
        }
        Value::Ref(arena, rows) => {
            out.push((Role::Positions, tally_ints(&usizes(rows), 8)));
            tally_value(arena, out);
        }
    }
}

#[derive(Default)]
struct State {
    live: BTreeMap<Role, Tally>,
    made: BTreeMap<Role, Tally>,
    peak: u64,
    at_peak: BTreeMap<Role, Tally>,
    flushed: Option<Instant>,
}

fn state() -> &'static Mutex<State> {
    static S: OnceLock<Mutex<State>> = OnceLock::new();
    S.get_or_init(Default::default)
}

/// Whether the census is on (`FLAT_CENSUS` is set).
pub fn on() -> bool {
    static P: OnceLock<Option<String>> = OnceLock::new();
    P.get_or_init(|| std::env::var("FLAT_CENSUS").ok()).is_some()
}

/// Columns made and now resident.
pub fn add(ts: &[(Role, Tally)]) {
    let mut st = state().lock().unwrap();
    for (r, t) in ts { st.live.entry(*r).or_default().add(t); st.made.entry(*r).or_default().add(t); }
    let held: u64 = st.live.values().map(|t| t.stored).sum();
    if held > st.peak { st.peak = held; st.at_peak = st.live.clone(); }
    if st.flushed.is_none_or(|t| t.elapsed() > Duration::from_secs(2)) { st.flushed = Some(Instant::now()); write(&st); }
}

/// Columns dropped.
pub fn remove(ts: &[(Role, Tally)]) {
    let mut st = state().lock().unwrap();
    for (r, t) in ts { st.live.entry(*r).or_default().sub(t); }
}

pub fn flush() { if on() { write(&state().lock().unwrap()); } }

fn write(st: &State) {
    let Ok(p) = std::env::var("FLAT_CENSUS") else { return };
    let mb = |b: u64| b as f64 / 1e6;
    let table = |m: &BTreeMap<Role, Tally>| {
        let mut s = String::from("| role | columns | elements | stored MB | narrow MB | narrow + affine MB | affine columns | constant columns |\n|---|---:|---:|---:|---:|---:|---:|---:|\n");
        let mut tot = Tally::default();
        for (r, t) in m {
            s += &format!("| {r:?} | {} | {} | {:.1} | {:.1} | {:.1} | {} | {} |\n", t.cols, t.elems, mb(t.stored), mb(t.narrow), mb(t.affine), t.affine_cols, t.const_cols);
            tot.add(t);
        }
        s += &format!("| total | {} | {} | {:.1} | {:.1} | {:.1} | {} | {} |\n", tot.cols, tot.elems, mb(tot.stored), mb(tot.narrow), mb(tot.affine), tot.affine_cols, tot.const_cols);
        s
    };
    let s = format!("## Resident at the peak\n\n{}\n## Ever made\n\n{}", table(&st.at_peak), table(&st.made));
    let _ = std::fs::write(p, s);
}
