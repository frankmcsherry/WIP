//! Corgi and the flat engine against plain Rust on the natural row type.
//!
//! Each case builds rows as Rust values (`i64`, tuples, `Vec<u8>` text, `Vec<i64>`, an enum), runs
//! the obvious standard-library code on them, and runs corgi and flat on the same rows as columns.
//! Rust's derived `Ord` is the lexicographic structural order both engines use, so the Rust answer
//! is also the reference answer.
//!
//! The target: neither engine more than 2x the Rust time in any cell. Cells over 2x are marked.
//!
//! A second table gives the fixed cost of one call, which per-row figures hide: whole programs at
//! 1 and 64 rows on both engines, and a new arena borrowing a value held outside it, as a host
//! that calls once per batch pays.
//!
//! `rustbench [LOG2_ROWS [FILTER]]` (default 18); best of five; ns per row. A FILTER of `calls`
//! runs only the second table.

use corgi::Value;
use corgi::flat::bridge::{plain, to_flat};
use corgi::flat::heap::{Ends, Heap};
use std::hash::{Hash, Hasher};
use std::time::Instant;

// ---- rows as Rust values, and as columns ----------------------------------------------------

/// Bytes of text, ordered as a list of byte-sized integers.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Text(Vec<u8>);

/// A two-variant sum, ordered by variant then payload.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum Either<A, B> { L(A), R(B) }

trait Row: Clone + Ord + Hash {
    /// The rows as one corgi column.
    fn column(rows: &[Self]) -> Value;
}
impl Row for i64 {
    fn column(rows: &[Self]) -> Value { Value::i64(rows.to_vec()) }
}
impl Row for Text {
    fn column(rows: &[Self]) -> Value {
        let (mut ends, mut bytes) = (Vec::with_capacity(rows.len()), Vec::new());
        for r in rows { bytes.extend_from_slice(&r.0); ends.push(bytes.len()); }
        Value::List(ends.into(), Box::new(Value::u8(bytes)))
    }
}
impl Row for Vec<i64> {
    fn column(rows: &[Self]) -> Value {
        let (mut ends, mut xs) = (Vec::with_capacity(rows.len()), Vec::new());
        for r in rows { xs.extend_from_slice(r); ends.push(xs.len()); }
        Value::List(ends.into(), Box::new(Value::i64(xs)))
    }
}
impl<A: Row, B: Row> Row for (A, B) {
    fn column(rows: &[Self]) -> Value {
        let a: Vec<A> = rows.iter().map(|r| r.0.clone()).collect();
        let b: Vec<B> = rows.iter().map(|r| r.1.clone()).collect();
        Value::Prod(vec![A::column(&a), B::column(&b)])
    }
}
impl<A: Row, B: Row, C: Row> Row for (A, B, C) {
    fn column(rows: &[Self]) -> Value {
        let a: Vec<A> = rows.iter().map(|r| r.0.clone()).collect();
        let b: Vec<B> = rows.iter().map(|r| r.1.clone()).collect();
        let c: Vec<C> = rows.iter().map(|r| r.2.clone()).collect();
        Value::Prod(vec![A::column(&a), B::column(&b), C::column(&c)])
    }
}
impl<A: Row, B: Row> Row for Either<A, B> {
    fn column(rows: &[Self]) -> Value {
        let (mut tags, mut l, mut r) = (Vec::with_capacity(rows.len()), Vec::new(), Vec::new());
        for x in rows {
            match x { Either::L(a) => { tags.push(0); l.push(a.clone()) } Either::R(b) => { tags.push(1); r.push(b.clone()) } }
        }
        Value::sum(tags, vec![A::column(&l), B::column(&r)])
    }
}

// ---- data -----------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn below(&mut self, n: u64) -> u64 { self.next() % n.max(1) }
}

/// How a column's values are drawn.
#[derive(Clone, Copy)]
struct Draw {
    /// Distinct values to draw from (rows repeat when fewer than the row count).
    distinct: u64,
    /// Text and list lengths: `lo..=hi` elements.
    len: (u64, u64),
    /// Leading elements every text or list shares.
    shared: u64,
}

fn int(r: &mut Rng, d: Draw) -> i64 { r.below(d.distinct) as i64 }
/// Text from a dictionary of `distinct` words, so repeats are equal rows.
fn dict(r: &mut Rng, d: Draw) -> Vec<Vec<u8>> {
    (0..d.distinct.min(1 << 22)).map(|_| {
        let n = d.len.0 + r.below(d.len.1 - d.len.0 + 1);
        (0..n).map(|p| if p < d.shared { b'a' } else { b'a' + r.below(26) as u8 }).collect()
    }).collect()
}
fn pick<'a>(r: &mut Rng, words: &'a [Vec<u8>]) -> &'a [u8] { &words[r.below(words.len() as u64) as usize] }

// ---- the reference hash: FxHash over Rust's `Hash` of the row ---------------------------------

#[derive(Default)]
struct Fx(u64);
impl Hasher for Fx {
    fn write(&mut self, bytes: &[u8]) {
        let mut c = bytes.chunks_exact(8);
        for w in &mut c { self.add(u64::from_le_bytes(w.try_into().unwrap())); }
        for &b in c.remainder() { self.add(b as u64); }
    }
    fn write_u64(&mut self, x: u64) { self.add(x) }
    fn write_usize(&mut self, x: usize) { self.add(x as u64) }
    fn finish(&self) -> u64 { self.0 }
}
impl Fx { fn add(&mut self, x: u64) { self.0 = (self.0.rotate_left(5) ^ x).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95); } }

// ---- reporting ------------------------------------------------------------------------------

fn time<T>(mut f: impl FnMut() -> T) -> (f64, T) {
    let mut best = f64::MAX;
    let mut out = None;
    for _ in 0..5 {
        let t = Instant::now();
        let o = f();
        best = best.min(t.elapsed().as_secs_f64());
        out = Some(o);
    }
    (best, out.unwrap())
}

struct Report { over: Vec<String> }
impl Report {
    /// One cell: times in seconds for `per` rows; `None` where an engine has no such call.
    fn cell(&mut self, name: &str, per: usize, rust: f64, corgi: Option<(f64, bool)>, flat: Option<(f64, bool)>) {
        let ns = |t: f64| t * 1e9 / per as f64;
        let ratio = |x: Option<(f64, bool)>, who: &str, over: &mut Vec<String>| match x {
            None => ("-".to_string(), "-".to_string()),
            Some((t, ok)) => {
                let k = t / rust;
                if k > 2.0 { over.push(format!("{who} {k:.1}x: {name}")); }
                let mark = if k > 2.0 { " **" } else { "" };
                (format!("{:.1}", ns(t)), format!("{k:.2}{mark}{}", if ok { "" } else { " WRONG" }))
            }
        };
        let (cn, cr) = ratio(corgi, "corgi", &mut self.over);
        let (fl, fr) = ratio(flat, "flat", &mut self.over);
        println!("| {name} | {:.1} | {cn} | {fl} | {cr} | {fr} |", ns(rust));
    }
}

// ---- the ops --------------------------------------------------------------------------------

/// Stable sort of the rows: Rust sorts indices by the rows; both engines return a permutation.
fn sort<T: Row>(rep: &mut Report, name: &str, rows: &[T]) {
    let n = rows.len();
    let v = T::column(rows);
    let (rust, want) = time(|| { let mut idx: Vec<usize> = (0..n).collect(); idx.sort_by(|&a, &b| rows[a].cmp(&rows[b])); idx });
    let (c, got) = time(|| corgi::arrange::sort_blocks(&[], &v).0);
    let corgi = (c, got == want);
    let e = [n as i64];
    let (f, got) = time_flat(&v, |h, x| h.sort_rows(x, Ends::Col(&e)).0);
    rep.cell(&format!("sort {name}"), n, rust, Some(corgi), Some((f, got == want)));
}

/// Ends of runs of equal rows in sorted rows.
fn group<T: Row>(rep: &mut Report, name: &str, rows: &[T]) {
    let mut rows = rows.to_vec();
    rows.sort();
    let n = rows.len();
    let v = T::column(&rows);
    let (rust, want) = time(|| {
        let mut ends: Vec<usize> = (1..n).filter(|&i| rows[i] != rows[i - 1]).collect();
        ends.push(n);
        ends
    });
    let (c, got) = time(|| corgi::arrange::group_bounds(&v));
    let corgi = (c, got == want);
    let (f, got) = time_flat(&v, |h, x| h.group_bounds(x));
    rep.cell(&format!("group bounds {name}"), n, rust, Some(corgi), Some((f, got == want)));
}

/// How two sorted inputs interleave: maximal runs from one side, and equal classes.
/// Rust gallops: each run's end is found by exponential then binary search.
fn survey<T: Row>(rep: &mut Report, name: &str, a: &[T], b: &[T]) {
    let (mut a, mut b) = (a.to_vec(), b.to_vec());
    a.sort();
    b.sort();
    let (va, vb) = (T::column(&a), T::column(&b));
    let (rust, want) = time(|| merge_runs(&a, &b));
    let (c, got) = time(|| corgi::arrange::survey_groups(&va, &vb));
    let corgi = (c, format!("{got:?}") == format!("{want:?}"));
    let mut h = Heap::new();
    let (x, y) = (to_flat(&mut h, &va), to_flat(&mut h, &vb));
    let (f, got) = time(|| h.survey(&x, &y));
    let flat = (f, format!("{got:?}") == format!("{want:?}"));
    rep.cell(&format!("survey {name}"), a.len() + b.len(), rust, Some(corgi), Some(flat));
}

#[derive(Debug)]
#[allow(dead_code)]
enum Run { A(usize, usize), B(usize, usize), Both(usize, usize, usize, usize) }

/// The first index at or after `i` where `below` stops holding, by galloping.
fn gallop<T>(xs: &[T], i: usize, below: impl Fn(&T) -> bool) -> usize {
    let mut step = 1;
    let mut lo = i;
    while lo + step < xs.len() && below(&xs[lo + step]) { lo += step; step *= 2; }
    let hi = (lo + step).min(xs.len());
    lo + xs[lo..hi].partition_point(&below)
}

fn merge_runs<T: Ord>(a: &[T], b: &[T]) -> Vec<Run> {
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => { let k = gallop(a, i, |x| x < &b[j]); out.push(Run::A(i, k)); i = k; }
            std::cmp::Ordering::Greater => { let k = gallop(b, j, |x| x < &a[i]); out.push(Run::B(j, k)); j = k; }
            std::cmp::Ordering::Equal => {
                let ki = gallop(a, i, |x| x <= &a[i]);
                let kj = gallop(b, j, |x| x <= &b[j]);
                out.push(Run::Both(i, ki, j, kj));
                i = ki;
                j = kj;
            }
        }
    }
    if i < a.len() { out.push(Run::A(i, a.len())); }
    if j < b.len() { out.push(Run::B(j, b.len())); }
    out
}

/// Each needle's range of equal rows in a sorted haystack: Rust searches per needle.
fn find<T: Row>(rep: &mut Report, name: &str, hay: &[T], needles: &[T]) {
    let mut hay = hay.to_vec();
    hay.sort();
    let k = needles.len();
    let (rust, want) = time(|| {
        needles.iter().map(|x| (hay.partition_point(|y| y < x) as i64, hay.partition_point(|y| y <= x) as i64)).collect::<Vec<_>>()
    });
    let input = Value::Prod(vec![
        Value::List(vec![k].into(), Box::new(T::column(needles))),
        Value::List(vec![hay.len()].into(), Box::new(T::column(&hay))),
    ]);
    // corgi's side is its reference evaluator, which `corgi::eval_graph` no longer is.
    let prog = corgi::optimize(&corgi::parse_ml("let (n, h) = input in (n, h) find").expect("find"));
    let (c, got) = time(|| corgi::reference::eval_graph(&prog, input.clone()));
    let corgi = (c, ranges(&plain(&got)) == want);
    let mut h = Heap::new();
    let hv = T::column(&hay);
    let nv = T::column(needles);
    let (x, y) = (to_flat(&mut h, &hv), to_flat(&mut h, &nv));
    let (f, got) = time(|| {
        let (nd, hs) = (h.share(&y), h.share(&x));
        let (nl, hl) = (h.list_with(vec![k], nd), h.list_with(vec![hay.len()], hs));
        let p = h.prod([nl, hl]);
        let o = h.find(p);
        let pl = h.plain(&o);
        h.release(o);
        pl
    });
    let flat = (f, ranges(&got) == want);
    rep.cell(&format!("find {name}"), k, rust, Some(corgi), Some(flat));
}

/// `List<(Int, Int)>` of one row, as pairs.
fn ranges(p: &corgi::flat::inspect::Plain) -> Vec<(i64, i64)> {
    use corgi::flat::inspect::Plain;
    let row = match p { Plain::List(_, v) => v.as_ref(), other => other };
    match row {
        Plain::Tuple(f) => match (&f[0], &f[1]) { (Plain::Ints(lo), Plain::Ints(hi)) => lo.iter().copied().zip(hi.iter().copied()).collect(), _ => Vec::new() },
        _ => Vec::new(),
    }
}

/// Rows taken from two sources by a tag and an offset each (a merge's output).
fn gather<T: Row>(rep: &mut Report, name: &str, a: &[T], b: &[T], rng: &mut Rng) {
    let n = a.len() + b.len();
    let (mut tags, mut offs, mut at) = (Vec::with_capacity(n), Vec::with_capacity(n), [0usize; 2]);
    while tags.len() < n {
        let t = rng.below(2) as usize;
        let lim = [a.len(), b.len()][t];
        for _ in 0..1 + rng.below(7) { if at[t] < lim { tags.push(t); offs.push(at[t]); at[t] += 1; } }
    }
    let srcs = [a, b];
    let (rust, want) = time(|| tags.iter().zip(&offs).map(|(&t, &o)| srcs[t][o].clone()).collect::<Vec<T>>());
    let want = plain(&T::column(&want));
    let (va, vb) = (T::column(a), T::column(b));
    let refs = [Some(&va), Some(&vb)];
    let (c, got) = time(|| corgi::arrange::gather_lanes(&refs, &tags, &offs));
    let corgi = (c, plain(&got) == want);
    let mut h = Heap::new();
    let (x, y) = (to_flat(&mut h, &va), to_flat(&mut h, &vb));
    let got = { let o = h.gather_copy(&[&x, &y], &tags, &offs); let p = h.plain(&o); h.release(o); p };
    let (f, _) = time(|| { let o = h.gather_copy(&[&x, &y], &tags, &offs); h.release(o); });
    rep.cell(&format!("gather {name}"), n, rust, Some(corgi), Some((f, got == want)));
}

/// A hash of each row. The hashes differ; this times the work only.
fn hash<T: Row>(rep: &mut Report, name: &str, rows: &[T]) {
    let v = T::column(rows);
    let (rust, _) = time(|| rows.iter().map(|r| { let mut h = Fx::default(); r.hash(&mut h); h.finish() }).collect::<Vec<u64>>());
    let (c, _) = time(|| corgi::hash(&v));
    let (f, _) = time_flat(&v, |h, x| { let s = h.share(x); let o = h.hash_rows(s); h.release(o); });
    rep.cell(&format!("hash {name}"), rows.len(), rust, Some((c, true)), Some((f, true)));
}

/// Time a flat call on a fresh arena holding `v`, the import outside the timing.
fn time_flat<R>(v: &Value, mut f: impl FnMut(&mut Heap, &corgi::flat::heap::V) -> R) -> (f64, R) {
    let mut h = Heap::new();
    let x = to_flat(&mut h, v);
    time(|| f(&mut h, &x))
}

// ---- the cases ------------------------------------------------------------------------------

fn main() {
    let n: usize = 1 << std::env::args().nth(1).and_then(|a| a.parse::<u32>().ok()).unwrap_or(18);
    let filter = std::env::args().nth(2).unwrap_or_default();
    let mut rep = Report { over: Vec::new() };
    let r = &mut Rng(0x9E37_79B9_7F4A_7C15);
    println!("{n} rows. ns per row (per needle for find); engine / Rust, ** over 2x.\n");
    println!("| case | rust | corgi | flat | corgi / rust | flat / rust |\n|---|---:|---:|---:|---:|---:|");

    let distinct = Draw { distinct: n as u64, len: (1, 1), shared: 0 };
    let tied = Draw { distinct: (n / 64) as u64, ..distinct };
    let words = Draw { distinct: n as u64, len: (3, 12), shared: 0 };
    let words_tied = Draw { distinct: (n / 16) as u64, ..words };
    let fixed24 = Draw { distinct: n as u64, len: (24, 24), shared: 0 };
    let prefix48 = Draw { distinct: n as u64, len: (49, 64), shared: 48 };
    let prefix48_tied = Draw { distinct: (n / 16) as u64, ..prefix48 };

    macro_rules! run {
        ($name:expr, $gen:expr) => {{
            let name: &str = $name;
            if name.contains(filter.as_str()) {
                let g = $gen;
                let rows: Vec<_> = (0..n).map(|_| g(&mut *r)).collect();
                let half: Vec<_> = (0..n / 2).map(|_| g(&mut *r)).collect();
                let half2: Vec<_> = (0..n / 2).map(|_| g(&mut *r)).collect();
                let few: Vec<_> = (0..(n / 1000).max(1)).map(|_| g(&mut *r)).collect();
                let mut sorted = rows.clone();
                sorted.sort();
                sort(&mut rep, name, &rows);
                sort(&mut rep, &format!("{name}, sorted input"), &sorted);
                group(&mut rep, name, &rows);
                survey(&mut rep, &format!("{name}, even sides"), &half, &half2);
                survey(&mut rep, &format!("{name}, 1000 to 1"), &rows, &few);
                // half the needles from the haystack, half fresh.
                let needles: Vec<_> = (0..4096.min(n)).map(|i| if i % 2 == 0 { rows[r.below(n as u64) as usize].clone() } else { g(&mut *r) }).collect();
                find(&mut rep, &format!("{name}, 4096 needles"), &rows, &needles);
                find(&mut rep, &format!("{name}, 1 needle"), &rows, &needles[..1]);
                gather(&mut rep, name, &half, &half2, &mut *r);
                hash(&mut rep, name, &rows);
            }
        }};
    }

    run!("Int", |r: &mut Rng| int(r, distinct));
    run!("Int tied", |r: &mut Rng| int(r, tied));
    run!("(Int, Int)", |r: &mut Rng| (int(r, Draw { distinct: 1000, ..distinct }), int(r, Draw { distinct: 1000, ..distinct })));
    let d = dict(r, words);
    run!("Text", |r: &mut Rng| Text(pick(r, &d).to_vec()));
    let dt = dict(r, words_tied);
    run!("Text tied", |r: &mut Rng| Text(pick(r, &dt).to_vec()));
    let d24 = dict(r, fixed24);
    run!("Text fixed 24", |r: &mut Rng| Text(pick(r, &d24).to_vec()));
    let d48 = dict(r, prefix48);
    run!("Text 48 shared", |r: &mut Rng| Text(pick(r, &d48).to_vec()));
    let d48t = dict(r, prefix48_tied);
    run!("Text 48 shared, tied", |r: &mut Rng| Text(pick(r, &d48t).to_vec()));
    run!("(Int, Text, Text)", |r: &mut Rng| (int(r, Draw { distinct: (n / 8) as u64, ..distinct }), Text(pick(r, &d).to_vec()), Text(pick(r, &d).to_vec())));
    run!("List<Int>", |r: &mut Rng| { let l = 1 + r.below(8); (0..l).map(|_| r.below(100) as i64).collect::<Vec<i64>>() });
    run!("List<Int> 48 shared", |r: &mut Rng| { let l = 49 + r.below(16); (0..l).map(|p| if p < 48 { 7 } else { r.below(100) as i64 }).collect::<Vec<i64>>() });
    run!("Int | Text", |r: &mut Rng| if r.below(2) == 0 { Either::L(int(r, distinct)) } else { Either::R(Text(pick(r, &d).to_vec())) });

    println!("\n{} cells over 2x:", rep.over.len());
    for o in &rep.over { println!("- {o}"); }
    if filter.is_empty() || filter == "calls" { calls(); }
}

// ---- the fixed cost of a call ----------------------------------------------------------------

const CALLS: usize = 20_000;

/// Best of five batches of `CALLS` calls, ns per call.
fn per_call(mut call: impl FnMut()) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..5 {
        let t = Instant::now();
        for _ in 0..CALLS { call(); }
        best = best.min(t.elapsed().as_secs_f64());
    }
    best * 1e9 / CALLS as f64
}

fn calls() {
    use corgi::flat::bridge::{translate, view};
    use corgi::flat::eval::Eval;
    println!("\nThe fixed cost of a call: ns per call, best of five batches of {CALLS}; each flat call in a new arena, borrowing its input (`view`).\n");
    println!("| call | rows | corgi | flat |\n|---|---:|---:|---:|");
    let ints = |n: usize| Value::i64((0..n as i64).map(|i| (i * 7919) % 1000).collect());
    for n in [1usize, 64] {
        let x = ints(n);
        let pair = Value::Prod(vec![ints(n), ints(n)]);
        for (name, src, input) in [
            ("program: input", "input", &x),
            ("program: one add", "(input, 1) add", &x),
            ("program: eight adds", "((((((((input, 1) add, 2) add, 3) add, 4) add, 5) add, 6) add, 7) add, 8) add", &x),
            ("program: sort", "input enlist sort", &x),
            ("program: find, needles in one row", "let (a, b) = input in (a enlist, b enlist) find", &pair),
        ] {
            let g = corgi::optimize(&corgi::parse_ml(src).unwrap());
            let prog = translate(&g).unwrap();
            let mut ev = Eval::default();
            let c = per_call(|| { std::hint::black_box(corgi::reference::eval_graph(&g, input.clone())); });
            let f = per_call(|| { let mut h = Heap::new(); let v = view(&mut h, input); let o = ev.run(&mut h, &prog, v); h.flat_all(&o); std::hint::black_box(&h); });
            println!("| {name} | {n} | {c:.0} | {f:.0} |");
        }
    }
    // A host's batch: a value of seven columns held outside any arena, as a trace holds a chunk.
    for n in [1usize << 10, 1 << 20] {
        let col = |k: i64| Value::i64((0..n as i64).map(|i| i * k).collect());
        let chunk = Value::Prod(vec![Value::Prod(vec![col(1_000_003), col(7919)]), col(1), Value::Prod(vec![col(0), col(0)]), col(0), col(1)]);
        let a = per_call(|| { let h = Heap::new(); std::hint::black_box(&h); });
        let v = per_call(|| { let mut h = Heap::new(); let x = view(&mut h, &chunk); std::hint::black_box(&x); });
        println!("| a new arena | {n} | | {a:.0} |");
        println!("| a new arena, and a view of 7 columns | {n} | | {v:.0} |");
    }
}
