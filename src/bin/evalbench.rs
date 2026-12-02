//! Four small programs, run by corgi (6131694, `Program::compile_ml` then `run`) and by the flat
//! evaluator, on the same 1,000,000-row inputs. Each run gets a fresh, uniquely held input, so both
//! may write in place. Prints a markdown table: best of 5, time per row, allocations per run.

use corgi_flat::col::ColData;
use corgi_flat::eval::{Builder, Eval, Op, Program};
use corgi_flat::heap::{BoundsIn, Heap, V};
use corgi_flat::inspect::Plain;
use corgi_flat::kernels::{rows::{Red, RowsOp}, shape::ShapeOp, wise::{Bin, Num, WiseOp}};
use std::alloc::{GlobalAlloc, Layout};
#[cfg(not(feature = "mi"))]
use std::alloc::System;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Count;
static N: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "mi")]
static UNDER: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(not(feature = "mi"))]
static UNDER: System = System;
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 { N.fetch_add(1, Relaxed); UNDER.alloc(l) }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) { UNDER.dealloc(p, l) }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 { N.fetch_add(1, Relaxed); UNDER.realloc(p, l, n) }
}
#[global_allocator]
static A: Count = Count;

const ROWS: usize = 1_000_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
}

/// A list of integers: (row ends, elements), rows of length 0 to 15.
fn list_data(rng: &mut Rng, rows: usize) -> (Vec<i64>, Vec<i64>) {
    let (mut ends, mut xs) = (Vec::with_capacity(rows), Vec::new());
    for _ in 0..rows {
        for _ in 0..rng.next() % 16 { xs.push((rng.next() % 1000) as i64); }
        ends.push(xs.len() as i64);
    }
    (ends, xs)
}

/// The inputs a program reads, as plain data, built into either system per run.
enum Data {
    List((Vec<i64>, Vec<i64>)),
    Pair(Vec<i64>, Vec<i64>),
    Texts([(Vec<i64>, Vec<i64>); 3]),
    /// A seed per row and a list per row.
    SeedList(Vec<i64>, (Vec<i64>, Vec<i64>)),
    /// A pair of seeds per row and a list per row.
    PairSeedList(Vec<i64>, Vec<i64>, (Vec<i64>, Vec<i64>)),
}

fn corgi_list((ends, xs): &(Vec<i64>, Vec<i64>)) -> corgi::Value {
    corgi::Value::List(corgi::Bounds::offsets(ends.iter().map(|&e| e as usize).collect()), Box::new(corgi::Value::i64(xs.clone())))
}
fn corgi_input(d: &Data) -> corgi::Value {
    match d {
        Data::List(l) => corgi_list(l),
        Data::Pair(a, b) => corgi::Value::Prod(vec![corgi::Value::i64(a.clone()), corgi::Value::i64(b.clone())]),
        Data::Texts(ts) => corgi::Value::Prod(ts.iter().map(corgi_list).collect()),
        Data::SeedList(s, l) => corgi::Value::Prod(vec![corgi::Value::i64(s.clone()), corgi_list(l)]),
        Data::PairSeedList(a, b, l) => corgi::Value::Prod(vec![
            corgi::Value::Prod(vec![corgi::Value::i64(a.clone()), corgi::Value::i64(b.clone())]),
            corgi_list(l),
        ]),
    }
}
fn flat_list(h: &mut Heap, (ends, xs): &(Vec<i64>, Vec<i64>)) -> V {
    let e = h.leaf(ColData::i64(xs.clone()));
    h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), e)
}
fn flat_input(h: &mut Heap, d: &Data) -> V {
    match d {
        Data::List(l) => flat_list(h, l),
        Data::Pair(a, b) => { let a = h.leaf(ColData::i64(a.clone())); let b = h.leaf(ColData::i64(b.clone())); h.prod([a, b]) }
        Data::Texts(ts) => { let fs: Vec<V> = ts.iter().map(|t| flat_list(h, t)).collect(); h.prod(fs) }
        Data::SeedList(s, l) => { let s = h.leaf(ColData::i64(s.clone())); let l = flat_list(h, l); h.prod([s, l]) }
        Data::PairSeedList(a, b, l) => {
            let a = h.leaf(ColData::i64(a.clone()));
            let b = h.leaf(ColData::i64(b.clone()));
            let s = h.prod([a, b]);
            let l = flat_list(h, l);
            h.prod([s, l])
        }
    }
}

fn corgi_plain(v: &corgi::Value) -> Plain {
    match v {
        corgi::Value::Prod(fs) => Plain::Tuple(fs.iter().map(corgi_plain).collect()),
        corgi::Value::List(b, xs) => Plain::List(b.to_vec(), Box::new(corgi_plain(xs))),
        other => Plain::Ints(corgi::arrange::leaf_slice(other).expect("an integer column").into_owned()),
    }
}

fn programs() -> Vec<(&'static str, &'static str, Program, usize)> {
    let mut out = Vec::new();
    // input map (x -> ((x, 3) mul, 1) add)
    {
        let mut body = Builder::default();
        let x = body.input();
        let m = body.op(WiseOp::BinK(Bin::Mul, Num::I(3), false), x);
        let a = body.op(WiseOp::BinK(Bin::Add, Num::I(1), false), m);
        let body = body.finish(a);
        let mut b = Builder::default();
        let i = b.input();
        let o = b.op(Op::Map(body), i);
        out.push(("map an affine function over a list", "input map (x -> ((x, 3) mul, 1) add)", b.finish(o), 0));
    }
    // (input fold_add, input len)
    {
        let mut b = Builder::default();
        let i = b.input();
        let f = b.op(RowsOp::Reduce(Red::Add), i);
        let l = b.op(ShapeOp::Len, i);
        let o = b.tuple(&[f, l]);
        out.push(("sum and length of each row", "(input fold_add, input len)", b.finish(o), 0));
    }
    // let (a, b) = input in ((a, b) add, (a, b) mul)
    {
        let mut b = Builder::default();
        let i = b.input();
        let x = b.op(Op::Field(0), i);
        let y = b.op(Op::Field(1), i);
        let p = b.tuple(&[x, y]);
        let s = b.op(WiseOp::Bin(Bin::Add), p);
        let q = b.tuple(&[x, y]);
        let m = b.op(WiseOp::Bin(Bin::Mul), q);
        let o = b.tuple(&[s, m]);
        out.push(("sum and product of a pair, each field read twice", "let (a, b) = input in ((a, b) add, (a, b) mul)", b.finish(o), 1));
    }
    // (input.0 len, input.2 len) add
    {
        let mut b = Builder::default();
        let i = b.input();
        let t0 = b.op(Op::Field(0), i);
        let l0 = b.op(ShapeOp::Len, t0);
        let t2 = b.op(Op::Field(2), i);
        let l2 = b.op(ShapeOp::Len, t2);
        let p = b.tuple(&[l0, l2]);
        let o = b.op(WiseOp::Bin(Bin::Add), p);
        out.push(("lengths of two of three texts, added", "(input.0 len, input.2 len) add", b.finish(o), 2));
    }
    // let (s, xs) = input in (s, xs) fold ((acc, x) -> (acc, x) add)
    let sum_body = {
        let mut body = Builder::default();
        let p = body.input();
        let o = body.op(WiseOp::Bin(Bin::Add), p);
        body.finish(o)
    };
    // let (s, xs) = input in (s, xs) fold ((acc, x) -> ((acc.0, x) add, (acc.1, 1) add))
    let sum_count_body = {
        let mut body = Builder::default();
        let p = body.input();
        let acc = body.op(Op::Field(0), p);
        let x = body.op(Op::Field(1), p);
        let a0 = body.op(Op::Field(0), acc);
        let a1 = body.op(Op::Field(1), acc);
        let t = body.tuple(&[a0, x]);
        let s = body.op(WiseOp::Bin(Bin::Add), t);
        let c = body.op(WiseOp::BinK(Bin::Add, Num::I(1), false), a1);
        let o = body.tuple(&[s, c]);
        body.finish(o)
    };
    let fold = |body: &Program| { let mut b = Builder::default(); let i = b.input(); let o = b.op(Op::Fold(body.clone()), i); b.finish(o) };
    let sum_src = "let (s, xs) = input in (s, xs) fold ((acc, x) -> (acc, x) add)";
    let sum_count_src = "let (s, xs) = input in (s, xs) fold ((acc, x) -> ((acc.0, x) add, (acc.1, 1) add))";
    out.push(("fold a sum, even rows", sum_src, fold(&sum_body), 3));
    out.push(("fold a sum and a count, even rows", sum_count_src, fold(&sum_count_body), 4));
    out.push(("fold a sum, one long row", sum_src, fold(&sum_body), 5));
    out.push(("fold a sum and a count, one long row", sum_count_src, fold(&sum_count_body), 6));
    out
}

/// One row of `long` elements among `rows - 1` rows of 0 to 3 elements, in the middle.
fn skewed_list(rng: &mut Rng, rows: usize, long: usize) -> (Vec<i64>, Vec<i64>) {
    let (mut ends, mut xs) = (Vec::with_capacity(rows), Vec::new());
    for r in 0..rows {
        let len = if r == rows / 2 { long } else { (rng.next() % 4) as usize };
        for _ in 0..len { xs.push((rng.next() % 1000) as i64); }
        ends.push(xs.len() as i64);
    }
    (ends, xs)
}

fn data(rows: usize) -> Vec<Data> {
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let mut seeds = |n: usize| -> Vec<i64> { (0..n).map(|_| (rng.next() % 1000) as i64).collect() };
    let (s0, s1, s2, s3, s4, s5) = (seeds(rows), seeds(rows), seeds(rows), seeds(rows), seeds(100_000), seeds(100_000));
    let mut rng = Rng(0x2545f4914f6cdd1d);
    vec![
        Data::List(list_data(&mut rng, rows)),
        Data::Pair(s0, s1),
        Data::Texts([list_data(&mut rng, rows), list_data(&mut rng, rows), list_data(&mut rng, rows)]),
        Data::SeedList(s2, list_data(&mut rng, rows)),
        Data::PairSeedList(s3, vec![0; rows], list_data(&mut rng, rows)),
        // 100,000 rows, one of them 100,000 long: 100,000 rounds, nearly all over one row.
        Data::SeedList(s4, skewed_list(&mut rng, 100_000, 100_000)),
        Data::PairSeedList(s5, vec![0; 100_000], skewed_list(&mut rng, 100_000, 100_000)),
    ]
}

/// Many runs on small inputs: time per run (inputs built and outputs dropped outside the clock)
/// and allocations per run, averaged.
fn small(rows: usize) {
    let data = data(rows);
    let reps = (4_000_000 / rows.max(64)).min(100_000);
    let mut h = Heap::new();
    let mut ev = Eval::default();
    for (name, src, prog, d) in programs() {
        if d > 2 { continue; } // the folds are measured at full size only
        let compiled = corgi::Program::compile_ml(src).unwrap();
        let (mut tc, mut tf, mut ac, mut af) = (0.0f64, 0.0f64, 0u64, 0u64);
        for _ in 0..reps {
            let input = corgi_input(&data[d]);
            let n0 = N.load(Relaxed);
            let t = Instant::now();
            let out = compiled.run(input);
            tc += t.elapsed().as_secs_f64();
            ac += N.load(Relaxed) - n0;
            drop(out);

            h.reset();
            let input = flat_input(&mut h, &data[d]);
            let n0 = N.load(Relaxed);
            let t = Instant::now();
            let out = ev.run(&mut h, &prog, input);
            tf += t.elapsed().as_secs_f64();
            af += N.load(Relaxed) - n0;
            h.release(out);
        }
        let r = reps as f64;
        println!("| {rows} | {name} | {:.0} | {:.0} | {:.1} | {:.1} |", tc * 1e9 / r, tf * 1e9 / r, ac as f64 / r, af as f64 / r);
    }
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("small") {
        println!("| rows | program | corgi ns/run | flat ns/run | corgi allocs/run | flat allocs/run |");
        println!("|---:|---|---:|---:|---:|---:|");
        for rows in [1, 16, 256, 4096] { small(rows); }
        return;
    }
    let data = data(ROWS);
    // `evalbench only K [corgi|flat]`: program K alone, 40 runs, for a profiler.
    let args: Vec<String> = std::env::args().collect();
    let only: Option<usize> = (args.get(1).map(String::as_str) == Some("only")).then(|| args[2].parse().unwrap());
    let side = args.get(3).cloned().unwrap_or_default();
    let reps = if only.is_some() { 40 } else { 5 };
    println!("| program | corgi ns/row | flat ns/row | corgi ms | flat ms | corgi allocs | flat allocs |");
    println!("|---|---:|---:|---:|---:|---:|---:|");
    let mut h = Heap::new();
    let mut ev = Eval::default();
    for (k, (name, src, prog, d)) in programs().into_iter().enumerate() {
        if only.is_some_and(|o| o != k) { continue; }
        let compiled = corgi::Program::compile_ml(src).unwrap_or_else(|e| panic!("{src}: {e}"));
        let (mut best_c, mut best_f, mut allocs_c, mut allocs_f) = (f64::MAX, f64::MAX, 0, 0);
        let mut answers = (None, None);
        // One side's runs, then the other's: interleaving them let one side's freed memory decide
        // whether the other's new output columns start on pages already touched.
        for _ in 0..reps {
          if side != "flat" {
            let input = corgi_input(&data[d]);
            let n0 = N.load(Relaxed);
            let t = Instant::now();
            let out = compiled.run(input);
            best_c = best_c.min(t.elapsed().as_secs_f64());
            allocs_c = N.load(Relaxed) - n0;
            answers.0 = Some(corgi_plain(&out));
          }
        }
        for _ in 0..reps {
          if side != "corgi" {
            h.reset();
            let input = flat_input(&mut h, &data[d]);
            let n0 = N.load(Relaxed);
            let t = Instant::now();
            let out = ev.run(&mut h, &prog, input);
            best_f = best_f.min(t.elapsed().as_secs_f64());
            allocs_f = N.load(Relaxed) - n0;
            answers.1 = Some(h.plain(&out));
          }
        }
        if side.is_empty() { assert_eq!(answers.0, answers.1, "{name}: corgi and flat disagree"); }
        let rows = if d >= 5 { 100_000 } else { ROWS } as f64;
        println!("| {name}: `{src}` | {:.2} | {:.2} | {:.1} | {:.1} | {allocs_c} | {allocs_f} |", best_c * 1e9 / rows, best_f * 1e9 / rows, best_c * 1e3, best_f * 1e3);
    }
}
