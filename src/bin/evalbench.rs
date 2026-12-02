//! Four small programs, run by corgi (6131694, `Program::compile_ml` then `run`) and by the flat
//! evaluator, on the same 1,000,000-row inputs. Each run gets a fresh, uniquely held input, so both
//! may write in place. Prints a markdown table: best of 5, time per row, allocations per run.

use corgi_flat::col::ColData;
use corgi_flat::eval::{Builder, Eval, Op, Program};
use corgi_flat::heap::{BoundsIn, Heap, Plain, V};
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
}

fn corgi_list((ends, xs): &(Vec<i64>, Vec<i64>)) -> corgi::Value {
    corgi::Value::List(corgi::Bounds::offsets(ends.iter().map(|&e| e as usize).collect()), Box::new(corgi::Value::i64(xs.clone())))
}
fn corgi_input(d: &Data) -> corgi::Value {
    match d {
        Data::List(l) => corgi_list(l),
        Data::Pair(a, b) => corgi::Value::Prod(vec![corgi::Value::i64(a.clone()), corgi::Value::i64(b.clone())]),
        Data::Texts(ts) => corgi::Value::Prod(ts.iter().map(corgi_list).collect()),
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
        let m = body.op(Op::MulK(3), x);
        let a = body.op(Op::AddK(1), m);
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
        let f = b.op(Op::FoldAdd, i);
        let l = b.op(Op::Len, i);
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
        let s = b.op(Op::Add, p);
        let q = b.tuple(&[x, y]);
        let m = b.op(Op::Mul, q);
        let o = b.tuple(&[s, m]);
        out.push(("sum and product of a pair, each field read twice", "let (a, b) = input in ((a, b) add, (a, b) mul)", b.finish(o), 1));
    }
    // (input.0 len, input.2 len) add
    {
        let mut b = Builder::default();
        let i = b.input();
        let t0 = b.op(Op::Field(0), i);
        let l0 = b.op(Op::Len, t0);
        let t2 = b.op(Op::Field(2), i);
        let l2 = b.op(Op::Len, t2);
        let p = b.tuple(&[l0, l2]);
        let o = b.op(Op::Add, p);
        out.push(("lengths of two of three texts, added", "(input.0 len, input.2 len) add", b.finish(o), 2));
    }
    out
}

fn data(rows: usize) -> [Data; 3] {
    let mut rng = Rng(0x9e3779b97f4a7c15);
    [
        Data::List(list_data(&mut rng, rows)),
        Data::Pair((0..rows).map(|_| (rng.next() % 1000) as i64).collect(), (0..rows).map(|_| (rng.next() % 1000) as i64).collect()),
        Data::Texts([list_data(&mut rng, rows), list_data(&mut rng, rows), list_data(&mut rng, rows)]),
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
    println!("| program | corgi ns/row | flat ns/row | corgi allocs | flat allocs |");
    println!("|---|---:|---:|---:|---:|");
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
        println!("| {name}: `{src}` | {:.2} | {:.2} | {allocs_c} | {allocs_f} |", best_c * 1e9 / ROWS as f64, best_f * 1e9 / ROWS as f64);
    }
}
