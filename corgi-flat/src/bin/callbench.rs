//! The fixed cost of one call: programs and kernels on a few rows, flat against corgi, in a warm
//! arena. Each line times many calls and reports ns per call, at 1 row and at 64 rows, so that the
//! cost that does not depend on rows can be told from the cost per row.
//!
//! `callbench` (`CB_ONLY=<text>` runs only the programs whose name holds it)

use corgi::Value;
use corgi_flat::bridge::{to_flat, translate};
use corgi_flat::eval::Eval;
use corgi_flat::heap::{Ends, Heap, V};
use std::time::Instant;

#[cfg(feature = "mi")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const CALLS: usize = 20_000;

/// Best of five, ns per call: `setup` builds each call's input in the arena (untimed), `call`
/// consumes it; the arena is reset between batches, outside the timing.
fn per_call(mut setup: impl FnMut(&mut Heap) -> Vec<V>, mut call: impl FnMut(&mut Heap, Vec<V>)) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..5 {
        let mut h = Heap::new();
        let inputs: Vec<Vec<V>> = (0..CALLS).map(|_| setup(&mut h)).collect();
        let t = Instant::now();
        for x in inputs { call(&mut h, x); }
        best = best.min(t.elapsed().as_secs_f64());
    }
    best * 1e9 / CALLS as f64
}

fn corgi_call(src: &str, input: &Value) -> f64 {
    let p = corgi::Program::from_graph(corgi::optimize(&corgi::parse_ml(src).unwrap()));
    let inputs: Vec<Value> = (0..CALLS).map(|_| input.clone()).collect();
    let mut best = f64::MAX;
    for _ in 0..5 {
        let inputs = inputs.clone();
        let t = Instant::now();
        for x in inputs { std::hint::black_box(p.run(x)); }
        best = best.min(t.elapsed().as_secs_f64());
    }
    best * 1e9 / CALLS as f64
}

fn flat_call(src: &str, input: &Value) -> f64 {
    let prog = translate(&corgi::optimize(&corgi::parse_ml(src).unwrap())).unwrap();
    let mut ev = Eval::default();
    per_call(|h| vec![to_flat(h, input)], |h, mut x| { let out = ev.run(h, &prog, x.pop().unwrap()); h.release(out); })
}

fn ints(n: usize) -> Value { Value::i64((0..n as i64).map(|i| (i * 7919) % 1000).collect()) }
fn sorted(n: usize) -> Value { Value::i64((0..n as i64).collect()) }

fn main() {
    println!("ns per call, warm arena, best of five batches of {CALLS} calls.\n");
    println!("| call | rows | corgi | flat |\n|---|---:|---:|---:|");
    for n in [1usize, 64] {
        // Programs: the evaluator's cost per run and per op.
        let one = Value::Prod(vec![ints(n), ints(n)]);
        for (name, src, input) in [
            ("program: input", "input", ints(n)),
            ("program: one add", "(input, 1) add", ints(n)),
            ("program: eight adds", "((((((((input, 1) add, 2) add, 3) add, 4) add, 5) add, 6) add, 7) add, 8) add", ints(n)),
            ("program: sort", "input enlist sort", ints(n)),
            ("program: find, one needle in 8", "let (a, b) = input in (a enlist, b enlist) find", one.clone()),
        ] {
            if std::env::var("CB_ONLY").is_ok_and(|o| !name.contains(&o)) { continue; }
            println!("| {name} | {n} | {:.0} | {:.0} |", corgi_call(src, &input), flat_call(src, &input));
        }
    }
    // Kernels called directly on the arena, without the evaluator.
    if std::env::var("CB_ONLY").is_ok() { return; }
    for n in [1usize, 64] {
        let x = ints(n);
        let s = sorted(n);
        let row = |f: f64| format!("{f:.0}");
        let t = per_call(|h| vec![to_flat(h, &x)], |h, v| { let o = h.gather_rows(&v[0], &[0]); h.release(o); for v in v { h.release(v); } });
        println!("| kernel: gather one row | {n} | | {} |", row(t));
        let ends = [n as i64];
        let t = per_call(|h| vec![to_flat(h, &x)], |h, v| { std::hint::black_box(h.sort_rows(&v[0], Ends::Col(&ends))); for v in v { h.release(v); } });
        println!("| kernel: sort_rows | {n} | | {} |", row(t));
        let t = per_call(|h| vec![to_flat(h, &s)], |h, v| { std::hint::black_box(h.sort_rows(&v[0], Ends::Col(&ends))); for v in v { h.release(v); } });
        println!("| kernel: sort_rows, sorted | {n} | | {} |", row(t));
        let t = per_call(|h| vec![to_flat(h, &x)], |h, v| { std::hint::black_box(h.group_bounds(&v[0])); for v in v { h.release(v); } });
        println!("| kernel: group_bounds | {n} | | {} |", row(t));
        let t = per_call(|h| vec![to_flat(h, &x)], |h, v| { let mut v = v; let o = h.hash_rows(v.pop().unwrap()); h.release(o); });
        println!("| kernel: hash_rows | {n} | | {} |", row(t));
        let t = per_call(|h| vec![to_flat(h, &s), to_flat(h, &s)], |h, v| { std::hint::black_box(h.survey(&v[0], &v[1])); for v in v { h.release(v); } });
        println!("| kernel: survey | {n} | | {} |", row(t));
        let t = per_call(|h| { let a = to_flat(h, &x); let b = to_flat(h, &s); let (la, lb) = (h.list_with(vec![n], a), h.list_with(vec![n], b)); vec![h.prod([la, lb])] },
            |h, mut v| { let o = h.find(v.pop().unwrap()); h.release(o); });
        println!("| kernel: find, needles in one row | {n} | | {} |", row(t));
        let t = per_call(|h| vec![to_flat(h, &x)], |h, v| { for v in v { h.release(v); } });
        println!("| (setup release only) | {n} | | {} |", row(t));
    }
}
