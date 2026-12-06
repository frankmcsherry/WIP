//! The fixed cost of one call: programs and kernels on a few rows, flat against corgi, in a warm
//! arena. Each line times many calls and reports ns per call, at 1 row and at 64 rows, so that the
//! cost that does not depend on rows can be told from the cost per row.
//!
//! `callbench` (`CB_ONLY=<text>` runs only the programs whose name holds it; `CB_ARENA=1` runs
//! only the new-arena-per-call lines, with a chunk held outside the arena)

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

/// A chunk held outside any arena, as DDIR's trace would hold it: `(keys, vals, times, diffs)`,
/// keys `(hash, key)` sorted, two time lanes, `n` rows.
fn chunk(n: usize) -> (Value, Value) {
    let hash: Vec<i64> = (0..n as i64).map(|i| i * 1_000_003).collect();
    let key: Vec<i64> = (0..n as i64).map(|i| (i * 7919) % 100_000).collect();
    let keys = Value::Prod(vec![Value::i64(hash), Value::i64(key)]);
    let full = Value::Prod(vec![
        keys.clone(),
        Value::i64((0..n as i64).collect()),
        Value::Prod(vec![Value::i64(vec![3; n]), Value::i64(vec![0; n])]),
        Value::i64(vec![1; n]),
    ]);
    (keys, full)
}

/// Best of five, ns per call, each call in a new arena: `call` borrows what it needs from values
/// held outside the arena.
fn per_fresh_call(calls: usize, mut call: impl FnMut()) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..5 {
        let t = Instant::now();
        for _ in 0..calls { call(); }
        best = best.min(t.elapsed().as_secs_f64());
    }
    best * 1e9 / calls as f64
}

/// A new arena per call, borrowing a chunk's columns: the arena alone, the view of the whole
/// chunk, and a find of `k` sorted keys in the chunk's keys.
fn arena_per_call() {
    use corgi_flat::bridge::view;
    println!("\n| new arena per call, chunk held outside | chunk rows | rust | flat |\n|---|---:|---:|---:|");
    for n in [1usize << 10, 1 << 16, 1 << 20] {
        let (keys, full) = chunk(n);
        let t = per_fresh_call(CALLS, || { let h = Heap::new(); std::hint::black_box(&h); });
        println!("| arena only | {n} | | {t:.0} |");
        let t = per_fresh_call(CALLS, || { let mut h = Heap::new(); let v = view(&mut h, &full); std::hint::black_box(&v); h.release(v); });
        println!("| arena + view of (keys, vals, times, diffs) | {n} | | {t:.0} |");
        for k in [1usize, 64, 4096, 65536].into_iter().filter(|&k| k <= n) {
            let calls = (4_000_000 / (k + 200)).clamp(5, CALLS);
            // Needles: every (n / k)-th key, so sorted and distinct, as a block of keys would be.
            let picks: Vec<usize> = (0..k).map(|i| i * (n / k)).collect();
            let Value::Prod(fs) = &keys else { unreachable!() };
            let col = |f: &Value| -> Vec<i64> { let mut h = Heap::new(); let v = to_flat(&mut h, f); h.ints(&v).to_vec() };
            let (hs, ks) = (col(&fs[0]), col(&fs[1]));
            let needles = Value::Prod(vec![Value::i64(picks.iter().map(|&i| hs[i]).collect()), Value::i64(picks.iter().map(|&i| ks[i]).collect())]);
            let t = per_fresh_call(calls, || {
                let mut h = Heap::new();
                let (nv, hv) = (view(&mut h, &needles), view(&mut h, &keys));
                let (nl, hl) = (h.list_with(vec![k], nv), h.list_with(vec![n], hv));
                let x = h.prod([nl, hl]);
                let o = h.find(x);
                h.release(o);
            });
            println!("| arena + find of {k} (hash, key) needles in the keys, ns per needle | {n} | | {:.1} |", t / k as f64);
            // Plain Rust, for scale: a binary search of the hash lane per needle, then the key
            // compared inside the equal-hash range (the host's way today).
            let t = per_fresh_call(calls, || {
                let mut out = Vec::with_capacity(k);
                for &i in &picks {
                    let (hn, kn) = (hs[i], ks[i]);
                    let lo = hs.partition_point(|&x| x < hn);
                    let hi = lo + hs[lo..].partition_point(|&x| x == hn);
                    let a = lo + ks[lo..hi].partition_point(|&x| x < kn);
                    let b = a + ks[a..hi].partition_point(|&x| x == kn);
                    out.push((a, b));
                }
                std::hint::black_box(out);
            });
            println!("| plain Rust: binary search of the hash lane, {k} needles, ns per needle | {n} | {:.1} | |", t / k as f64);
        }
    }
}

fn main() {
    if std::env::var("CB_ARENA").is_ok() { arena_per_call(); return; }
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
