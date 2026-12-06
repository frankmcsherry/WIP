//! ClickBench's corgi queries (`corgi/algorithms/clickbench/*.col`) on both engines.
//! Each query's optimized graph is translated into a flat program; flat's result is checked against corgi's, and both are timed.
//!
//!   CORGI_CLICKBENCH=DIR cargo run --release --features mi --bin clickflat [-- NAME ...] [--check]
//!
//! DIR is made by `corgi/benches/clickbench/prepare.py`, whose column format is read here as there.

use corgi::Value;
use corgi::flat::bridge::{plain, translate, view};
use corgi::flat::eval::Eval;
use corgi::flat::heap::Heap;
use std::collections::HashMap;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg(feature = "mi")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn read_u64s(path: &Path) -> Vec<u64> {
    let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    bytes.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect()
}

const SIGN_FLIPPED: [&str; 6] = ["WatchID", "ClientIP", "UserID", "TraficSourceID", "URLHash", "RefererHash"];

/// A column as a one-row list, as corgi's driver builds it.
fn column(dir: &Path, name: &str) -> Value {
    let one_row = |v: Value| Value::List(vec![v.len()].into(), Box::new(v));
    let numbers = dir.join(format!("{name}.u64"));
    if numbers.exists() {
        let flip = if SIGN_FLIPPED.contains(&name) { 1 << 63 } else { 0 };
        return one_row(Value::i64(read_u64s(&numbers).into_iter().map(|x| (x ^ flip) as i64).collect()));
    }
    let ends: Vec<usize> = read_u64s(&dir.join(format!("{name}.ends"))).into_iter().map(|e| e as usize).collect();
    let bytes = std::fs::read(dir.join(format!("{name}.bytes"))).unwrap();
    one_row(Value::List(ends.into(), Box::new(Value::u8(bytes))))
}

fn best(mut f: impl FnMut()) -> Duration {
    let (mut best, start, mut runs) = (Duration::MAX, Instant::now(), 0);
    while runs < 3 || (start.elapsed() < Duration::from_millis(1500) && runs < 50) {
        let t = Instant::now();
        f();
        best = best.min(t.elapsed());
        runs += 1;
    }
    best
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let check = args.iter().any(|a| a == "--check");
    let names: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();
    let dir = PathBuf::from(std::env::var_os("CORGI_CLICKBENCH").expect("set CORGI_CLICKBENCH"));
    let qdir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../corgi/algorithms/clickbench");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&qdir).unwrap().map(|e| e.unwrap().path()).collect();
    files.retain(|p| p.extension().is_some_and(|e| e == "col"));
    files.sort();
    let mut cache: HashMap<String, Value> = HashMap::new();
    println!("| query | corgi ms | flat ms | flat / corgi | result |\n|---|---:|---:|---:|---|");
    for p in files {
        let name = p.file_stem().unwrap().to_string_lossy().into_owned();
        if !names.is_empty() && !names.iter().any(|n| name.contains(n.as_str())) { continue; }
        let src = std::fs::read_to_string(&p).unwrap();
        let columns: Vec<String> = src.lines().find_map(|l| l.strip_prefix("# columns:")).unwrap().split_whitespace().map(String::from).collect();
        let cols: Vec<Value> = columns.iter().map(|c| cache.entry(c.clone()).or_insert_with(|| column(&dir, c)).clone()).collect();
        let input = if cols.len() == 1 { cols.into_iter().next().unwrap() } else { Value::Prod(cols) };
        let g = corgi::optimize(&corgi::parse_ml(&src).unwrap_or_else(|e| panic!("{name}: {e}")));
        let prog = match translate(&g) {
            Ok(prog) => prog,
            Err(op) => { println!("| {name} | | | | unsupported: {op} |"); continue; }
        };
        // corgi's side is its reference evaluator, which `corgi::eval_graph` no longer is.
        let cp = |x: Value| corgi::reference::eval_graph(&g, x);
        let want = cp(input.clone());
        let mut ev = Eval::default();
        let run_flat = |ev: &mut Eval| {
            let mut h = Heap::new();
            let v = view(&mut h, &input);
            let out = ev.run(&mut h, &prog, v);
            h.flat_all(&out);
            h.plain(&out)
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run_flat(&mut ev))) {
            Err(_) => { println!("| {name} | | | | **flat panicked** |"); continue; }
            Ok(got) if got != plain(&want) => { println!("| {name} | | | | **flat differs** |"); continue; }
            Ok(_) => {}
        }
        if check { println!("| {name} | | | | ok |"); continue; }
        if args.iter().any(|a| a == "--split") {
            // Where a flat run's time goes, best of 20: the view, the program, the readout, the drop.
            let mut b = [Duration::MAX; 5];
            for _ in 0..20 {
                let t0 = Instant::now();
                let mut h = Heap::new();
                let v = view(&mut h, &input);
                let t1 = Instant::now();
                let out = ev.run(&mut h, &prog, v);
                let t2 = Instant::now();
                h.flat_all(&out);
                let p = h.plain(&out);
                let t3 = Instant::now();
                drop(h);
                let t4 = Instant::now();
                black_box(p);
                let c0 = Instant::now();
                black_box(cp(input.clone()));
                let c1 = Instant::now();
                for (k, d) in [t1 - t0, t2 - t1, t3 - t2, t4 - t3, c1 - c0].into_iter().enumerate() { b[k] = b[k].min(d); }
            }
            let ms = |d: Duration| d.as_secs_f64() * 1e3;
            println!("{name}: view {:.3}, run {:.3}, readout {:.3}, drop {:.3} ms; corgi {:.3} ms", ms(b[0]), ms(b[1]), ms(b[2]), ms(b[3]), ms(b[4]));
            continue;
        }
        if args.iter().any(|a| a == "--profile") {
            let mut ev = Eval::profiled();
            black_box(run_flat(&mut ev));
            #[cfg(feature = "cprofile")]
            {
                corgi::explain::profile::reset();
                black_box(cp(input.clone()));
                println!("\n{name}, corgi time per op:");
                for (op, n, t) in corgi::explain::profile::report().iter().take(10) { println!("  {:>9.3} ms  {n:>5} runs  {op}", t.as_secs_f64() * 1e3); }
            }
            println!("\n{name}, flat time per op:");
            for (op, n, t) in ev.report().iter().take(40) { println!("  {:>9.3} ms  {n:>5} runs  {op}", t.as_secs_f64() * 1e3); }
            continue;
        }
        let only = std::env::var("CF_ONLY").unwrap_or_default();
        let tc = if only == "flat" { Duration::from_nanos(1) } else { best(|| { black_box(cp(black_box(input.clone()))); }) };
        let tf = if only == "corgi" { Duration::from_nanos(1) } else { best(|| { black_box(run_flat(&mut ev)); }) };
        let ms = |t: Duration| t.as_secs_f64() * 1e3;
        println!("| {name} | {:.2} | {:.2} | {:.2} | ok |", ms(tc), ms(tf), tf.as_secs_f64() / tc.as_secs_f64());
    }
}
