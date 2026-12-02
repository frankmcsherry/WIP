//! Whole programs against corgi: corgi's algorithm corpus (`algorithms/*.col`), with the inputs its
//! benchmark generates. The benchmark's case files are compiled in unchanged; only `run_case` is
//! replaced, with one that checks corgi against the reference, translates the optimized graph into
//! a flat program, checks the flat result against corgi's, and times both.
//!
//! `corpus` runs every case at 65,536 rows; `corpus NAME ..` the cases whose name contains a NAME;
//! `--programs` instead runs corgi's `programs/*.col`, checking results only.
//! `--rows N` sets the rows; `--check` skips the timing; `--profile` prints each engine's time per
//! op for one run (corgi's needs `--features cprofile`).

/// The benchmark's shared helpers, as written (its own `run_case` is unused here).
#[allow(dead_code, unexpected_cfgs)]
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/common.rs"]
mod bench_common;

#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/common_data.rs"]
mod common_data;

/// What the case files import as `crate::common`: the benchmark's helpers, and this `run_case`.
mod common {
    pub use crate::bench_common::{bytes_col, int_lists, Cfg, Rng};
    use corgi_flat::bridge::{plain, to_flat, translate};
    use corgi::{Program, Value};
    use corgi_flat::eval::Eval;
    use corgi_flat::heap::Heap;
    use std::time::Instant;

    /// Best time in seconds of `f` over at least 3 runs and about 0.3 s; `setup` is untimed.
    fn best<S>(mut setup: impl FnMut() -> S, mut f: impl FnMut(S)) -> f64 {
        let (mut best, start, mut runs) = (f64::MAX, Instant::now(), 0);
        while runs < 3 || (start.elapsed().as_secs_f64() < 0.3 && runs < 1000) {
            let s = setup();
            let t = Instant::now();
            f(s);
            best = best.min(t.elapsed().as_secs_f64());
            runs += 1;
        }
        best
    }

    /// Each engine's ops by own time, side by side, for one run of the program.
    fn profile(name: &str, rows: usize, p: &Program, prog: &corgi_flat::eval::Program, input: &Value) {
        #[cfg(feature = "cprofile")]
        let corgi: Vec<(String, u64, std::time::Duration)> = {
            corgi::explain::profile::reset();
            std::hint::black_box(p.run(input.clone()));
            corgi::explain::profile::report()
        };
        #[cfg(not(feature = "cprofile"))]
        let corgi: Vec<(String, u64, std::time::Duration)> = { let _ = p; Vec::new() };
        let mut ev = Eval::profiled();
        let mut h = Heap::new();
        let v = to_flat(&mut h, input);
        let out = ev.run(&mut h, prog, v);
        h.flat(&out);
        let flat = ev.report();
        let per = |t: std::time::Duration| t.as_nanos() as f64 / rows as f64;
        let total = |r: &[(String, u64, std::time::Duration)]| r.iter().map(|x| per(x.2)).sum::<f64>();
        println!("\n**{name}**: corgi {:.0} ns/row, flat {:.0} ns/row (own time per op)\n", total(&corgi), total(&flat));
        println!("| corgi op | ns/row | flat op | ns/row |\n|---|---:|---|---:|");
        for i in 0..12.min(corgi.len().max(flat.len())) {
            let c = corgi.get(i).map_or(String::from("| | "), |r| format!("| {} | {:.1} ", r.0, per(r.2)));
            let f = flat.get(i).map_or(String::from("| | "), |r| format!("| {} | {:.1} ", r.0, per(r.2)));
            println!("{c}{f}|");
        }
    }

    pub fn run_case<R>(cfg: &Cfg, name: &str, _what: &str, src: &str, input: Value, expected: Value, _rust: impl FnMut() -> R) {
        if !cfg.names.is_empty() && !cfg.names.iter().any(|n| name.contains(n.as_str())) { return; }
        let rows = input.len();
        let g = corgi::optimize(&corgi::parse_ml(src).unwrap_or_else(|e| panic!("{name}: {e}")));
        let p = Program::from_graph(g.clone());
        if p.run(input.clone()) != expected { println!("| {name} | corgi disagrees with the reference | | | |"); return; }
        let prog = match translate(&g) {
            Ok(prog) => prog,
            Err(op) => { println!("| {name} | unsupported: {op} | | | |"); return; }
        };
        let mut ev = Eval::default();
        let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut h = Heap::new();
            let v = to_flat(&mut h, &input);
            let out = ev.run(&mut h, &prog, v);
            h.flat(&out);
            h.plain(&out)
        }));
        match got {
            Err(_) => { println!("| {name} | **flat panicked** | | | |"); return; }
            Ok(got) if got != plain(&expected) => { println!("| {name} | **flat differs** | | | |"); return; }
            Ok(_) => {}
        }
        if cfg.check { println!("| {name} | ok | | | |"); return; }
        if cfg.profile { profile(name, rows, &p, &prog, &input); return; }
        let tc = best(|| input.clone(), |i| { std::hint::black_box(p.run(i)); });
        let tf = best(
            || { let mut h = Heap::new(); let v = to_flat(&mut h, &input); (h, v) },
            |(mut h, v)| { let out = ev.run(&mut h, &prog, v); h.flat(&out); std::hint::black_box(&h); },
        );
        let per = |t: f64| t * 1e9 / rows as f64;
        println!("| {name} | ok | {:.1} | {:.1} | {:.2} |", per(tc), per(tf), tf / tc);
    }
}

#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/balanced_brackets.rs"] mod balanced_brackets;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/base64_encode.rs"] mod base64_encode;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/days_from_civil.rs"] mod days_from_civil;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/gcd.rs"] mod gcd;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/group_aggregate.rs"] mod group_aggregate;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/histogram.rs"] mod histogram;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/horner.rs"] mod horner;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/interval_merge.rs"] mod interval_merge;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/ipv4_parse.rs"] mod ipv4_parse;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/jaccard_sets.rs"] mod jaccard_sets;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/jaro_winkler.rs"] mod jaro_winkler;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/kadane.rs"] mod kadane;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/levenshtein.rs"] mod levenshtein;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/linear_regression.rs"] mod linear_regression;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/luhn.rs"] mod luhn;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/median_percentile.rs"] mod median_percentile;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/mode.rs"] mod mode;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/moving_average.rs"] mod moving_average;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/normalize_whitespace.rs"] mod normalize_whitespace;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/query_param.rs"] mod query_param;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/run_length_encode.rs"] mod run_length_encode;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/sessionize.rs"] mod sessionize;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/sort_pairs.rs"] mod sort_pairs;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/soundex.rs"] mod soundex;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/text_misc.rs"] mod text_misc;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/top_k.rs"] mod top_k;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/trigram_similarity.rs"] mod trigram_similarity;
#[path = "../../vendor/corgi-6131694/corgi/benches/algorithms/two_sum.rs"] mod two_sum;

use common::Cfg;

const FAMILIES: &[fn(&Cfg)] = &[
    balanced_brackets::run, base64_encode::run, days_from_civil::run, gcd::run, group_aggregate::run,
    histogram::run, horner::run, interval_merge::run, ipv4_parse::run, jaccard_sets::run,
    jaro_winkler::run, kadane::run, levenshtein::run, linear_regression::run, luhn::run,
    median_percentile::run, mode::run, moving_average::run, normalize_whitespace::run,
    query_param::run, run_length_encode::run, sessionize::run, sort_pairs::run, soundex::run,
    text_misc::run, top_k::run, trigram_similarity::run, two_sum::run,
];

#[cfg(feature = "mi")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |f: &str| args.iter().position(|a| a == f).map(|i| args[i + 1].parse::<usize>().expect("a number"));
    let names: Vec<String> = args.iter().filter(|a| !a.starts_with("--") && a.parse::<usize>().is_err()).cloned().collect();
    let check = args.iter().any(|a| a == "--check");
    let profile = args.iter().any(|a| a == "--profile");
    let cfg = Cfg { rows: arg("--rows").unwrap_or(1 << 16), check, explain: false, profile, optimize: true, scale: 1, names };
    if std::env::var("CONFORM_DEBUG").is_err() { std::panic::set_hook(Box::new(|_| {})); }
    if args.iter().any(|a| a == "--programs") { return programs(); }
    println!("| program | result | corgi ns/row | flat ns/row | flat / corgi |");
    println!("|---|---|---:|---:|---:|");
    for run in FAMILIES { run(&cfg); }
}

/// corgi's `programs/*.col`: small programs that generate their own data from a seed `n`. Each is
/// run by both engines on its seed and the results compared (no timing: the inputs are one row).
fn programs() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/vendor/corgi-6131694/corgi/programs");
    let mut files: Vec<_> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|e| e == "col")).collect();
    files.sort();
    let (mut ok, mut bad) = (0, 0);
    println!("| program | result |\n|---|---|");
    for path in files {
        let name = path.file_stem().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&path).unwrap();
        let mut n = 8i64;
        let mut src = String::new();
        for line in text.lines() {
            if let Some(r) = line.strip_prefix("# n =") { n = r.trim().parse().unwrap(); }
            else if !line.trim_start().starts_with('#') { src.push_str(line.trim()); src.push(' '); }
        }
        let g = corgi::optimize(&corgi::parse_ml(&src).unwrap_or_else(|e| panic!("{name}: {e}")));
        let input = corgi::Value::i64(vec![n]);
        let expect = corgi_flat::bridge::plain(&corgi::eval_graph(&g, input.clone()));
        let result = match corgi_flat::bridge::translate(&g) {
            Err(op) => format!("unsupported: {op}"),
            Ok(prog) => match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut h = corgi_flat::heap::Heap::new();
                let v = corgi_flat::bridge::to_flat(&mut h, &input);
                let out = corgi_flat::eval::Eval::default().run(&mut h, &prog, v);
                h.flat(&out);
                h.plain(&out)
            })) {
                Err(_) => "**flat panicked**".into(),
                Ok(got) if got != expect => "**flat differs**".into(),
                Ok(_) => "ok".into(),
            },
        };
        if result == "ok" { ok += 1 } else { bad += 1; println!("| {name} | {result} |"); }
    }
    println!("\n{ok} match, {bad} do not");
}
