//! ClickBench's queries written in corgi, checked against DuckDB's answers and timed against DuckDB.
//!
//!   python3 benches/clickbench/prepare.py DIR hits_0.parquet      # the data, DuckDB's answers and times
//!   CORGI_CLICKBENCH=DIR cargo bench --bench clickbench [-- NAME ...] [--check]
//!
//! Each query is `algorithms/clickbench/NAME.col`, whose header names the SQL it answers (`# sql:`), the
//! columns it reads (`# columns:`, the program's input in that order) and its output's kinds
//! (`# output:`: `u` or `i` an Int, `f` a Float to four decimals, `g` a Float to twelve significant
//! digits, `s` a string; `[..]` for a list of rows). The whole table is one row: each column is a
//! one-row `List`. `--profile` (with `--features profile`) prints each query's time per op.

#[path = "../../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use corgi::{Program};
use std::collections::HashMap;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

struct Query {
    name: String,
    src: String,
    columns: Vec<String>,
    output: String,
}

fn queries() -> Vec<Query> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("algorithms/clickbench");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir).expect("algorithms/clickbench").map(|e| e.unwrap().path()).collect();
    files.retain(|p| p.extension().is_some_and(|e| e == "col"));
    files.sort();
    files
        .into_iter()
        .map(|p| {
            let src = std::fs::read_to_string(&p).unwrap();
            let header = |key: &str| {
                src.lines().find_map(|l| l.strip_prefix(key)).unwrap_or_else(|| panic!("{}: no `{key}`", p.display())).trim().to_string()
            };
            let columns = header("# columns:").split_whitespace().map(String::from).collect();
            Query { name: p.file_stem().unwrap().to_string_lossy().into_owned(), output: header("# output:"), columns, src }
        })
        .collect()
}

fn read_u64s(path: &Path) -> Vec<u64> {
    let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    bytes.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect()
}

/// the columns `prepare.py` stores with the sign bit flipped (its kind `i`), so their words sort in
/// signed order; flipping it back gives the `i64`.
const SIGN_FLIPPED: [&str; 6] = ["WatchID", "ClientIP", "UserID", "TraficSourceID", "URLHash", "RefererHash"];

/// a column as a one-row list: numbers as `List<Int>`, strings as `List<List<Int>>` (held as bytes).
fn column(dir: &Path, name: &str) -> col::Root {
    let one_row = |v: col::Root| col::list(vec![v.len()], v);
    let numbers = dir.join(format!("{name}.u64"));
    if numbers.exists() {
        let flip = if SIGN_FLIPPED.contains(&name) { 1 << 63 } else { 0 };
        return one_row(col::ints(read_u64s(&numbers).into_iter().map(|x| (x ^ flip) as i64).collect()));
    }
    let ends: Vec<usize> = read_u64s(&dir.join(format!("{name}.ends"))).into_iter().map(|e| e as usize).collect();
    let bytes = std::fs::read(dir.join(format!("{name}.bytes"))).unwrap();
    one_row(col::list(ends, col::bytes(bytes)))
}

/// a column's fields, in the canonical text form `prepare.py` writes DuckDB's answers in.
fn fields(kind: &str, col: corgi::Field) -> Vec<String> {
    let floats = || col.floats();
    match kind {
        "s" => {
            let bytes = col.child(0).unwrap().integers();
            let mut start = 0;
            col.ends().iter().map(|&end| {
                let end = end as usize;
                let s = bytes[start..end].iter().map(|&b| format!("{:02x}", u8::try_from(b).expect("a string byte"))).collect();
                start = end;
                s
            }).collect()
        }
        "u" | "i" => col.integers().iter().map(|x| x.to_string()).collect(),
        "f" => floats().iter().map(|x| format!("{x:.4}")).collect(),
        // as Python's `{:.11e}`: a signed, at least two-digit exponent
        "g" => floats().iter().map(|x| {
            let s = format!("{x:.11e}");
            let (m, e) = s.split_once('e').unwrap();
            let e: i32 = e.parse().unwrap();
            format!("{m}e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs())
        }).collect(),
        other => panic!("unknown output kind {other}"),
    }
}

/// the output as text: one line per row, fields tab-separated. `[k1,k2]` is a list (of the one input
/// row) whose elements are rows; `k1,k2` is one row of fields.
fn canonical(output: &str, v: col::Root) -> String {
    let (list, kinds) = match output.strip_prefix('[').and_then(|o| o.strip_suffix(']')) {
        Some(inner) => (true, inner),
        None => (false, output),
    };
    let kinds: Vec<&str> = kinds.split(',').collect();
    let v = if list { v.root().child(0).unwrap() } else { v.root() };
    let rows = v.len();
    let cols: Vec<_> = if kinds.len() == 1 { vec![v] } else { (0..kinds.len()).map(|i| v.child(i).unwrap()).collect() };
    let cols: Vec<Vec<String>> = kinds.iter().zip(cols).map(|(k, c)| fields(k, c)).collect();
    let mut out = String::new();
    for j in 0..rows {
        let row: Vec<&str> = cols.iter().map(|c| c[j].as_str()).collect();
        out.push_str(&row.join("\t"));
        out.push('\n');
    }
    out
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
    let args: Vec<String> = std::env::args().skip(1).filter(|a| a != "--bench").collect();
    let check = args.iter().any(|a| a == "--check");
    let profile = args.iter().any(|a| a == "--profile");
    let names: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();
    let Some(dir) = std::env::var_os("CORGI_CLICKBENCH").map(PathBuf::from) else {
        println!("clickbench: set CORGI_CLICKBENCH to a directory made by benches/clickbench/prepare.py");
        return;
    };
    let duckdb: HashMap<String, (String, String)> = std::fs::read_to_string(dir.join("duckdb.tsv"))
        .unwrap_or_default()
        .lines()
        .skip(1)
        .filter_map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (f.len() == 3).then(|| (f[0].to_string(), (f[1].to_string(), f[2].to_string())))
        })
        .collect();
    let mut cache: HashMap<String, col::Root> = HashMap::new();
    println!("{:<6} {:>10} {:>12} {:>8} {:>12}", "query", "corgi ms", "duckdb 1t ms", "ratio", "duckdb all ms");
    for q in queries() {
        if !names.is_empty() && !names.iter().any(|n| q.name.contains(n.as_str())) {
            continue;
        }
        let cols: Vec<col::Root> = q.columns.iter().map(|c| cache.entry(c.clone()).or_insert_with(|| column(&dir, c)).clone()).collect();
        let input = if cols.len() == 1 { cols.into_iter().next().unwrap() } else { col::prod(cols) };
        let p = Program::compile_ml(&q.src).unwrap_or_else(|e| panic!("{}: {e}", q.name));
        let got = canonical(&q.output, p.run(input.clone()));
        let want = std::fs::read_to_string(dir.join("expected").join(format!("{}.txt", q.name))).unwrap_or_default();
        if got != want {
            let first = got.lines().zip(want.lines()).position(|(a, b)| a != b);
            println!("{:<6} DIFFERS from DuckDB (corgi {} lines, duckdb {}; first difference at line {first:?})", q.name, got.lines().count(), want.lines().count());
            for (a, b) in got.lines().zip(want.lines()).skip(first.unwrap_or(0)).take(3) {
                println!("       corgi  {a}\n       duckdb {b}");
            }
            continue;
        }
        #[cfg(feature = "profile")]
        if profile {
            let report = p.profile(&input);
            let total: Duration = report.iter().map(|r| r.2).sum();
            println!("== {}: time per op, {:.2} ms in all", q.name, total.as_secs_f64() * 1e3);
            for (op, n, t) in report.iter().take(12) {
                println!("  {:>6.1}%  {:>9.3} ms  {:>7} runs  {op}", 100.0 * t.as_secs_f64() / total.as_secs_f64(), t.as_secs_f64() * 1e3, n);
            }
        }
        #[cfg(not(feature = "profile"))]
        if profile {
            println!("== {}: --profile needs --features profile", q.name);
        }
        if check {
            println!("{:<6} ok", q.name);
            continue;
        }
        let t = best(|| { black_box(p.run(black_box(input.clone()))); });
        let ms = t.as_secs_f64() * 1e3;
        let (d1, dn) = duckdb.get(&q.name).cloned().unwrap_or_default();
        let ratio = d1.parse::<f64>().map(|d| format!("{:.2}x", ms / d)).unwrap_or_default();
        println!("{:<6} {:>10.2} {:>12} {:>8} {:>12}", q.name, ms, d1, ratio, dn);
    }
}
