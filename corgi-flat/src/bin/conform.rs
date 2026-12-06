//! Differential checks against corgi: each case is a corgi program (ML text) and an input shape.
//! The program is parsed and optimized by corgi, translated op by op into a flat program, and
//! both run on the same random inputs; their results are compared as plain vectors. A case whose
//! program uses an op the flat evaluator lacks reports which op.
//!
//! `conform` runs every case; `conform NAME` runs the cases whose name contains NAME;
//! `conform --time` also times both at 65,536 rows.

use corgi::flat::bridge::{plain, to_corgi, to_flat, translate, view};
use corgi::{Shape, Value};
use corgi::flat::eval::Eval;
use corgi::flat::heap::Heap;
use std::time::Instant;

// ---- values ----------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn below(&mut self, n: u64) -> u64 { self.next() % n }
}

/// A random corgi value of `shape` with `rows` rows. Integers are small, so equal keys repeat.
fn random(rng: &mut Rng, shape: &Shape, rows: usize) -> Value {
    match shape {
        Shape::Int => Value::i64((0..rows).map(|_| rng.below(11) as i64 - 5).collect()),
        Shape::Float => Value::f64((0..rows).map(|_| (rng.below(2001) as f64 - 1000.0) / 8.0).collect()),
        Shape::Unit => Value::Unit(rows),
        Shape::Prod(ss) if ss.is_empty() => Value::Unit(rows),
        Shape::Prod(ss) => Value::Prod(ss.iter().map(|s| random(rng, s, rows)).collect()),
        Shape::List(s) => {
            let mut ends = Vec::with_capacity(rows);
            let mut total = 0;
            for _ in 0..rows { total += rng.below(5) as usize; ends.push(total); }
            Value::List(corgi::Bounds::offsets(ends), Box::new(random(rng, s, total)))
        }
        Shape::Sum(ss) => {
            let tags: Vec<usize> = (0..rows).map(|_| rng.below(ss.len() as u64) as usize).collect();
            let lanes = ss.iter().enumerate().map(|(l, s)| random(rng, s, tags.iter().filter(|&&t| t == l).count())).collect();
            Value::sum(tags, lanes)
        }
        Shape::Ref(_) => panic!("no random references"),
    }
}

// ---- cases -----------------------------------------------------------------------------------

fn ints() -> Shape { Shape::Int }
fn list(s: Shape) -> Shape { Shape::List(Box::new(s)) }
fn pair(a: Shape, b: Shape) -> Shape { Shape::Prod(vec![a, b]) }

fn floats() -> Shape { Shape::Float }
fn triple(a: Shape, b: Shape, c: Shape) -> Shape { Shape::Prod(vec![a, b, c]) }
fn sum2(a: Shape, b: Shape) -> Shape { Shape::Sum(vec![a, b]) }
fn text() -> Shape { list(ints()) }

fn cases() -> Vec<(&'static str, &'static str, Shape)> {
    let ii = || pair(ints(), ints());
    vec![
        // families 1 and 6: headers and the evaluator
        ("field", "input.1", pair(ints(), list(ints()))),
        ("ref-clone", "input map (x -> x ref) map (x -> x clone)", list(list(ints()))),
        ("unit", "input unit", ints()),
        // `eq` and `ne` with a constant list, which corgi's optimizer makes `ListImm`.
        ("list-imm-eq", "(input, [1]) eq", list(ints())),
        ("list-imm-ne", "([0, -2], input) ne", list(ints())),
        ("list-imm-empty", "(input, [] : List(int)) eq", list(ints())),
        ("list-imm-text", "(input, \"ab\") eq", text()),
        ("list-imm-float", "(input, [0.5]) eq", list(floats())),
        ("lit", "(input, 7)", ints()),
        ("enlist", "input enlist", ints()),
        ("zip", "(input.0, input.1) zip", pair(list(ints()), list(ints()))),
        ("transpose", "input transpose", list(ii())),
        ("cap-list", "(input.0, input.1) cap_list", pair(ints(), list(ints()))),
        ("inject", "enum N = I int | F float in input inject I", ints()),
        ("map", "input map (x -> ((x, 3) mul, 1) add)", list(ints())),
        ("map-tuple", "input map ((a, b) -> (b, a))", list(ii())),
        ("fold", "let (s, xs) = input in (s, xs) fold ((acc, x) -> (acc, x) add)", pair(ints(), list(ints()))),
        ("fold-pair", "let (s, xs) = input in ((s, 0), xs) fold ((acc, x) -> ((acc.0, x) add, (acc.1, 1) add))", pair(ints(), list(ints()))),
        ("foldscan", "let (s, xs) = input in (s, xs) foldscan ((acc, x) -> ((acc, x) add, (acc, x) mul))", pair(ints(), list(ints()))),
        ("match", "input match (0 (x -> (x, 1) add), 1 (x -> (x, 2) mul))", sum2(ints(), ints())),
        ("map-variant", "input map_variant 1 (h -> (h, 100) add)", sum2(ints(), ints())),
        // family 2: moving data
        ("gather", "(input.0, input.1) gather", pair(ints(), list(ints()))),
        ("gather-list", "(input.0, input.1) gather", pair(list(ints()), list(text()))),
        ("filter", "input map (x -> ((x, 0) gt, x)) filter", list(ints())),
        ("cut", "input map (x -> ((x, 0) eq, x)) cut", list(ints())),
        ("chunk", "input chunk 2", list(ints())),
        ("flatten", "input flatten", list(list(ints()))),
        ("append", "(input.0, input.1) append", pair(list(ints()), list(ints()))),
        ("select", "(input.0, input.1, input.2) select", triple(ints(), ints(), ints())),
        ("select-imm", "((input, 0) gt, input, 0) select", ints()),
        ("branch", "(input, (input, 0) gt) branch 2", ints()),
        ("unwrap", "input unwrap", sum2(ints(), ints())),
        // family 3: element-wise
        ("add", "(input.0, input.1) add", ii()),
        ("sub", "(input.0, input.1) sub", ii()),
        ("mul", "(input.0, input.1) mul", ii()),
        ("div", "(input.0, input.1) div", ii()),
        ("rem", "(input.0, input.1) rem", ii()),
        ("add-imm", "(input, 3) add", ints()),
        ("sub-imm", "(input, 3) sub", ints()),
        ("imm-sub", "(3, input) sub", ints()),
        ("div-imm", "(input, 3) div", ints()),
        ("rem-imm", "(input, 3) rem", ints()),
        ("neg", "input neg", ints()),
        ("min", "(input.0, input.1) min", ii()),
        ("max-imm", "(input, 0) max", ints()),
        ("eq", "(input.0, input.1) eq", ii()),
        ("lt-imm", "(input, 0) lt", ints()),
        ("ge", "(input.0, input.1) ge", ii()),
        ("eq-pairs", "(input.0, input.1) eq", pair(ii(), ii())),
        ("lt-lists", "(input.0, input.1) lt", pair(text(), text())),
        ("and", "(input.0, input.1) and", ii()),
        ("xor", "(input.0, input.1) xor", ii()),
        ("shr", "input shr_b64 1", ints()),
        ("float-add", "(input.0, input.1) add", pair(floats(), floats())),
        ("float-div", "(input.0, input.1) div", pair(floats(), floats())),
        ("to-float", "input to_float", ints()),
        // family 4: per list row
        ("len", "input len", list(ints())),
        ("range", "(input.0, input.1) range", ii()),
        ("iota", "input iota", ints()),
        ("fold-add", "input fold_add", list(ints())),
        ("fold-min", "input fold_min", list(ints())),
        ("fold-max", "input fold_max", list(ints())),
        ("fold-any", "input map (x -> (x, 0) gt) fold_any", list(ints())),
        ("scan-add", "input scan_add", list(ints())),
        ("scan-max", "input scan_max", list(ints())),
        ("split", "input split \"0\"", text()),
        // family 5: order
        ("sort-by", "input sort_by", list(ii())),
        ("sort", "input sort", list(ints())),
        ("sort-text", "input sort", list(text())),
        ("sort-limit", "input sort_limit 3", list(ints())),
        ("dedup", "input dedup", list(ints())),
        ("group", "input group", list(ii())),
        ("adjacent", "input adjacent", list(ints())),
        ("find", "let (n, h) = input in (n, h sort) find", pair(list(ints()), list(ints()))),
        ("hash", "input hash", ii()),
        ("parse-int", "input parse_int", text()),
        ("sort-sums", "input sort", list(sum2(ints(), list(ints())))),
        ("sort-nested", "input sort", list(list(ii()))),
        ("find-sums", "let (n, h) = input in (n, h sort) find", pair(list(sum2(ints(), ints())), list(sum2(ints(), ints())))),
        ("gather-sum-positions", "(input.0, input.1) gather", pair(sum2(ints(), ii()), list(ints()))),
        ("unweave", "input unweave", list(sum2(ints(), list(ints())))),
        ("cap-sum", "(input.0, input.1) cap_sum match (0 ((c, a) -> (c, a) add), 1 ((c, b) -> (c, b) sub))", pair(ints(), sum2(ints(), ints()))),
        ("cap-sum-strip", "(input.0, input.1) cap_sum map_variant 0 (p -> p.1) map_variant 1 (p -> p.1)", pair(list(ints()), sum2(ints(), list(ints())))),
        ("cap-sum-branch", "(input.0, (input.1, (input.1, 0) gt) branch 2) cap_sum", pair(list(ints()), ints())),
        ("gather-range", "((input.0, input.1) range, input.2) gather", triple(ints(), ints(), list(ints()))),
        ("hash-group", "input map (w -> (w, ())) hash_group map ((k, rows) -> (k clone, rows len)) sort", list(ints())),
    ]
}

/// Run one case: Ok(rows checked), or the reason it was not run or did not match.
fn check(name: &str, src: &str, shape: &Shape, time: bool) -> Result<String, String> {
    let g = corgi::parse_ml(src).map_err(|e| format!("parse: {e}"))?;
    let g = corgi::optimize(&g);
    let prog = translate(&g).map_err(|op| format!("unsupported: {op}"))?;
    // Typed as corgi types it, by running on zero rows: the same output type.
    let typed = Eval::default().shape_of(&prog, &corgi::flat::bridge::flat_shape(shape)).map_err(|e| format!("flat type error: {}", e.0))?;
    let want = corgi::reference::shape_of(&g, shape).map_err(|e| format!("corgi type error: {e}"))?;
    if !corgi::flat::bridge::flat_shape(&want).same_type(&typed) { return Err(format!("types differ: corgi {want}, flat {typed:?}")); }
    let mut rng = Rng(0x9e3779b97f4a7c15 ^ name.len() as u64);
    for rows in [0usize, 1, 7, 100] {
        let input = random(&mut rng, shape, rows);
        let want = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| corgi::reference::eval_graph(&g, input.clone())))
            .map_err(|_| "corgi panicked".to_string())?;
        let expect = plain(&want);
        let mut h = Heap::new();
        let v = to_flat(&mut h, &input);
        let (got, back) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let out = Eval::default().run(&mut h, &prog, v);
            h.flat(&out);
            (h.plain(&out), to_corgi(&mut h, &out))
        })).map_err(|_| format!("flat panicked at {rows} rows"))?;
        if got != expect { return Err(format!("differs at {rows} rows: corgi {expect:?}, flat {got:?}").chars().take(400).collect()); }
        // The result read back as a corgi value, and the input borrowed and read back, are corgi's.
        if back != want { return Err(format!("to_corgi differs at {rows} rows: corgi {want:?}, flat {back:?}").chars().take(400).collect()); }
        let mut h = Heap::new();
        let v = view(&mut h, &input);
        if to_corgi(&mut h, &v) != input { return Err(format!("view and to_corgi do not round-trip at {rows} rows")); }
    }
    if !time { return Ok("ok".into()); }
    let rows = 65_536;
    let input = random(&mut rng, shape, rows);
    let (mut tc, mut tf) = (f64::MAX, f64::MAX);
    let mut ev = Eval::default();
    let reps: usize = std::env::var("CONFORM_REPS").ok().and_then(|r| r.parse().ok()).unwrap_or(5);
    for _ in 0..reps {
        let i = input.clone();
        let t = Instant::now();
        let out = corgi::reference::eval_graph(&g, i);
        tc = tc.min(t.elapsed().as_secs_f64());
        drop(out);
        let mut h = Heap::new();
        let v = to_flat(&mut h, &input);
        let t = Instant::now();
        let out = ev.run(&mut h, &prog, v);
        h.flat(&out);
        tf = tf.min(t.elapsed().as_secs_f64());
    }
    Ok(format!("ok | {:.1} | {:.1} | {:.2}", tc * 1e9 / rows as f64, tf * 1e9 / rows as f64, tf / tc))
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let time = args.iter().any(|a| a == "--time");
    let filter = args.iter().find(|a| !a.starts_with("--")).cloned();
    if std::env::var("CONFORM_DEBUG").is_err() { std::panic::set_hook(Box::new(|_| {})); }
    let (mut ok, mut bad, mut missing) = (0, 0, 0);
    println!("| case | result{} |", if time { " | corgi ns/row | flat ns/row | flat / corgi" } else { "" });
    println!("|---|---{}|", if time { "|---:|---:|---:" } else { "" });
    for (name, src, shape) in cases() {
        if filter.as_ref().is_some_and(|f| !name.contains(f.as_str())) { continue; }
        match check(name, src, &shape, time) {
            Ok(r) => { ok += 1; println!("| {name} | {r} |"); }
            Err(e) if e.starts_with("unsupported") => { missing += 1; println!("| {name} | {e} |"); }
            Err(e) => { bad += 1; println!("| {name} | **{e}** |"); }
        }
    }
    println!("\n{ok} match, {bad} differ or fail, {missing} use an op not yet in the flat evaluator");
}
