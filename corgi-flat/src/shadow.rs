//! Shadow execution inside a host such as DDIR: when `FLAT_SHADOW=<file>` is set, each call runs
//! corgi's reference evaluator (`corgi::reference`) and returns its answer, and also runs the flat
//! engine on the same input, compares the two results, and times both. Unset, a call is corgi's
//! own, which is the flat engine. The table of calls is written to `<file>` as
//! it grows, most corgi time first.
//!
//! A host switches by importing from here instead of from corgi: [`eval_graph`] and [`hash`].
//! `FLAT_SHADOW_SAMPLE=<n>` (default 300) bounds how many calls of each kind and shape
//! the flat engine runs; corgi's time is kept for all calls and for the sampled ones apart.


use corgi::flat::bridge::{to_corgi, translate, view};
use corgi::flat::eval::{Eval, Program};
use corgi::flat::heap::Heap;
use corgi::{Graph, NumOp, Op, OpLike, Value};
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// One kind of call on one shape (or one graph): what it cost each engine, and how they agreed.
#[derive(Default)]
struct Row {
    calls: u64,
    rows: u64,
    corgi: Duration,
    /// The calls the flat engine also ran, and corgi's and flat's time on just those.
    sampled: u64,
    corgi_sampled: Duration,
    flat: Duration,
    differ: u64,
    panicked: u64,
    /// Why the flat engine did not run, when it could not.
    unsupported: Option<String>,
}

#[derive(Default)]
struct State {
    rows: HashMap<(String, String), Row>,
    /// Each graph seen, by address: its label, its explanation, and its translation.
    graphs: HashMap<usize, (String, String, Result<Program, String>)>,
    flushed: Option<Instant>,
}

fn state() -> &'static Mutex<State> {
    static S: OnceLock<Mutex<State>> = OnceLock::new();
    S.get_or_init(Default::default)
}

fn path() -> Option<&'static str> {
    static P: OnceLock<Option<String>> = OnceLock::new();
    P.get_or_init(|| std::env::var("FLAT_SHADOW").ok()).as_deref()
}

fn sample() -> u64 {
    static N: OnceLock<u64> = OnceLock::new();
    *N.get_or_init(|| std::env::var("FLAT_SHADOW_SAMPLE").ok().and_then(|s| s.parse().ok()).unwrap_or(300))
}

/// A short form of a value's shape, for the table.
fn shape(v: &Value) -> String {
    let s = format!("{:?}", corgi::shape_of_value(v));
    if s.len() > 80 { format!("{}…", &s[..80]) } else { s }
}

/// Whether this call of `(op, key)` should also run the flat engine.
fn sampled(op: &str, key: &str) -> bool {
    let st = state().lock().unwrap();
    st.rows.get(&(op.to_string(), key.to_string())).is_none_or(|r| r.sampled < sample() && r.unsupported.is_none())
}

/// Record one call. `flat` is the flat engine's time and whether it agreed, or why it did not run.
fn record(op: &str, key: String, rows: usize, corgi: Duration, flat: Option<Result<(Duration, bool), String>>) {
    let mut st = state().lock().unwrap();
    let r = st.rows.entry((op.to_string(), key)).or_default();
    r.calls += 1;
    r.rows += rows as u64;
    r.corgi += corgi;
    match flat {
        Some(Ok((t, agree))) => { r.sampled += 1; r.corgi_sampled += corgi; r.flat += t; if !agree { r.differ += 1; } }
        Some(Err(why)) if why == "panicked" => { r.sampled += 1; r.corgi_sampled += corgi; r.panicked += 1; }
        Some(Err(why)) => r.unsupported = Some(why),
        None => {}
    }
    if st.flushed.is_none_or(|t| t.elapsed() > Duration::from_secs(1)) {
        st.flushed = Some(Instant::now());
        write(&st);
    }
}

/// Write the table now (also done at most once a second as calls arrive).
pub fn flush() {
    if path().is_some() { write(&state().lock().unwrap()); }
}

fn write(st: &State) {
    let Some(p) = path() else { return };
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    let mut rows: Vec<_> = st.rows.iter().collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.1.corgi));
    let mut s = String::from("| op | key | calls | rows | corgi ms | sampled | corgi ms (sampled) | flat ms (sampled) | flat / corgi | result |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---|\n");
    for ((op, key), r) in &rows {
        let ratio = if r.flat > Duration::ZERO && r.corgi_sampled > Duration::ZERO { format!("{:.2}", r.flat.as_secs_f64() / r.corgi_sampled.as_secs_f64()) } else { String::new() };
        let result = match (&r.unsupported, r.differ, r.panicked) {
            (Some(why), ..) => format!("unsupported: {why}"),
            (None, 0, 0) if r.sampled > 0 => "ok".into(),
            (None, 0, 0) => "corgi only".into(),
            (None, d, p) => format!("**{d} differ, {p} panicked**"),
        };
        s += &format!("| {op} | {key} | {} | {} | {:.1} | {} | {:.1} | {:.1} | {ratio} | {result} |\n", r.calls, r.rows, ms(r.corgi), r.sampled, ms(r.corgi_sampled), ms(r.flat));
    }
    s += "\n## Graphs\n";
    let mut gs: Vec<_> = st.graphs.values().collect();
    gs.sort_by(|a, b| a.0.cmp(&b.0));
    for (label, text, _) in gs { s += &format!("\n### {label}\n```\n{}\n```\n", text.trim_end()); }
    let _ = std::fs::write(p, s);
}

/// Run `f` on the flat engine, timing only `f`; a panic is reported as one.
fn flat_run<T>(f: impl FnOnce() -> (Duration, T)) -> Result<(Duration, T), String> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|_| "panicked".to_string())
}

/// `corgi::eval_graph`, shadowed.
pub fn eval_graph(g: &Graph<NumOp>, v: Value) -> Value {
    if path().is_none() { return corgi::eval_graph(g, v); }
    let id = g as *const _ as usize;
    let label = {
        let mut st = state().lock().unwrap();
        let n = st.graphs.len();
        st.graphs.entry(id).or_insert_with(|| (format!("g{n}"), corgi::explain::explain(g), translate(g))).0.clone()
    };
    let rows = v.len();
    let shadow = sampled("eval", &label).then(|| v.clone());
    let t = Instant::now();
    let out = corgi::reference::eval_graph(g, v);
    let tc = t.elapsed();
    let flat = shadow.map(|input| {
        let prog = match &state().lock().unwrap().graphs[&id].2 { Ok(p) => p.clone(), Err(op) => return Err(op.to_string()) };
        flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let x = view(&mut h, &input);
            let o = Eval::default().run(&mut h, &prog, x);
            // Resolved throughout, as corgi's result is; read back as a corgi value untimed.
            h.flat_all(&o);
            let tf = t.elapsed();
            (tf, to_corgi(&mut h, &o))
        }).map(|(tf, got)| (tf, got == NumOp::Core(Op::Clone).eval(out.clone()).unwrap()))
    });
    record("eval", label, rows, tc, flat);
    out
}

/// `corgi::hash`, shadowed.
pub fn hash(v: &Value) -> Vec<u64> {
    if path().is_none() { return corgi::hash(v); }
    let key = shape(v);
    let go = sampled("hash", &key);
    let t = Instant::now();
    let out = corgi::hash(v);
    let tc = t.elapsed();
    let flat = go.then(|| flat_run(|| {
        let mut h = Heap::new();
        // The columns are borrowed, not copied (`bridge::view`), and that is timed.
        let t = Instant::now();
        let x = view(&mut h, v);
        let o = h.hash_rows(x);
        let tf = t.elapsed();
        (tf, h.ints(&o).iter().map(|&w| w as u64).collect::<Vec<_>>())
    }).map(|(tf, got)| (tf, got == out)));
    record("hash", key, v.len(), tc, flat);
    out
}
