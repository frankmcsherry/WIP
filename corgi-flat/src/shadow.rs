//! Shadow execution inside a host such as DDIR: each call does exactly what corgi does and returns
//! corgi's answer, and, when `FLAT_SHADOW=<file>` is set, also runs the flat engine on the same
//! input, compares the two results, and times both. The table of calls is written to `<file>` as
//! it grows, most corgi time first.
//!
//! A host switches by importing from here instead of from corgi: [`eval_graph`], [`hash`], and
//! [`arrange`] (corgi's `arrange` module, with the calls the flat engine has shadowed).
//! `compare_at`, one row pair per call, is only counted. `FLAT_SHADOW_SAMPLE=<n>` (default 300) bounds how many calls of each kind and shape
//! the flat engine runs; corgi's time is kept for all calls and for the sampled ones apart.


use corgi::flat::bridge::{to_corgi, translate_with, view};
use corgi::flat::eval::Call;
use corgi::flat::eval::{Eval, Program};
use corgi::flat::heap::{Ends, Heap, V};
use corgi::{Graph, NumOp, Value};
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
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

/// The host's own kernels for its host ops, by name, which flat runs in place of corgi's.
static KERNELS: OnceLock<fn(&str) -> Option<Call>> = OnceLock::new();

/// Give the shadow the host's flat kernels: `lookup` names flat's kernel for each of the host's
/// `call` words. Set once; a graph whose host op has none is reported unsupported.
pub fn set_kernels(lookup: fn(&str) -> Option<Call>) { let _ = KERNELS.set(lookup); }

fn kernels() -> Option<fn(&str) -> Option<Call>> { KERNELS.get().copied() }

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
    let calls = COMPARE_AT.load(Relaxed);
    if calls > 0 { s += &format!("\n`compare_at` (one row pair per call, not timed): {calls} calls\n"); }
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
        st.graphs.entry(id).or_insert_with(|| (format!("g{n}"), corgi::explain::explain(g), translate_with(g, &|name| kernels().and_then(|k| k(name))))).0.clone()
    };
    let rows = v.len();
    let shadow = sampled("eval", &label).then(|| v.clone());
    let t = Instant::now();
    let out = corgi::eval_graph(g, v);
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
        }).map(|(tf, got)| (tf, got == deref(&out)))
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

/// `v` with every reference replaced by the rows it names, as flat's results come back.
fn deref(v: &Value) -> Value {
    match v {
        Value::Prim(_) | Value::Unit(_) => v.clone(),
        Value::Prod(fs) => Value::Prod(fs.iter().map(deref).collect()),
        Value::List(b, xs) => Value::List(b.clone(), Box::new(deref(xs))),
        Value::Sum(t, lanes) => Value::Sum(t.clone(), lanes.iter().map(deref).collect()),
        Value::Ref(arena, rows) => corgi::arrange::gather(&deref(arena), rows),
    }
}

static COMPARE_AT: AtomicU64 = AtomicU64::new(0);

/// corgi's `arrange` module, with the calls the flat engine shadows replaced.
pub mod arrange {
    pub use corgi::arrange::*;
    use super::*;

    pub fn gather(v: &Value, idx: &[usize]) -> Value {
        if path().is_none() { return corgi::arrange::gather(v, idx); }
        let key = shape(v);
        let go = sampled("gather", &key);
        let t = Instant::now();
        let out = corgi::arrange::gather(v, idx);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let x = view(&mut h, v);
            let o = h.gather_copy(&[&x], &vec![0; idx.len()], idx);
            let tf = t.elapsed();
            (tf, to_corgi(&mut h, &o))
        }).map(|(tf, got)| (tf, got == deref(&out))));
        record("gather", key, idx.len(), tc, flat);
        out
    }

    pub fn gather_lanes(srcs: &[Option<&Value>], tags: &[usize], off: &[usize]) -> Value {
        if path().is_none() { return corgi::arrange::gather_lanes(srcs, tags, off); }
        let key = srcs.iter().flatten().next().map_or(String::from("?"), |v| shape(v));
        let go = sampled("gather_lanes", &key) && srcs.iter().all(Option::is_some);
        let t = Instant::now();
        let out = corgi::arrange::gather_lanes(srcs, tags, off);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let xs: Vec<V> = srcs.iter().map(|s| view(&mut h, s.unwrap())).collect();
            let refs: Vec<&V> = xs.iter().collect();
            let o = h.gather_copy(&refs, tags, off);
            let tf = t.elapsed();
            (tf, to_corgi(&mut h, &o))
        }).map(|(tf, got)| (tf, got == deref(&out))));
        record("gather_lanes", key, tags.len(), tc, flat);
        out
    }

    /// Sorted within each run of equal labels. The flat side sorts by the same runs and is
    /// checked for the same permutation and the same runs of equal rows.
    pub fn sort_blocks(labels: &[u64], v: &Value) -> (Vec<usize>, Vec<u64>) {
        if path().is_none() { return corgi::arrange::sort_blocks(labels, v); }
        // The key notes the segments' mean size, as a power of two: it decides which sort runs.
        let segs = 1 + (1..labels.len()).filter(|&i| labels[i] != labels[i - 1]).count();
        let key = format!("{} in segments of ~2^{}", shape(v), (v.len() / segs).max(1).ilog2());
        let go = sampled("sort_blocks", &key);
        let t = Instant::now();
        let out = corgi::arrange::sort_blocks(labels, v);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let n = v.len();
            // No labels is one segment.
            let mut ends: Vec<i64> = (1..labels.len()).filter(|&i| labels[i] != labels[i - 1]).map(|i| i as i64).collect();
            if n > 0 { ends.push(n as i64); }
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let x = view(&mut h, v);
            let (perm, starts) = h.sort_rows(&x, Ends::Col(&ends));
            let tf = t.elapsed();
            (tf, (perm, starts))
        }).map(|(tf, (perm, starts))| {
            let runs: Vec<bool> = (0..out.1.len()).map(|q| q == 0 || out.1[q] != out.1[q - 1]).collect();
            (tf, perm == out.0 && starts == runs)
        }));
        record("sort_blocks", key, v.len(), tc, flat);
        out
    }

    pub fn survey_groups(a: &Value, b: &Value) -> Vec<GroupRun> {
        if path().is_none() { return corgi::arrange::survey_groups(a, b); }
        let key = shape(a);
        let go = sampled("survey_groups", &key);
        let t = Instant::now();
        let out = corgi::arrange::survey_groups(a, b);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let (x, y) = (view(&mut h, a), view(&mut h, b));
            let runs = h.survey(&x, &y);
            let tf = t.elapsed();
            (tf, runs)
        }).map(|(tf, runs)| {
            use corgi::flat::kernels::order::Run;
            let agree = runs.len() == out.len() && runs.iter().zip(&out).all(|(r, g)| match (r, g) {
                (Run::A(p, q), GroupRun::A(s, t)) | (Run::B(p, q), GroupRun::B(s, t)) => (p, q) == (s, t),
                (Run::Both(p, q, r, u), GroupRun::Both(s, t, v, w)) => (p, q, r, u) == (s, t, v, w),
                _ => false,
            });
            (tf, agree)
        }));
        record("survey_groups", key, a.len() + b.len(), tc, flat);
        out
    }

    pub fn group_bounds(keys: &Value) -> Vec<usize> {
        if path().is_none() { return corgi::arrange::group_bounds(keys); }
        let key = shape(keys);
        let go = sampled("group_bounds", &key);
        let t = Instant::now();
        let out = corgi::arrange::group_bounds(keys);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let x = view(&mut h, keys);
            let b = h.group_bounds(&x);
            (t.elapsed(), b)
        }).map(|(tf, b)| (tf, b == out)));
        record("group_bounds", key, keys.len(), tc, flat);
        out
    }

    /// Equality of row pairs: zero where equal. The flat side is its batched structural compare.
    pub fn equal_idx(a: &Value, b: &Value, ia: &[usize], ib: &[usize]) -> Vec<i8> {
        if path().is_none() { return corgi::arrange::equal_idx(a, b, ia, ib); }
        let key = shape(a);
        let go = sampled("equal_idx", &key);
        let t = Instant::now();
        let out = corgi::arrange::equal_idx(a, b, ia, ib);
        let tc = t.elapsed();
        let flat = go.then(|| flat_run(|| {
            let mut h = Heap::new();
            // The columns are borrowed, not copied (`bridge::view`), and that is timed.
            let t = Instant::now();
            let (x, y) = (view(&mut h, a), view(&mut h, b));
            let s = h.signs(x.id(), y.id(), ia, ib);
            let tf = t.elapsed();
            (tf, s)
        }).map(|(tf, s)| (tf, s.iter().zip(&out).all(|(p, q)| (*p == 0) == (*q == 0)))));
        record("equal_idx", key, ia.len(), tc, flat);
        out
    }

    /// One row pair, compared: counted, not timed (a clock read would cost as much as the call).
    pub fn compare_at(a: &Value, i: usize, b: &Value, j: usize) -> std::cmp::Ordering {
        if path().is_some() { COMPARE_AT.fetch_add(1, Relaxed); }
        corgi::arrange::compare_at(a, i, b, j)
    }
}
