//! Allocations per call against DESIGN.md's allocation rules: for each op and key shape, the
//! allocations one call makes and its peak live bytes, at doubling row counts. A count that grows
//! with the rows breaks the count rule; peak bytes per row should stay near the op's work set.
//!
//! `allocbench [OP]`: one op (`sort`, `group`, `survey`, `survey1000`, `find1`, `find64`,
//! `gather64`, `signs64`), or all.

use corgi::Value;
use corgi_flat::bridge::to_flat;
use corgi_flat::heap::{Ends, Heap};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering::Relaxed};

struct Count;
static N: AtomicUsize = AtomicUsize::new(0);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);
fn grow(d: isize) { let now = LIVE.fetch_add(d, Relaxed) + d; PEAK.fetch_max(now, Relaxed); }
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 { N.fetch_add(1, Relaxed); grow(l.size() as isize); unsafe { System.alloc(l) } }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) { grow(-(l.size() as isize)); unsafe { System.dealloc(p, l) } }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, s: usize) -> *mut u8 { N.fetch_add(1, Relaxed); grow(s as isize - l.size() as isize); unsafe { System.realloc(p, l, s) } }
}
#[global_allocator]
static A: Count = Count;

/// Allocations and peak live bytes above the start, for one call of `f`.
fn measure<R>(f: impl FnOnce() -> R) -> (usize, isize) {
    let (n0, l0) = (N.load(Relaxed), LIVE.load(Relaxed));
    PEAK.store(l0, Relaxed);
    let r = f();
    let out = (N.load(Relaxed) - n0, PEAK.load(Relaxed) - l0);
    drop(r);
    out
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn ints(&mut self, n: usize, below: u64) -> Value { Value::i64((0..n).map(|_| (self.next() % below.max(1)) as i64).collect()) }
    fn text(&mut self, n: usize) -> Value {
        let (mut ends, mut bytes) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n { for _ in 0..3 + self.next() % 10 { bytes.push(b'a' + (self.next() % 26) as u8); } ends.push(bytes.len()); }
        Value::List(ends.into(), Box::new(Value::u8(bytes)))
    }
    fn lists_of_lists(&mut self, n: usize) -> Value {
        let (mut outer, mut inner, mut xs) = (Vec::with_capacity(n), Vec::new(), Vec::new());
        for _ in 0..n {
            for _ in 0..1 + self.next() % 3 { for _ in 0..1 + self.next() % 4 { xs.push((self.next() % 10) as i64); } inner.push(xs.len()); }
            outer.push(inner.len());
        }
        Value::List(outer.into(), Box::new(Value::List(inner.into(), Box::new(Value::i64(xs)))))
    }
}

fn shapes(r: &mut Rng, n: usize) -> Vec<(&'static str, Value)> {
    let tags: Vec<usize> = (0..n).map(|_| (r.next() % 2) as usize).collect();
    let k = tags.iter().filter(|&&t| t == 0).count();
    let sum = Value::sum(tags, vec![r.ints(k, n as u64), r.text(n - k)]);
    vec![
        ("Int", r.ints(n, n as u64)),
        ("(Int, Int)", Value::Prod(vec![r.ints(n, 1000), r.ints(n, n as u64)])),
        ("(Int, Int, Int, Int)", Value::Prod(vec![r.ints(n, 10), r.ints(n, 10), r.ints(n, 10), r.ints(n, n as u64)])),
        ("Text", r.text(n)),
        ("List<List<Int>>", r.lists_of_lists(n)),
        ("Int | Text", sum),
    ]
}

fn sorted(v: &Value) -> Value { corgi::arrange::gather(v, &corgi::arrange::sort_blocks(&[], v).0) }

fn run(op: &str, h: &mut Heap, v: &Value, r: &mut Rng) -> (usize, isize) {
    let n = v.len();
    match op {
        "sort" => { let x = to_flat(h, v); let e = [n as i64]; measure(|| h.sort_rows(&x, Ends::Col(&e))) }
        "group" => { let x = to_flat(h, &sorted(v)); measure(|| h.group_bounds(&x)) }
        "survey" | "survey1000" => {
            let s = sorted(v);
            let m = if op == "survey" { n } else { (n / 1000).max(1) };
            let few = corgi::arrange::gather(&s, &(0..m).map(|i| i * n / m).collect::<Vec<_>>());
            let (x, y) = (to_flat(h, &s), to_flat(h, &few));
            measure(|| h.survey(&x, &y))
        }
        "find1" | "find64" => {
            let k = if op == "find1" { 1 } else { 64 };
            let s = sorted(v);
            let picks: Vec<usize> = (0..k).map(|_| r.next() as usize % n).collect();
            let nd = corgi::arrange::gather(&s, &picks);
            let (x, y) = (to_flat(h, &s), to_flat(h, &nd));
            let _keep = h.share(&x);
            let (nl, hl) = (h.list_with(vec![k], y), h.list_with(vec![n], x));
            let p = h.prod([nl, hl]);
            measure(|| { let o = h.find(p); h.release(o); })
        }
        "gather64" => {
            let x = to_flat(h, v);
            let at: Vec<usize> = (0..64).map(|_| r.next() as usize % n).collect();
            measure(|| { let o = h.gather_copy(&[&x], &[0; 64], &at); h.release(o); })
        }
        "signs64" => {
            let x = to_flat(h, v);
            let (ia, ib): (Vec<usize>, Vec<usize>) = (0..64).map(|_| (r.next() as usize % n, r.next() as usize % n)).unzip();
            let id = x.id();
            measure(|| h.signs(id, id, &ia, &ib))
        }
        _ => unreachable!(),
    }
}

fn main() {
    let only = std::env::args().nth(1);
    let ops = ["sort", "group", "survey", "survey1000", "find1", "find64", "gather64", "signs64"];
    let sizes = [1usize << 12, 1 << 16, 1 << 20];
    println!("allocations per call, and peak live bytes per row (per call for the fixed-size ops), at 2^12 / 2^16 / 2^20 rows\n");
    println!("| op | shape | allocs | peak bytes |\n|---|---|---|---|");
    for op in ops {
        if only.as_deref().is_some_and(|o| o != op) { continue; }
        let mut rows: Vec<(&str, Vec<(usize, isize)>)> = Vec::new();
        for &n in &sizes {
            let mut r = Rng(0x9E37_79B9_7F4A_7C15 ^ n as u64);
            for (i, (name, v)) in shapes(&mut r, n).into_iter().enumerate() {
                let mut h = Heap::new();
                let m = run(op, &mut h, &v, &mut r);
                if rows.len() <= i { rows.push((name, Vec::new())); }
                rows[i].1.push(m);
            }
        }
        let fixed = matches!(op, "find1" | "find64" | "gather64" | "signs64" | "survey1000");
        for (name, ms) in rows {
            let allocs: Vec<String> = ms.iter().map(|m| m.0.to_string()).collect();
            let bytes: Vec<String> = ms.iter().zip(sizes).map(|(m, n)| if fixed { format!("{}", m.1) } else { format!("{:.1}", m.1 as f64 / n as f64) }).collect();
            println!("| {op} | {name} | {} | {} |", allocs.join(" / "), bytes.join(" / "));
        }
    }
}
