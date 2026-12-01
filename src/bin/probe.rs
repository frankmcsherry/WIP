//! Allocation counts and gather throughput: the flat header against corgi at 6131694 (master
//! 8c1c452 plus the `gather_lanes` borrow commit). Prints markdown tables.

use corgi_flat::col::{parcel, ColData, Kind};
use corgi_flat::heap::{BoundsIn, Heap, Shape, TagsIn, V};
use std::alloc::{GlobalAlloc, Layout};
#[cfg(not(feature = "mi"))]
use std::alloc::System;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Count;
static N: AtomicU64 = AtomicU64::new(0);
// The allocator under the counter: mimalloc (what DDIR uses) with `--features mi`, else the system's.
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

fn count<R>(f: impl FnOnce() -> R) -> (u64, R) {
    let n0 = N.load(Relaxed);
    let r = f();
    (N.load(Relaxed) - n0, r)
}

fn shapes() -> Vec<(&'static str, Shape, corgi::Shape)> {
    use corgi::Shape as C;
    let ft = || Shape::List(Box::new(Shape::Int));
    let ct = || C::List(Box::new(C::Int));
    vec![
        ("`Int`", Shape::Int, C::Int),
        ("`Unit`", Shape::Unit, C::Unit),
        ("`(Int, Int)`", Shape::Prod(vec![Shape::Int, Shape::Int]), C::Prod(vec![C::Int, C::Int])),
        ("`Text = List(Int)`", ft(), ct()),
        ("`(Text, Text, Text)`", Shape::Prod(vec![ft(), ft(), ft()]), C::Prod(vec![ct(), ct(), ct()])),
        ("`Option<Int>`", Shape::Sum(vec![Shape::Unit, Shape::Int]), C::Sum(vec![C::Unit, C::Int])),
        (
            "enum of 8 × `(Int, Text)`",
            Shape::Sum((0..8).map(|_| Shape::Prod(vec![Shape::Int, ft()])).collect()),
            C::Sum((0..8).map(|_| C::Prod(vec![C::Int, ct()])).collect()),
        ),
        (
            "enum of 8 × enum of 4 × `(Int, Text)`",
            Shape::Sum((0..8).map(|_| Shape::Sum((0..4).map(|_| Shape::Prod(vec![Shape::Int, ft()])).collect())).collect()),
            C::Sum((0..8).map(|_| C::Sum((0..4).map(|_| C::Prod(vec![C::Int, ct()])).collect())).collect()),
        ),
    ]
}

/// A one-row value: list rows empty, sums in their first lane.
fn one_row_flat(h: &mut Heap, s: &Shape) -> V {
    match s {
        Shape::Unit => h.unit(1),
        Shape::Int => h.leaf(ColData::i64(vec![0])),
        Shape::Byte => h.leaf(ColData::u8(vec![0])),
        Shape::Prod(ss) => { let ks: Vec<V> = ss.iter().map(|s| one_row_flat(h, s)).collect(); h.prod(ks) }
        Shape::List(e) => { let el = h.empty(e); h.list(BoundsIn::Ends(ColData::i64(vec![0]).into()), el) }
        Shape::Sum(ss) => {
            let mut ks = vec![one_row_flat(h, &ss[0])];
            for s in &ss[1..] { ks.push(h.empty(s)); }
            h.sum(TagsIn::Const { tag: 0, rows: 1 }, ks)
        }
    }
}

fn one_row_corgi(s: &corgi::Shape) -> corgi::Value {
    use corgi::{Bounds, Shape as C, Tags, Value};
    match s {
        C::Unit => Value::Unit(1),
        C::Int => Value::i64(vec![0]),
        C::Prod(ss) => Value::Prod(ss.iter().map(one_row_corgi).collect()),
        C::List(e) => Value::List(Bounds::offsets(vec![0]), Box::new(Value::empty(e))),
        C::Sum(ss) => {
            let mut ks = vec![one_row_corgi(&ss[0])];
            for s in &ss[1..] { ks.push(Value::empty(s)); }
            Value::Sum(Tags::Const(0, 1), ks)
        }
        _ => unreachable!(),
    }
}

fn table_shapes() {
    println!("### Allocations per operation, by shape\n");
    println!("Warm: the arena has been used once and reset, so its vectors and pools have capacity.\n");
    println!("| shape | headers | corgi: build empty | flat: build empty (cold / warm) | corgi: clone | flat: share | corgi: gather 0 rows | flat: gather 0 rows (warm) | corgi: gather 1 row | flat: gather 1 row (warm) | flat: extract | flat: import (warm) |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for (name, fs, cs) in shapes() {
        // corgi
        let (c_empty, ce) = count(|| corgi::Value::empty(&cs));
        let (c_clone, cc) = count(|| ce.clone());
        drop(cc);
        let (c_g0, g) = count(|| corgi::arrange::gather_lanes(&[Some(&ce)], &[], &[]));
        drop(g);
        let one = one_row_corgi(&cs);
        let (c_g1, g) = count(|| corgi::arrange::gather_lanes(&[Some(&one)], &[0], &[0]));
        drop(g);

        // flat, cold
        let mut h = Heap::new();
        let (f_empty_cold, e) = count(|| h.empty(&fs));
        h.release(e);
        h.reset();
        // warm
        let (f_empty_warm, e) = count(|| h.empty(&fs));
        let (f_share, e2) = count(|| h.share(&e));
        h.release(e2);
        let (_, g) = count(|| h.gather(&[&e], &[], &[]));
        h.release(g);
        h.release(e);
        h.reset();
        let e = h.empty(&fs);
        let (f_g0, g) = count(|| h.gather(&[&e], &[], &[]));
        h.release(g);
        h.release(e);
        // gather one row, twice so the second is warm
        for _ in 0..2 {
            h.reset();
            let one = one_row_flat(&mut h, &fs);
            let g = h.gather(&[&one], &[0], &[0]);
            h.release(g);
            h.release(one);
        }
        h.reset();
        let one = one_row_flat(&mut h, &fs);
        let (f_g1, g) = count(|| h.gather(&[&one], &[0], &[0]));
        let (f_extract, term) = count(|| h.extract(g));
        h.release(one);
        h.reset();
        let v = h.import(&term);
        h.release(v);
        h.reset();
        let (f_import, v) = count(|| h.import(&term));
        h.release(v);
        println!(
            "| {name} | {} | {c_empty} | {f_empty_cold} / {f_empty_warm} | {c_clone} | {f_share} | {c_g0} | {f_g0} | {c_g1} | {f_g1} | {f_extract} | {f_import} |",
            fs.headers()
        );
    }
    println!();
}

/// A slab holding `rows` rows of `(Int, Text)` where Text = List(Int), parcelled and hydrated.
fn table_slab() {
    println!("### Hydrating `(Int, Text)` from one buffer of words\n");
    println!("| rows | allocations to parcel and build (cold arena) | elements copied |");
    println!("|---:|---:|---:|");
    for rows in [1_000usize, 1_000_000] {
        // layout: ints[rows] | ends[rows] | elems[total]
        let mut words = Vec::with_capacity(rows * 4);
        words.extend((0..rows as i64).map(|i| i * 3));
        let mut acc = 0i64;
        for i in 0..rows { acc += (i % 4) as i64; words.push(acc); }
        words.extend((0..acc).map(|x| x * 7));
        let total = acc as usize;
        let (n, ()) = count(|| {
            let mut lanes = parcel(&mut words, &[(Kind::I64, 0..rows, rows), (Kind::I64, rows..2 * rows, rows), (Kind::I64, 2 * rows..2 * rows + total, total)]).into_iter();
            let (a, ends, el) = (lanes.next().unwrap(), lanes.next().unwrap(), lanes.next().unwrap());
            let mut h = Heap::new();
            let a = h.leaf(a);
            let el = h.leaf(el);
            let t = h.list(BoundsIn::Ends(ends.into()), el);
            let v = h.prod([a, t]);
            assert_eq!(h.show_row(&v, 3), "(9, [21, 28, 35])");
        });
        println!("| {rows} | {n} | 0 |");
    }
    println!();
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
}

/// Two sources of `(Text, Text, Text)`, `rows` each, Text = List(Int) of length 0..16; gather `picks` rows.
fn table_throughput() {
    let only = std::env::args().nth(1);
    let reps = if only.is_some() { 40 } else { 5 };
    let rows = 500_000usize;
    let picks = 1_000_000usize;
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let mut cols: Vec<Vec<(Vec<i64>, Vec<i64>)>> = Vec::new(); // per source, per field: (ends, elems)
    for _ in 0..2 {
        let mut fields = Vec::new();
        for _ in 0..3 {
            let (mut ends, mut elems) = (Vec::with_capacity(rows), Vec::new());
            for _ in 0..rows {
                let len = (rng.next() % 16) as usize;
                for _ in 0..len { elems.push((rng.next() % 1000) as i64); }
                ends.push(elems.len() as i64);
            }
            fields.push((ends, elems));
        }
        cols.push(fields);
    }
    let tags: Vec<u32> = (0..picks).map(|_| (rng.next() % 2) as u32).collect();
    let offs: Vec<usize> = (0..picks).map(|_| (rng.next() % rows as u64) as usize).collect();
    let tags_us: Vec<usize> = tags.iter().map(|&t| t as usize).collect();

    // corgi values
    let corgi_src: Vec<corgi::Value> = cols.iter().map(|fields| {
        corgi::Value::Prod(fields.iter().map(|(ends, elems)| {
            corgi::Value::List(corgi::Bounds::offsets(ends.iter().map(|&e| e as usize).collect()), Box::new(corgi::Value::i64(elems.clone())))
        }).collect())
    }).collect();
    // flat values
    let build_flat = |h: &mut Heap| -> Vec<V> {
        cols.iter().map(|fields| {
            let fs: Vec<V> = fields.iter().map(|(ends, elems)| {
                let el = h.leaf(ColData::i64(elems.clone()));
                h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), el)
            }).collect();
            h.prod(fs)
        }).collect()
    };

    let mut best_c = f64::MAX;
    let mut allocs_c = 0;
    for _ in 0..if only.as_deref() == Some("flat") { 0 } else { reps } {
        let t = Instant::now();
        let (n, g) = count(|| corgi::arrange::gather_lanes(&[Some(&corgi_src[0]), Some(&corgi_src[1])], &tags_us, &offs));
        best_c = best_c.min(t.elapsed().as_secs_f64());
        allocs_c = n;
        drop(g);
    }
    let mut h = Heap::new();
    let src = build_flat(&mut h);
    let mut best_f = f64::MAX;
    let mut allocs_f = Vec::new();
    for _ in 0..if only.as_deref() == Some("corgi") { 0 } else { reps } {
        let t = Instant::now();
        let (n, g) = count(|| h.gather(&[&src[0], &src[1]], &tags, &offs));
        best_f = best_f.min(t.elapsed().as_secs_f64());
        allocs_f.push(n);
        h.release(g);
    }
    let (best_np, allocs_np) = {
        let mut h = Heap::without_pools();
        let src = build_flat(&mut h);
        let (mut best, mut allocs) = (f64::MAX, 0);
        for _ in 0..if only.is_some() { 0 } else { reps } {
            let t = Instant::now();
            let (n, g) = count(|| h.gather(&[&src[0], &src[1]], &tags, &offs));
            best = best.min(t.elapsed().as_secs_f64());
            allocs = n;
            h.release(g);
        }
        (best, allocs)
    };
    // check equality of a few rows
    let g = h.gather(&[&src[0], &src[1]], &tags, &offs);
    for i in [0, 1, picks / 2, picks - 1] {
        let s = if tags[i] == 0 { &src[0] } else { &src[1] };
        assert_eq!(h.show_row(&g, i), h.show_row(s, offs[i]));
    }
    println!("### Gather throughput: 1,000,000 rows of `(Text, Text, Text)` from 2 sources of 500,000\n");
    println!("Best of 5, one thread. Lower is better.\n");
    println!("| | time (ms) | ns per row | allocations |");
    println!("|---|---:|---:|---:|");
    println!("| corgi 6131694 `gather_lanes` | {:.1} | {:.1} | {allocs_c} |", best_c * 1e3, best_c * 1e9 / picks as f64);
    println!("| flat `Heap::gather`, pools (runs 1..5) | {:.1} | {:.1} | {:?} |", best_f * 1e3, best_f * 1e9 / picks as f64, allocs_f);
    println!("| flat `Heap::gather`, no pools | {:.1} | {:.1} | {allocs_np} |", best_np * 1e3, best_np * 1e9 / picks as f64);
    println!();
}

fn main() {
    // `probe corgi` or `probe flat`: only that gather, 40 times, for a profiler.
    if std::env::args().nth(1).is_none() {
        table_shapes();
        table_slab();
    }
    table_throughput();
}
