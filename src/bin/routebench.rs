//! Copying against routing, for gathers from one source. Each case gathers 1,000,000 random rows
//! of a 1,000,000-row `(Text, Text, Text)` (Text = List(Int), 0 to 15 elements), then reads some
//! or all of the result. Best of 5, one thread. Prints a markdown table.

use corgi_flat::col::ColData;
use corgi_flat::heap::{BoundsIn, Heap, V};
use std::alloc::{GlobalAlloc, Layout};
#[cfg(not(feature = "mi"))]
use std::alloc::System;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

struct Count;
static N: AtomicU64 = AtomicU64::new(0);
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

const ROWS: usize = 1_000_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
}

fn texts(rng: &mut Rng) -> Vec<(Vec<i64>, Vec<i64>)> {
    (0..3).map(|_| {
        let (mut ends, mut xs) = (Vec::with_capacity(ROWS), Vec::new());
        for _ in 0..ROWS {
            for _ in 0..rng.next() % 16 { xs.push((rng.next() % 1000) as i64); }
            ends.push(xs.len() as i64);
        }
        (ends, xs)
    }).collect()
}

fn build(h: &mut Heap, data: &[(Vec<i64>, Vec<i64>)]) -> V {
    let fields: Vec<V> = data.iter().map(|(ends, xs)| {
        let e = h.leaf(ColData::i64(xs.clone()));
        h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), e)
    }).collect();
    h.prod(fields)
}

/// What is done with the gathered value.
#[derive(Clone, Copy)]
enum Then {
    /// Nothing: the gather alone.
    Nothing,
    /// Read the first field's row lengths.
    FirstLengths,
    /// Make the whole value plain.
    Everything,
    /// Gather again (half the rows), then make it plain.
    GatherAgain,
}

fn run(routes: bool, then: Then, data: &[(Vec<i64>, Vec<i64>)], picks: &[usize], again: &[usize]) -> (f64, u64) {
    let mut best = (f64::MAX, 0);
    let zeros = vec![0usize; picks.len()];
    for _ in 0..5 {
        let mut h = if routes { Heap::new() } else { Heap::without_routes() };
        let src = build(&mut h, data);
        let n0 = N.load(Relaxed);
        let t = Instant::now();
        let g = h.gather(&[&src], &zeros, picks);
        let out = match then {
            Then::Nothing => g,
            Then::FirstLengths => { let f = h.field(g, 0); h.len(f) }
            Then::Everything => { h.flat(&g); g }
            Then::GatherAgain => {
                let g2 = h.gather(&[&g], &zeros[..again.len()], again);
                h.release(g);
                h.flat(&g2);
                g2
            }
        };
        let dt = t.elapsed().as_secs_f64();
        let n = N.load(Relaxed) - n0;
        if dt < best.0 { best = (dt, n); }
        h.release(out);
        h.release(src);
    }
    best
}

fn main() {
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let data = texts(&mut rng);
    let picks: Vec<usize> = (0..ROWS).map(|_| (rng.next() % ROWS as u64) as usize).collect();
    let again: Vec<usize> = (0..ROWS / 2).map(|_| (rng.next() % ROWS as u64) as usize).collect();

    // Check that both give the same rows.
    for then in [Then::FirstLengths, Then::Everything, Then::GatherAgain] {
        let mut answers = Vec::new();
        for routes in [false, true] {
            let mut h = if routes { Heap::new() } else { Heap::without_routes() };
            let src = build(&mut h, &data);
            let zeros = vec![0usize; ROWS];
            let g = h.gather(&[&src], &zeros, &picks);
            let out = match then {
                Then::FirstLengths => { let f = h.field(g, 0); h.len(f) }
                Then::GatherAgain => { let g2 = h.gather(&[&g], &zeros[..again.len()], &again); h.release(g); h.flat(&g2); g2 }
                _ => { h.flat(&g); g }
            };
            answers.push(h.plain(&out));
        }
        assert_eq!(answers[0], answers[1]);
    }

    println!("| then | copy ms | route ms | copy allocs | route allocs |");
    println!("|---|---:|---:|---:|---:|");
    for (name, then) in [
        ("gather only", Then::Nothing),
        ("read the first field's lengths", Then::FirstLengths),
        ("make everything plain", Then::Everything),
        ("gather half again, then make it plain", Then::GatherAgain),
    ] {
        let (tc, ac) = run(false, then, &data, &picks, &again);
        let (tr, ar) = run(true, then, &data, &picks, &again);
        println!("| {name} | {:.1} | {:.1} | {ac} | {ar} |", tc * 1e3, tr * 1e3);
    }
}
