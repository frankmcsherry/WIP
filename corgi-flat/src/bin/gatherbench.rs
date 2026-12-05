//! Gather of rows from two sources, flat against corgi, by how the picks fall into runs: random
//! rows, or each source's rows in order, taken in turns of one, one to seven, or 64 rows.
//!
//! `gatherbench [LOG2_ROWS [SHAPE]]` (default 18, every shape); best of five; ns per row.

use corgi::Value;
use corgi_flat::bridge::{plain, to_flat};
use corgi_flat::heap::Heap;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn below(&mut self, k: u64) -> u64 { self.next() % k }
}

fn text(r: &mut Rng, n: usize) -> Value {
    let (mut ends, mut bytes) = (Vec::with_capacity(n), Vec::new());
    for _ in 0..n { let l = 3 + r.below(10); for _ in 0..l { bytes.push(b'a' + r.below(26) as u8); } ends.push(bytes.len()); }
    Value::List(ends.into(), Box::new(Value::u8(bytes)))
}

fn ints(r: &mut Rng, n: usize) -> Value { Value::i64((0..n).map(|_| r.below(1 << 20) as i64).collect()) }

fn list_list(r: &mut Rng, n: usize) -> Value {
    let (mut ends, mut inner, mut elems) = (Vec::with_capacity(n), Vec::new(), Vec::new());
    for _ in 0..n {
        for _ in 0..r.below(4) { for _ in 0..r.below(5) { elems.push(r.below(1000) as i64); } inner.push(elems.len()); }
        ends.push(inner.len());
    }
    Value::List(ends.into(), Box::new(Value::List(inner.into(), Box::new(Value::i64(elems)))))
}

/// Picks from two sources of `n` rows each, all rows once: `run(rng)` picks per turn, from a
/// source chosen at random; `random` shuffles each source's rows instead of reading them in order.
fn picks(r: &mut Rng, n: usize, run: &dyn Fn(&mut Rng) -> usize, random: bool) -> (Vec<usize>, Vec<usize>) {
    let (mut tags, mut offs, mut at) = (Vec::new(), Vec::new(), [0usize; 2]);
    let mut perm: [Vec<usize>; 2] = [(0..n).collect(), (0..n).collect()];
    if random { for p in perm.iter_mut() { for i in (1..n).rev() { let j = r.below(i as u64 + 1) as usize; p.swap(i, j); } } }
    while tags.len() < 2 * n {
        let t = r.below(2) as usize;
        for _ in 0..run(r) { if at[t] < n { tags.push(t); offs.push(perm[t][at[t]]); at[t] += 1; } }
    }
    (tags, offs)
}

/// A way to draw picks: its name, the picks per turn, and whether rows are taken at random.
type Dist = (&'static str, Box<dyn Fn(&mut Rng) -> usize>, bool);

fn best(mut f: impl FnMut() -> f64) -> f64 { let reps = std::env::var("GB_REPS").ok().and_then(|v| v.parse().ok()).unwrap_or(5); (0..reps).map(|_| f()).fold(f64::MAX, f64::min) }

fn main() {
    let lg: u32 = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(18);
    let n = 1usize << (lg - 1);
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let shapes: Vec<(&str, Value, Value)> = vec![
        ("Text", text(&mut r, n), text(&mut r, n)),
        ("List<List<Int>>", list_list(&mut r, n), list_list(&mut r, n)),
        ("(Int, Text, Text)", Value::Prod(vec![ints(&mut r, n), text(&mut r, n), text(&mut r, n)]), Value::Prod(vec![ints(&mut r, n), text(&mut r, n), text(&mut r, n)])),
        ("Int", ints(&mut r, n), ints(&mut r, n)),
    ];
    let dists: Vec<Dist> = vec![
        ("random rows", Box::new(|_: &mut Rng| 1), true),
        ("in order, turns of 1", Box::new(|_: &mut Rng| 1), false),
        ("in order, turns of 1-7", Box::new(|r: &mut Rng| 1 + r.below(7) as usize), false),
        ("in order, turns of 64", Box::new(|_: &mut Rng| 64), false),
    ];
    println!("| shape | picks | corgi | flat | flat / corgi |\n|---|---|---:|---:|---:|");
    let only = std::env::args().nth(2);
    for (name, a, b) in &shapes {
        if only.as_deref().is_some_and(|k| k != *name) { continue; }
        for (dn, run, random) in &dists {
            let (tags, offs) = picks(&mut r, n, run.as_ref(), *random);
            let rows = tags.len() as f64;
            let refs = [Some(a), Some(b)];
            let want = plain(&corgi::arrange::gather_lanes(&refs, &tags, &offs));
            let c = best(|| { let t = Instant::now(); let o = corgi::arrange::gather_lanes(&refs, &tags, &offs); let e = t.elapsed().as_secs_f64(); drop(o); e });
            let mut h = Heap::new();
            let (x, y) = (to_flat(&mut h, a), to_flat(&mut h, b));
            let got = { let o = h.gather_copy(&[&x, &y], &tags, &offs); let p = h.plain(&o); h.release(o); p };
            assert!(got == want, "{name} {dn}: flat disagrees with corgi");
            let f = best(|| { let t = Instant::now(); let o = h.gather_copy(&[&x, &y], &tags, &offs); let e = t.elapsed().as_secs_f64(); h.release(o); e });
            println!("| {name} | {dn} | {:.1} | {:.1} | {:.2} |", c * 1e9 / rows, f * 1e9 / rows, f / c);
        }
    }
}
