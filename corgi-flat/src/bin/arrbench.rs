//! The arrangement calls DDIR makes most, on the key shape LDBC spends most on: `(Int, Text, Text)`,
//! sorted, with repeats. Corgi's `arrange` calls against the flat engine's, best of five, ns per row,
//! and whether they agree.
//!
//! `arrbench [ROWS]` (default 1,000,000).

use corgi::Value;
use corgi_flat::bridge::{plain, to_flat};
use corgi_flat::heap::{Ends, Heap};
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
}

/// `n` rows of `(Int, Text, Text)`, each text one of `vocab` words of 3 to 12 letters.
fn rows(r: &mut Rng, n: usize, vocab: usize) -> Value {
    let words: Vec<Vec<u8>> = (0..vocab).map(|_| { let l = 3 + r.next() % 10; (0..l).map(|_| b'a' + (r.next() % 26) as u8).collect() }).collect();
    let text = |r: &mut Rng| {
        let (mut ends, mut bytes) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n { bytes.extend_from_slice(&words[r.next() as usize % vocab]); ends.push(bytes.len()); }
        Value::List(ends.into(), Box::new(Value::u8(bytes)))
    };
    let ints = Value::i64((0..n).map(|_| (r.next() % (n as u64 / 8 + 1)) as i64).collect());
    let (a, b) = (text(r), text(r));
    Value::Prod(vec![ints, a, b])
}

fn sorted(v: &Value) -> Value {
    let (perm, _) = corgi::arrange::sort_blocks(&[], v);
    corgi::arrange::gather(v, &perm)
}

fn best(mut f: impl FnMut() -> f64) -> f64 { (0..5).map(|_| f()).fold(f64::MAX, f64::min) }

fn main() {
    let n: usize = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(1_000_000);
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let v = sorted(&rows(&mut r, n, 5000));
    let (a, b) = (sorted(&rows(&mut r, n / 2, 5000)), sorted(&rows(&mut r, n / 2, 5000)));
    let pos: Vec<usize> = (0..n).map(|_| r.next() as usize % n).collect();
    let per = |t: f64| t * 1e9 / n as f64;
    println!("| call | corgi ns/row | flat ns/row | flat / corgi | agree |\n|---|---:|---:|---:|---|");
    let row = |name: &str, c: f64, f: f64, ok: bool| println!("| {name} | {:.2} | {:.2} | {:.2} | {ok} |", per(c), per(f), f / c);

    let mut out = None;
    let c = best(|| { let t = Instant::now(); out = Some(corgi::arrange::gather(&v, &pos)); t.elapsed().as_secs_f64() });
    let mut got = None;
    let f = best(|| { let mut h = Heap::new(); let x = to_flat(&mut h, &v); let t = Instant::now(); let o = h.gather_copy(&[&x], &vec![0; n], &pos); let e = t.elapsed().as_secs_f64(); got = Some(h.plain(&o)); e });
    row("gather", c, f, got == Some(plain(out.as_ref().unwrap())));

    let mut out = Vec::new();
    let c = best(|| { let t = Instant::now(); out = corgi::arrange::group_bounds(&v); t.elapsed().as_secs_f64() });
    let mut got = Vec::new();
    let f = best(|| { let mut h = Heap::new(); let x = to_flat(&mut h, &v); let t = Instant::now(); got = h.group_bounds(&x); t.elapsed().as_secs_f64() });
    row("group_bounds", c, f, got == out);

    let mut out = Vec::new();
    let c = best(|| { let t = Instant::now(); out = corgi::arrange::survey_groups(&a, &b); t.elapsed().as_secs_f64() });
    let mut got = 0;
    let f = best(|| { let mut h = Heap::new(); let (x, y) = (to_flat(&mut h, &a), to_flat(&mut h, &b)); let t = Instant::now(); got = h.survey(&x, &y).len(); t.elapsed().as_secs_f64() });
    row("survey", c, f, got == out.len());

    // Survey on sides of very different sizes, where the work should follow the smaller side, and
    // on pairs of integers (DDIR's reachability keys).
    let pairs = |r: &mut Rng, n: usize| sorted(&Value::Prod(vec![
        Value::i64((0..n).map(|_| (r.next() % 1000) as i64).collect()),
        Value::i64((0..n).map(|_| (r.next() % 1000) as i64).collect()),
    ]));
    let cases = [
        ("survey, 1000 to 1", sorted(&rows(&mut r, n, 5000)), sorted(&rows(&mut r, n / 1000, 5000))),
        ("survey (Int, Int)", pairs(&mut r, n / 2), pairs(&mut r, n / 2)),
        ("survey (Int, Int), 1000 to 1", pairs(&mut r, n), pairs(&mut r, n / 1000)),
    ];
    for (name, a, b) in &cases {
        let mut out = Vec::new();
        let c = best(|| { let t = Instant::now(); out = corgi::arrange::survey_groups(a, b); t.elapsed().as_secs_f64() });
        let mut got = Vec::new();
        let f = best(|| { let mut h = Heap::new(); let (x, y) = (to_flat(&mut h, a), to_flat(&mut h, b)); let t = Instant::now(); got = h.survey(&x, &y); t.elapsed().as_secs_f64() });
        let same = got.len() == out.len() && got.iter().zip(&out).all(|(g, o)| format!("{g:?}") == format!("{o:?}"));
        row(name, c, f, same);
    }

    // Find (flat only; ns per needle): needles in one row against the sorted rows, half of them
    // rows of the haystack and half fresh, from one needle to as many as the haystack has rows.
    for (name, k) in [("find, 1 needle", 1), ("find, 16 needles", 16), ("find, 256 needles", 256), ("find, 4096 needles", 4096), ("find, n/10 needles", n / 10), ("find, n needles", n)] {
        let fresh = rows(&mut r, k, 5000);
        let picks: Vec<usize> = (0..k).map(|_| r.next() as usize % n).collect();
        let f = best(|| {
            let mut h = Heap::new();
            let (x, y) = (to_flat(&mut h, &v), to_flat(&mut h, &fresh));
            let nd = h.gather(&[&x, &y], &(0..k).map(|i| i % 2).collect::<Vec<_>>(), &(0..k).map(|i| if i % 2 == 0 { picks[i] } else { i }).collect::<Vec<_>>());
            // A second handle on the haystack, so that its release is not in the timing.
            let _keep = h.handle(x.id());
            let (nl, hl) = (h.list_with(vec![k], nd), h.list_with(vec![n], x));
            let p = h.prod([nl, hl]);
            let t = Instant::now();
            let _ = h.find(p);
            t.elapsed().as_secs_f64()
        });
        println!("| {name} | | {:.2} per needle | | |", f * 1e9 / k as f64);
    }

    let mut out = Vec::new();
    let c = best(|| { let t = Instant::now(); out = corgi::hash(&v); t.elapsed().as_secs_f64() });
    let mut got = Vec::new();
    let f = best(|| {
        let mut h = Heap::new(); let x = to_flat(&mut h, &v); let t = Instant::now();
        let o = h.hash_rows(x); let e = t.elapsed().as_secs_f64(); got = h.ints(&o).iter().map(|&w| w as u64).collect(); e
    });
    row("hash", c, f, got == out);

    let mut out = Vec::new();
    let c = best(|| { let t = Instant::now(); out = corgi::arrange::sort_blocks(&[], &v).0; t.elapsed().as_secs_f64() });
    let mut got = Vec::new();
    let e = [n as i64];
    let f = best(|| { let mut h = Heap::new(); let x = to_flat(&mut h, &v); let t = Instant::now(); got = h.sort_rows(&x, Ends::Col(&e)).0; t.elapsed().as_secs_f64() });
    row("sort (sorted input)", c, f, got == out);
}
