//! `find` on lists of integers, flat against corgi: one long row or many short ones, and few or
//! many needles per row.
//!
//! `findbench`; best of five; ns per needle.

use corgi::Value;
use corgi_flat::bridge::{plain, to_flat};
use corgi_flat::heap::Heap;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn below(&mut self, k: u64) -> u64 { self.next() % k }
}

fn best(mut f: impl FnMut() -> f64) -> f64 { let reps = std::env::var("FB_REPS").ok().and_then(|v| v.parse().ok()).unwrap_or(5); (0..reps).map(|_| f()).fold(f64::MAX, f64::min) }

/// `rows` rows, each a sorted haystack of `h` integers and `k` needles, values below `range`.
fn case(r: &mut Rng, name: &str, rows: usize, h: usize, k: usize, range: u64) {
    let (mut hay, mut nee) = (Vec::new(), Vec::new());
    for _ in 0..rows {
        let mut row: Vec<i64> = (0..h).map(|_| r.below(range) as i64).collect();
        row.sort();
        hay.extend(row);
        let mut row: Vec<i64> = (0..k).map(|_| r.below(range) as i64).collect();
        // FB_SORTED: needles in order within each row, as a caller that sorted them would pass.
        if std::env::var_os("FB_SORTED").is_some() { row.sort(); }
        nee.extend(row);
    }
    let hends: Vec<usize> = (1..=rows).map(|i| i * h).collect();
    let nends: Vec<usize> = (1..=rows).map(|i| i * k).collect();
    let input = Value::Prod(vec![
        Value::List(nends.clone().into(), Box::new(Value::i64(nee.clone()))),
        Value::List(hends.clone().into(), Box::new(Value::i64(hay.clone()))),
    ]);
    let prog = corgi::Program::compile_ml("let (n, h) = input in (n, h) find").expect("find");
    let want = plain(&prog.run(input.clone()));
    let c = best(|| { let i = input.clone(); let t = Instant::now(); let o = prog.run(i); let e = t.elapsed().as_secs_f64(); drop(o); e });
    let mut hp = Heap::new();
    let (nv, hv) = (to_flat(&mut hp, &Value::i64(nee)), to_flat(&mut hp, &Value::i64(hay)));
    let run = |hp: &mut Heap| {
        let (nd, hs) = (hp.share(&nv), hp.share(&hv));
        let (nl, hl) = (hp.list_with(nends.clone(), nd), hp.list_with(hends.clone(), hs));
        let p = hp.prod([nl, hl]);
        hp.find(p)
    };
    let o = run(&mut hp);
    assert!(hp.plain(&o) == want, "{name}: flat disagrees with corgi");
    hp.release(o);
    let f = best(|| { let t = Instant::now(); let o = run(&mut hp); let e = t.elapsed().as_secs_f64(); hp.release(o); e });
    let per = (rows * k) as f64;
    println!("| {name} | {:.1} | {:.1} | {:.2} |", c * 1e9 / per, f * 1e9 / per, f / c);
}

fn main() {
    println!("| case | corgi | flat | flat / corgi |\n|---|---:|---:|---:|");
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    // `findbench one LH LK`: one row, a haystack of 2^LH and 2^LK needles.
    if std::env::args().nth(1).as_deref() == Some("one") {
        let a: Vec<u32> = std::env::args().skip(2).map(|x| x.parse().unwrap()).collect();
        case(&mut r, &format!("1 row, 2^{} hay, 2^{} needles", a[0], a[1]), 1, 1 << a[0], 1 << a[1], 1 << (a[0] + 2));
        return;
    }
    // `findbench big`: one row, haystacks past the caches, needles from few to more than the haystack.
    if std::env::args().nth(1).as_deref() == Some("big") {
        for lh in [20u32, 24, 26] {
            for lk in [12u32, 16, 20, 24, 26] {
                if lk > lh + 2 { continue; }
                case(&mut r, &format!("1 row, 2^{lh} hay, 2^{lk} needles"), 1, 1 << lh, 1 << lk, 1 << (lh + 2));
            }
        }
        return;
    }
    case(&mut r, "1 row, 2^18 hay, 4096 needles", 1, 1 << 18, 4096, 1 << 20);
    case(&mut r, "1 row, 2^20 hay, 4096 needles", 1, 1 << 20, 4096, 1 << 22);
    case(&mut r, "1 row, 2^18 hay, 2^16 needles", 1, 1 << 18, 1 << 16, 1 << 20);
    case(&mut r, "1 row, 2^18 hay, 2^18 needles", 1, 1 << 18, 1 << 18, 1 << 20);
    case(&mut r, "1 row, 2^18 hay, 2^20 needles", 1, 1 << 18, 1 << 20, 1 << 20);
    case(&mut r, "1 row, 2^18 hay, 1 needle", 1, 1 << 18, 1, 1 << 20);
    case(&mut r, "4096 rows, 64 hay, 16 needles", 4096, 64, 16, 1 << 10);
    case(&mut r, "65536 rows, 8 hay, 1 needle", 65536, 8, 1, 64);
}
