//! `survey` of two sorted integer columns, flat against corgi: a large side against a small one,
//! from far fewer rows to as many. Values are drawn below four times the large side, so most are
//! distinct.
//!
//! `surveybench LH`: the large side 2^LH rows; best of five; ns per row of the small side.

use corgi::Value;
use corgi_flat::bridge::to_flat;
use corgi_flat::heap::Heap;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
}

fn best(mut f: impl FnMut() -> f64) -> f64 { (0..5).map(|_| f()).fold(f64::MAX, f64::min) }

fn main() {
    let lh: u32 = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(24);
    let h = 1usize << lh;
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let range = (h as u64) << 2;
    let mut big: Vec<i64> = (0..h).map(|_| (r.next() % range) as i64).collect();
    big.sort_unstable();
    let bv = Value::i64(big);
    println!("| large | small | runs | corgi | flat | flat / corgi |\n|---|---|---:|---:|---:|---:|");
    for lk in (10..=lh).step_by(2) {
        let k = 1usize << lk;
        let mut small: Vec<i64> = (0..k).map(|_| (r.next() % range) as i64).collect();
        small.sort_unstable();
        let sv = Value::i64(small);
        let mut runs = 0;
        let c = best(|| { let t = Instant::now(); runs = corgi::arrange::survey_groups(&sv, &bv).len(); t.elapsed().as_secs_f64() });
        let mut hp = Heap::new();
        let (x, y) = (to_flat(&mut hp, &sv), to_flat(&mut hp, &bv));
        let mut got = 0;
        let f = best(|| { let t = Instant::now(); got = hp.survey(&x, &y).len(); t.elapsed().as_secs_f64() });
        assert_eq!(got, runs, "2^{lk}: run counts differ");
        println!("| 2^{lh} | 2^{lk} | {runs} | {:.1} | {:.1} | {:.2} |", c * 1e9 / k as f64, f * 1e9 / k as f64, f / c);
    }
}
