//! Kernels with a choice per row, on random data and on the same values arranged so that a branch
//! would predict (DESIGN.md, "No branch on the data"): a gap between the two is a branch left in.
//! Each case builds the same values twice, shuffled (random) and grouped (sorted); ns per row.
//!
//! `branchbench`

use corgi_flat::col::ColData;
use corgi_flat::heap::{BoundsIn, Heap, V};
use corgi_flat::kernels::rows::Red;
use std::time::Instant;

const N: usize = 1 << 20;

struct Rng(u64);
impl Rng { fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 } }

fn shuffle<T>(v: &mut [T], r: &mut Rng) { for i in (1..v.len()).rev() { let j = (r.next() % (i as u64 + 1)) as usize; v.swap(i, j); } }

fn time(mut build: impl FnMut(&mut Heap) -> Vec<V>, mut call: impl FnMut(&mut Heap, Vec<V>)) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..7 {
        let mut h = Heap::new();
        let x = build(&mut h);
        let t = Instant::now();
        call(&mut h, x);
        best = best.min(t.elapsed().as_secs_f64());
    }
    best * 1e9 / N as f64
}

fn main() {
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    // Half ones, half zeros.
    let sorted_mask: Vec<u8> = (0..N).map(|i| (i < N / 2) as u8).collect();
    let mut random_mask = sorted_mask.clone();
    shuffle(&mut random_mask, &mut r);
    let a: Vec<i64> = (0..N as i64).collect();
    let b: Vec<i64> = (0..N as i64).map(|x| -x).collect();

    for (name, m) in [("random", &random_mask), ("sorted", &sorted_mask), ("random", &random_mask)] {
        // select, both sides i64 and shared (held twice), so neither is written in place.
        let ns = time(|h| {
            let (mk, t, o) = (h.leaf(ColData::u8(m.clone())), h.leaf(ColData::i64(a.clone())), h.leaf(ColData::i64(b.clone())));
            let (t2, o2) = (h.handle(t.id()), h.handle(o.id()));
            vec![mk, t, o, t2, o2]
        }, |h, mut x| { let o2 = x.pop().unwrap(); let t2 = x.pop().unwrap(); let o = x.pop().unwrap(); let t = x.pop().unwrap(); let mk = x.pop().unwrap(); let s = h.select(mk, t, o); h.release(s); h.release(t2); h.release(o2); });
        println!("select i64 shared (wise.rs:354)  {name:7} {ns:6.2} ns/row");
        let b8: Vec<u8> = (0..N).map(|i| i as u8).collect();
        let ns = time(|h| {
            let (mk, t, o) = (h.leaf(ColData::u8(m.clone())), h.leaf(ColData::i64(a.clone())), h.leaf(ColData::u8(b8.clone())));
            let (t2, o2) = (h.handle(t.id()), h.handle(o.id()));
            vec![mk, t, o, t2, o2]
        }, |h, mut x| { let o2 = x.pop().unwrap(); let t2 = x.pop().unwrap(); let o = x.pop().unwrap(); let t = x.pop().unwrap(); let mk = x.pop().unwrap(); let s = h.select(mk, t, o); h.release(s); h.release(t2); h.release(o2); });
        println!("select i64|u8 shared (wise.rs:354) {name:7} {ns:6.2} ns/row");

        // split: one row of bytes, the mask's ones as delimiters.
        let bytes: Vec<u8> = m.iter().map(|&b| if b != 0 { b',' } else { b'a' }).collect();
        let ns = time(|h| {
            let e = h.leaf(ColData::u8(bytes.clone()));
            vec![h.list(BoundsIn::Ends(ColData::i64(vec![N as i64]).into()), e)]
        }, |h, mut x| { let s = h.split(x.pop().unwrap(), b','); h.release(s); });
        println!("split (rows.rs:276)              {name:7} {ns:6.2} ns/row");

        // cut: one row, a piece at each mask one.
        let ns = time(|h| {
            let (mk, v) = (h.leaf(ColData::u8(m.clone())), h.leaf(ColData::i64(a.clone())));
            let p = h.prod([mk, v]);
            vec![h.list(BoundsIn::Ends(ColData::i64(vec![N as i64]).into()), p)]
        }, |h, mut x| { let s = h.cut(x.pop().unwrap()); h.release(s); });
        println!("cut (shape.rs:169)               {name:7} {ns:6.2} ns/row");

        // group_bounds: a column whose neighbours differ where the mask is set.
        let mut acc = 0i64;
        let col: Vec<i64> = m.iter().map(|&b| { acc += b as i64; acc }).collect();
        let ns = time(|h| vec![h.leaf(ColData::i64(col.clone()))], |h, mut x| { let v = x.pop().unwrap(); let g = h.group_bounds(&v); std::hint::black_box(g); h.release(v); });
        println!("group_bounds (order.rs:141)      {name:7} {ns:6.2} ns/row");
    }

    // scatter: rows of 64 keys, each row 32 distinct keys each twice: first occurrences first
    // (grouped) or shuffled within the row (random).
    for name in ["sorted", "random"] {
        let mut keys = Vec::with_capacity(N);
        for row in 0..N / 64 {
            let mut k: Vec<i64> = (0..64).map(|i| (row * 64 + i % 32) as i64).collect();
            if name == "random" { shuffle(&mut k, &mut r); }
            keys.extend(k);
        }
        let ends: Vec<i64> = (1..=N / 64).map(|i| (i * 64) as i64).collect();
        let ns = time(|h| {
            let (k, v) = (h.leaf(ColData::i64(keys.clone())), h.leaf(ColData::i64(a.clone())));
            let kl = h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), k);
            let vl = h.list(BoundsIn::Ends(ColData::i64(ends.clone()).into()), v);
            vec![h.prod([kl, vl])]
        }, |h, mut x| { let s = h.scatter(x.pop().unwrap(), Red::Add); h.release(s); });
        println!("scatter add (scatter.rs:134,160) {name:7} {ns:6.2} ns/row");
    }
}
