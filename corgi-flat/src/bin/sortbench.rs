//! The arrangement sort DDIR asks for (corgi's `sort_blocks`, one segment) against the flat
//! engine's `sort_rows`, on random keys of the shapes DDIR's workloads sort most.
//!
//! `sortbench [ROWS [SEGMENT [KEY]]]`: rows sorted within segments of about SEGMENT rows (default one
//! segment), only the key named KEY if given; best of five per side, ns per row; checks that the
//! permutations agree.

use corgi::Value;
use corgi_flat::bridge::to_flat;
use corgi_flat::heap::{Ends, Heap};
use std::time::Instant;

#[cfg(feature = "mi")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn ints(&mut self, n: usize, below: u64) -> Value { Value::i64((0..n).map(|_| (self.next() % below) as i64).collect()) }
    /// Lists of 1 to 8 integers below 100.
    fn int_lists(&mut self, n: usize) -> Value {
        let (mut ends, mut xs) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n {
            let len = 1 + self.next() % 8;
            for _ in 0..len { xs.push((self.next() % 100) as i64); }
            ends.push(xs.len());
        }
        Value::List(ends.into(), Box::new(Value::i64(xs)))
    }
    /// Lists of `shared` equal integers and then 1 to 8 integers below 100.
    fn int_lists_shared(&mut self, n: usize, shared: usize) -> Value {
        let (mut ends, mut xs) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n {
            xs.extend(std::iter::repeat_n(7, shared));
            let len = 1 + self.next() % 8;
            for _ in 0..len { xs.push((self.next() % 100) as i64); }
            ends.push(xs.len());
        }
        Value::List(ends.into(), Box::new(Value::i64(xs)))
    }
    /// Words of 3 to 12 lowercase letters, as `List<Int>` held in bytes.
    fn text(&mut self, n: usize) -> Value {
        let (mut ends, mut bytes) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n {
            let len = 3 + self.next() % 10;
            for _ in 0..len { bytes.push(b'a' + (self.next() % 26) as u8); }
            ends.push(bytes.len());
        }
        Value::List(ends.into(), Box::new(Value::u8(bytes)))
    }
    /// Words of `shared` equal bytes and then 3 to 12 random letters.
    fn text_shared(&mut self, n: usize, shared: usize) -> Value {
        let (mut ends, mut bytes) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n {
            bytes.extend(std::iter::repeat_n(b'a', shared));
            let len = 3 + self.next() % 10;
            for _ in 0..len { bytes.push(b'a' + (self.next() % 26) as u8); }
            ends.push(bytes.len());
        }
        Value::List(ends.into(), Box::new(Value::u8(bytes)))
    }
}

fn main() {
    let n: usize = std::env::args().nth(1).and_then(|a| a.parse().ok()).unwrap_or(100_000);
    // Segments of this many rows on average (labels as DDIR passes them); 0 for one segment.
    let seg: u64 = std::env::args().nth(2).and_then(|a| a.parse().ok()).unwrap_or(0);
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let cases: Vec<(&str, Value)> = vec![
        ("Int", rng.ints(n, n as u64)),
        ("(Int, Int)", Value::Prod(vec![rng.ints(n, n as u64 / 4), rng.ints(n, n as u64)])),
        ("(Int, ())", Value::Prod(vec![rng.ints(n, n as u64), Value::Unit(n)])),
        ("(Int, Int, Int)", Value::Prod(vec![rng.ints(n, 100), rng.ints(n, 100), rng.ints(n, n as u64)])),
        ("(Int, (Int, Int))", Value::Prod(vec![rng.ints(n, n as u64 / 4), Value::Prod(vec![rng.ints(n, 1000), rng.ints(n, n as u64)])])),
        // Fields too wide to share a word: 62 bits each.
        ("(Wide, Wide)", Value::Prod(vec![rng.ints(n, 1 << 62), rng.ints(n, 1 << 62)])),
        ("(Int, Wide, Wide)", Value::Prod(vec![rng.ints(n, 100), rng.ints(n, 1 << 62), rng.ints(n, 1 << 62)])),
        ("Text", rng.text(n)),
        ("(Text, Text)", Value::Prod(vec![rng.text(n), rng.text(n)])),
        ("(Int, Text, Text)", Value::Prod(vec![rng.ints(n, n as u64 / 8), rng.text(n), rng.text(n)])),
        ("List<Int>", rng.int_lists(n)),
        // Lists sharing a 48-element prefix: a pass per shared position, unless the span is skipped.
        ("List<Int>, 48 shared", rng.int_lists_shared(n, 48)),
        // Text sharing a 48-byte prefix: a pass per shared window, where corgi #166 skips the span.
        ("Text, 48 shared", rng.text_shared(n, 48)),
        ("(Int, Text)", Value::Prod(vec![rng.ints(n, 100), rng.text(n)])),
    ];
    // The same keys already sorted, which a sort should notice in one pass per column.
    let sorted: Vec<(String, Value)> = cases.iter().filter(|(k, _)| matches!(*k, "Int" | "(Int, Int)" | "Text" | "List<Int>" | "List<Int>, 48 shared"))
        .map(|(k, v)| (format!("{k}, sorted input"), corgi::arrange::gather(v, &corgi::arrange::sort_blocks(&[], v).0))).collect();
    let cases: Vec<(String, Value)> = cases.into_iter().map(|(k, v)| (k.to_string(), v)).chain(sorted).collect();
    let labels: Vec<u64> = if seg == 0 { Vec::new() } else {
        let mut l = 0;
        (0..n).map(|_| { if rng.next().is_multiple_of(seg) { l += 1; } l }).collect()
    };
    // Flat takes segment ends where corgi takes labels; each side's conversion from the labels
    // DDIR passes is inside its timing.
    let ends_of = |labels: &[u64]| -> Vec<i64> {
        let mut e: Vec<i64> = (1..labels.len()).filter(|&i| labels[i] != labels[i - 1]).map(|i| i as i64).collect();
        e.push(n as i64);
        e
    };
    println!("segments: {}", ends_of(&labels).len());
    println!("| key | rows | corgi ns/row | flat ns/row | flat / corgi | same order |\n|---|---:|---:|---:|---:|---|");
    let only = std::env::args().nth(3);
    for (name, v) in cases {
        if only.as_deref().is_some_and(|k| k != name.as_str()) { continue; }
        let (mut tc, mut tf) = (f64::MAX, f64::MAX);
        let (mut pc, mut pf) = (Vec::new(), Vec::new());
        for _ in 0..5 {
            let t = Instant::now();
            pc = corgi::arrange::sort_blocks(&labels, &v).0;
            tc = tc.min(t.elapsed().as_secs_f64());
            let mut h = Heap::new();
            let x = to_flat(&mut h, &v);
            let t = Instant::now();
            let ends = ends_of(&labels);
            pf = h.sort_rows(&x, Ends::Col(&ends)).0;
            tf = tf.min(t.elapsed().as_secs_f64());
        }
        let per = |t: f64| t * 1e9 / n as f64;
        println!("| {name} | {n} | {:.1} | {:.1} | {:.2} | {} |", per(tc), per(tf), tf / tc, pc == pf);
    }
}
