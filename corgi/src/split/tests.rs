//! Splitting changes how often work runs and not what comes out.

use crate::flat::eval::Eval;
use crate::{columns as col, optimize, parse_ml, parse_ml_in, publish, Builder, Graph, Handle, Heap, HostKernel, HostOp, NumOp, Root, Scope, Shape};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

fn run(g: &Graph<NumOp>, x: &Root, whole: bool) -> Root {
    let mut h = Heap::new();
    let arg = x.import(&mut h);
    let mut eval = Eval::default();
    eval.whole = whole;
    let out = eval.try_run(&mut h, g, arg).unwrap_or_else(|e| panic!("{}", e.0));
    publish(&mut h, out).unwrap()
}

/// Negate, counting the rows it is given.
struct Counted(AtomicUsize);
impl HostKernel for Counted {
    fn name(&self) -> &str { "counted" }
    fn input(&self) -> &Shape { &Shape::Int }
    fn output(&self) -> &Shape { &Shape::Int }
    fn eval(&self, h: &mut Heap<'_>, x: Handle) -> Handle {
        self.0.fetch_add(h.rows(&x), Relaxed);
        let out = h.ints(&x).iter().map(|v| -v).collect();
        h.release(x);
        h.i64(out)
    }
}

/// How many rows `counted` is given by a program on `x`.
fn rows_counted(program: &str, x: &Root) -> usize {
    let kernel = Arc::new(Counted(AtomicUsize::new(0)));
    let mut b = Builder::default();
    let i = b.input();
    let out = b.add(NumOp::Host(HostOp(kernel.clone())), vec![i]);
    let mut scope = Scope::default();
    scope.word("counted", b.finish(out)).unwrap();
    let g = parse_ml_in(program, &scope).unwrap();
    let want = run(&g, x, true);
    kernel.0.store(0, Relaxed);
    assert!(run(&g, x, false) == want, "{program}");
    kernel.0.load(Relaxed)
}

#[test]
fn shared_work_runs_once() {
    // Four rows of (three numbers, a list): lists of 5, 0, 2 and 1.
    let x = col::prod(vec![col::stride(3, 4, col::ints((0..12).collect())), col::list(vec![5, 5, 7, 8], col::ints((0..8).collect()))]);
    for (rows, program) in [
        // Literals: once, however far from the literal, and with one another.
        (3, "let (a, v) = input in [1, 2, 3] map (x -> x call counted)"),
        (6, "let (a, v) = input in let w = [1, 2, 3] map (x -> x call counted) in (w fold_add, w) cap_list map ((s, x) -> (s, x) add call counted)"),
        // What is captured: once for each row with elements.
        (9, "input cap_list map ((a, x) -> (a map (y -> y call counted) fold_add, x) add)"),
        // And with one captured beside it, or behind another capture.
        (9, "let (a, v) = input in ((v len, a), v) cap_list map (((n, a), x) -> (a map (y -> y call counted) fold_add, (n, x) add) add)"),
        (9, "input cap_list map ((a, x) -> (a, [7, 8]) cap_list map ((a, y) -> a map (z -> z call counted) fold_add))"),
        // Elements dropped in between: 0, 2, 4, 6 are left, of two rows.
        (6, "input cap_list map ((a, x) -> (((x, 1) and, 1) xor, (a, x))) filter map ((a, x) -> (a map (y -> y call counted) fold_add, x) add)"),
        // The elements themselves are not shared.
        (8, "input cap_list map ((a, x) -> x call counted)"),
    ] {
        assert_eq!(rows_counted(program, &x), rows, "{program}");
    }
}

/// Programs over lists `a`, `b` and `z`, a list of small numbers `o`, a position `i` and a mask `m`.
struct Random(u64);
impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
    fn int(&mut self, d: usize) -> String {
        if d == 0 { return ["i", "m", "3"][self.below(3)].into(); }
        match self.below(7) {
            0 => format!("{} len", self.list(d - 1)),
            1 => format!("{} fold_add", self.list(d - 1)),
            2 => format!("({}, {}) add", self.int(d - 1), self.int(d - 1)),
            3 => format!("{} hash", self.list(d - 1)),
            _ => format!("({}, {}) get", self.int(d - 1), self.list(d - 1)),
        }
    }
    fn list(&mut self, d: usize) -> String {
        if d == 0 { return ["a", "b", "z", "o", "[4, 1, 3]"][self.below(5)].into(); }
        let d = d - 1;
        match self.below(14) {
            0 => format!("{} map (v -> (v, 3) mul)", self.list(d)),
            1 => format!("{} map (v -> v hash)", self.list(d)),
            2 => format!("({}, {}) zip map ((x, y) -> (x, y) xor)", self.list(d), self.list(d)),
            3 => format!("({}, {}) append", self.list(d), self.list(d)),
            4 => format!("({}, {}) cap_list map ((k, v) -> (k, v) add)", self.int(d), self.list(d)),
            5 => format!("({}, {}) cap_list map ((l, v) -> (l sort fold_add, v) add)", self.list(d), self.list(d)),
            6 => format!("{} map (v -> ((v, 1) and, v)) filter", self.list(d)),
            7 => format!("(m, {}, {}) select", self.list(d), self.list(d)),
            8 => format!("{} chunk 8 flatten", self.list(d)),
            9 => format!("{} sort", self.list(d)),
            10 => format!("({} map (v -> (v, 63) and), {}) gather", self.list(d), self.list(d)),
            11 => format!("{} scan_add", self.list(d)),
            12 => format!("({}, 3 iota) cap_list map ((x, j) -> (j, x) get)", self.list(d)),
            _ => format!("(0, {}) fold ((s, v) -> (({}, s) add, v) add) enlist", self.list(d), ["2", "[5, 6] fold_add"][self.below(2)]),
        }
    }
}

/// Random programs on what is captured: by lists of no elements, one and several, at one depth and
/// at two, alone and with elements dropped, and in one arm of a match.
#[test]
fn split_or_whole_agree() {
    let captures = [
        "BODY",
        "((a, b, z, o, m), (i, 4) rem iota) cap_list map (((a, b, z, o, m), i) -> BODY) fold_add",
        "((a, b, z, o, m), (i, 4) rem iota) cap_list map (((a, b, z, o, m), i) -> ((i, 1) and, (a, b, z, o, m, i))) filter map ((a, b, z, o, m, i) -> BODY) fold_add",
        "((a, z, o, m, i), b chunk 8) cap_list map (((a, z, o, m, i), b) -> ((a, z, o, m, i), b) cap_list map (((a, z, o, m, i), v) -> let b = a in (BODY, v) xor) fold_add) fold_add",
        "((a, b, m, i), z chunk 8) cap_list map (((a, b, m, i), z) -> (z, a chunk 8) cap_list map ((z, a) -> let i = a len in let b = z in let o = a map (v -> (v, 7) and) in let m = 1 in BODY) fold_add) fold_add",
        "((a, b, z, o, i), (i, m) branch Two) cap_sum match (L (((a, b, z, o, i), j) -> let m = 1 in BODY), R (((a, b, z, o, i), j) -> 0))",
    ];
    let rows = 40;
    let wide = |n: usize, salt: i64| col::ints((0..n as i64).map(|i| (i + salt).wrapping_mul(0x5E3779B97F4A7C15) >> 2).collect());
    // Lists of 0 to 32 elements.
    let list = |salt: usize| {
        let mut end = 0;
        let ends: Vec<usize> = (0..rows).map(|r| { end += (r * 7 + salt) % 33; end }).collect();
        col::list(ends, wide(end, salt as i64))
    };
    let small = |k: i64, n: i64| col::ints((0..rows as i64).map(|r| r * k % n).collect());
    let input = col::prod(vec![list(1), list(2), list(3), col::stride(5, rows, col::ints((0..5 * rows as i64).map(|i| i * 7 % 60).collect())), small(31, 60), small(1, 2)]);
    for seed in 0..200u64 {
        let mut r = Random(seed.wrapping_mul(0x9E3779B97F4A7C15));
        let depth = 1 + r.below(4);
        let body = r.int(depth);
        for capture in captures {
            let program = format!("enum Two = L | R in let (a, b, z, o, i, m) = input in {}", capture.replace("BODY", &body));
            let g = parse_ml(&program).unwrap_or_else(|e| panic!("{program}: {e}"));
            for g in [optimize(&g), g] {
                assert!(run(&g, &input, false) == run(&g, &input, true), "{program}");
            }
        }
    }
}
