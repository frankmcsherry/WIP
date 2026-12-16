//! `Fold` and `FoldScan` against a plain per-row reference: each row's state starts at its seed and
//! the body runs on that one row, one element at a time. The lockstep evaluation must agree row for
//! row, whatever the row lengths (none, all empty, one row, uniform as offsets or as a stride,
//! already longest-first, ragged, one row much longer than the rest) and whatever the state's shape
//! (a leaf, a tuple, a list, a sum, a sum of lists, references, and unit).

#[path = "../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use corgi::{eval_graph, parse_ml, Builder, Graph, NumOp, Op};

enum Partition { Stride(usize, usize), Ends(Vec<usize>) }

use crate::columns::{gather, gather_lanes};

fn rng(seed: u64) -> impl FnMut() -> u64 {
    let mut s = seed | 1;
    move || {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        s
    }
}

fn ends(lens: &[usize]) -> Vec<usize> {
    lens.iter().scan(0, |e, &l| { *e += l; Some(*e) }).collect()
}

/// the row-length patterns, each as the list's bounds.
fn patterns(next: &mut impl FnMut() -> u64) -> Vec<(&'static str, Partition)> {
    let mut lens = |n: usize, lo: u64, hi: u64| -> Vec<usize> { (0..n).map(|_| (lo + next() % (hi - lo)) as usize).collect() };
    let ragged = lens(40, 0, 9);
    let full = lens(25, 1, 9);
    let mut descending = lens(12, 0, 7);
    descending.sort_by(|a, b| b.cmp(a));
    let one = lens(1, 0, 12);
    vec![
        ("no rows", Partition::Ends(vec![])),
        ("all empty", Partition::Ends(vec![0; 5])),
        ("all empty, stride", Partition::Stride(0, 4)),
        ("one row", Partition::Ends(ends(&one))),
        ("one row, long", Partition::Ends(vec![37])),
        ("uniform, offsets", Partition::Ends(ends(&[4; 7]))),
        ("uniform, stride", Partition::Stride(4, 7)),
        ("one each, offsets", Partition::Ends(ends(&[1; 9]))),
        ("one each, stride", Partition::Stride(1, 9)),
        ("longest first", Partition::Ends(ends(&descending))),
        ("longest first, then empty rows", Partition::Ends(ends(&[5, 3, 3, 1, 0, 0]))),
        ("uniform, then empty rows", Partition::Ends(ends(&[4, 4, 4, 0, 0]))),
        ("shortest first", Partition::Ends(ends(&(0..9).collect::<Vec<_>>()))),
        ("ragged", Partition::Ends(ends(&ragged))),
        ("ragged, no empty rows", Partition::Ends(ends(&full))),
        ("one long row among short", Partition::Ends(ends(&[2, 0, 30, 1, 3]))),
    ]
}

fn ints(next: &mut impl FnMut() -> u64, n: usize, m: u64) -> Vec<i64> {
    (0..n).map(|_| (next() % m) as i64).collect()
}

/// a `List<Int>` of `n` rows, each 0..3 elements.
fn short_lists(next: &mut impl FnMut() -> u64, n: usize) -> col::Root {
    let lens: Vec<usize> = (0..n).map(|_| (next() % 4) as usize).collect();
    let total = lens.iter().sum();
    col::list(ends(&lens), col::ints(ints(next, total, 100)))
}

fn norm(v: col::Root) -> col::Root {
    eval_graph(&parse_ml("input clone").unwrap(), v)
}

/// a two-lane sum over `n` rows with random tags; `lane(k)` builds a lane of `k` rows.
fn two_lanes(next: &mut impl FnMut() -> u64, n: usize, mut lane: impl FnMut(&mut dyn FnMut() -> u64, usize) -> col::Root) -> col::Root {
    let tags: Vec<usize> = (0..n).map(|_| (next() % 2) as usize).collect();
    let ones = tags.iter().filter(|&&t| t == 1).count();
    let lanes = vec![lane(next, n - ones), lane(next, ones)];
    col::sum(tags, lanes)
}

fn fold_graph(body: &Graph<NumOp>, scan: bool) -> Graph<NumOp> {
    let mut b = Builder::default();
    let i = b.input();
    let body = Box::new(body.clone());
    let o = b.add(if scan { Op::FoldScan(body) } else { Op::Fold(body) }, vec![i]);
    b.finish(o)
}

/// the reference: per row, the body over one row at a time. The row's final state, and (for a
/// scan) its outputs in order.
fn per_row(body: &Graph<NumOp>, seed: &col::Root, list: &col::Root, scan: bool) -> Vec<(col::Root, Vec<col::Root>)> {
    let vals = col::child(list, 0);
    let mut start = 0;
    list.root().ends().iter().map(|&x| x as usize)
        .enumerate()
        .map(|(r, end)| {
            let mut acc = gather(seed, &[r]);
            let mut outs = Vec::new();
            for p in start..end {
                let out = eval_graph(body, col::prod(vec![acc, gather(&vals, &[p])]));
                if scan {
                    let [state, o] = [0, 1].map(|i| col::child(&out, i));
                    acc = state;
                    outs.push(o);
                } else {
                    acc = out;
                }
            }
            start = end;
            (acc, outs)
        })
        .collect()
}

/// run `body` as a Fold and as a FoldScan over `list` from `seed`, and compare every row with the
/// per-row reference.
fn check(what: &str, body_src: &str, scan: bool, seed: &col::Root, list: &col::Root) {
    let body = parse_ml(body_src).unwrap_or_else(|e| panic!("{body_src}: {e}"));
    let out = eval_graph(&fold_graph(&body, scan), col::prod(vec![seed.clone(), list.clone()]));
    let expect = per_row(&body, seed, list, scan);
    let (state, outs) = if scan {
        let [s, o] = [0, 1].map(|i| col::child(&out, i));
        (s, Some(o))
    } else {
        (out, None)
    };
    assert_eq!(state.len(), expect.len(), "{what}: row count");
    for (r, (acc, routs)) in expect.into_iter().enumerate() {
        assert_eq!(norm(gather(&state, &[r])), norm(acc), "{what}: row {r}'s state");
        if let Some(o) = &outs {
            let got = norm(gather(o, &[r]));
            assert_eq!(&*got.root().ends(), &[routs.len() as i64], "{what}: row {r}'s output count");
            if !routs.is_empty() {
                let srcs: Vec<_> = routs.iter().map(Some).collect();
                let want = gather_lanes(&srcs, &(0..routs.len()).collect::<Vec<_>>(), &vec![0; routs.len()]);
                assert_eq!(col::child(&got, 0), norm(want), "{what}: row {r}'s outputs");
            }
        }
    }
}

#[test]
fn fold_and_foldscan_match_a_per_row_reference() {
    let mut next = rng(0x9E37_79B9_7F4A_7C15);
    let pats = patterns(&mut next);
    for (pattern, bounds) in pats {
        let (n, total) = match &bounds {
            Partition::Stride(k, n) => (*n, k * n),
            Partition::Ends(xs) => (xs.len(), xs.last().copied().unwrap_or(0)),
        };
        let wrap = |v| match &bounds {
            Partition::Stride(k, n) => col::stride(*k, *n, v),
            Partition::Ends(xs) => col::list(xs.clone(), v),
        };
        let list = wrap(col::ints(ints(&mut next, total, 10)));
        let refs = |next: &mut dyn FnMut() -> u64| {
            let mut g = || next();
            col::prod(vec![short_lists(&mut g, n), short_lists(&mut g, n)])
        };
        // (state, seed, fold body, foldscan body): the scan body returns (state, output).
        let cases: Vec<(&str, col::Root, &str, &str)> = vec![
            (
                "a leaf",
                col::ints(ints(&mut next, n, 100)),
                "let (a, x) = input in ((a, 3) mul, x) add",
                "let (a, x) = input in let b = ((a, 3) mul, x) add in (b, (b, x))",
            ),
            (
                "a tuple",
                col::prod(vec![col::ints(ints(&mut next, n, 100)), col::ints(ints(&mut next, n, 100))]),
                "let ((s, c), x) = input in (((s, 3) mul, x) add, (c, 1) add)",
                "let ((s, c), x) = input in ((((s, 3) mul, x) add, (c, 1) add), s)",
            ),
            (
                "a growing list",
                short_lists(&mut next, n),
                "let (a, x) = input in (a, x enlist) append",
                "let (a, x) = input in let b = (a, x enlist) append in (b, b len)",
            ),
            (
                "a list mapped in place",
                short_lists(&mut next, n),
                "let (a, x) = input in (x, a) cap_list map ((x, v) -> ((v, 3) mul, x) add)",
                "let (a, x) = input in ((x, a) cap_list map ((x, v) -> ((v, 3) mul, x) add), a)",
            ),
            (
                "a sum",
                two_lanes(&mut next, n, |g, k| col::ints((0..k).map(|_| (g() % 100) as i64).collect())),
                "enum E = Even int | Odd int in let (a, x) = input in \
                 let v = ((a unwrap, 3) mul, x) add in (x and 1, v inject Odd, v inject Even) select",
                "enum E = Even int | Odd int in let (a, x) = input in \
                 let v = ((a unwrap, 3) mul, x) add in let s = (x and 1, v inject Odd, v inject Even) select in (s, (a, s))",
            ),
            (
                "a sum of lists",
                two_lanes(&mut next, n, |g, k| short_lists(&mut || g(), k)),
                "enum L = P List(int) | Q List(int) in let (a, x) = input in \
                 let v = (a unwrap, x enlist) append in (x and 1, v inject Q, v inject P) select",
                "enum L = P List(int) | Q List(int) in let (a, x) = input in \
                 let v = (a unwrap, x enlist) append in ((x and 1, v inject Q, v inject P) select, v)",
            ),
            (
                "references",
                refs(&mut next),
                "let ((p, q), x) = input in ((x and 1, q, p) select, (x and 1, p, q) select)",
                "let ((p, q), x) = input in (((x and 1, q, p) select, (x and 1, p, q) select), p)",
            ),
            (
                "unit",
                col::unit(n),
                "let (a, x) = input in a",
                "let (a, x) = input in (a, x)",
            ),
            (
                "a leaf, a list and a sum",
                col::prod(vec![
                    col::ints(ints(&mut next, n, 100)),
                    short_lists(&mut next, n),
                    two_lanes(&mut next, n, |g, k| col::ints((0..k).map(|_| (g() % 100) as i64).collect())),
                ]),
                "enum E = Even int | Odd int in let ((s, l, e), x) = input in \
                 (((s, 3) mul, x) add, (l, x enlist) append, (x and 1, s inject Odd, e unwrap inject Even) select)",
                "enum E = Even int | Odd int in let ((s, l, e), x) = input in \
                 ((((s, 3) mul, x) add, (l, x enlist) append, (x and 1, s inject Odd, e unwrap inject Even) select), l)",
            ),
        ];
        for (state, seed, fold, scan) in &cases {
            check(&format!("{pattern}, {state} (fold)"), fold, false, seed, &list);
            check(&format!("{pattern}, {state} (foldscan)"), scan, true, seed, &list);
        }
        // the elements themselves lists: each round gathers whole rows of the payload.
        let nested = wrap(short_lists(&mut next, total));
        let seed = col::ints(ints(&mut next, n, 100));
        check(&format!("{pattern}, list elements"), "let (a, x) = input in ((a, 3) mul, x fold_add) add", false, &seed, &nested);
        check(
            &format!("{pattern}, list elements (foldscan)"),
            "let (a, x) = input in let b = ((a, 3) mul, x fold_add) add in (b, x)",
            true,
            &seed,
            &nested,
        );
    }
}
