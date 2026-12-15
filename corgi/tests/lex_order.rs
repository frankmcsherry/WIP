//! Lists order lexicographically: `sort`, `sort_limit` and `dedup` agree with Rust's slice order
//! on strings, nested lists and lists of pairs.

#[path = "../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use corgi::{Program};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// one row holding all of `strs`, as `List<List<Int>>` held as bytes.
fn one_row(strs: &[Vec<u8>]) -> col::Root {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for s in strs {
        bytes.extend_from_slice(s);
        ends.push(bytes.len());
    }
    let inner = col::list(ends, col::bytes(bytes));
    col::list(vec![strs.len()], inner)
}

fn rows_of(v: &col::Root) -> Vec<Vec<u8>> {
    let inner = v.root().child(0).unwrap();
    let bytes = inner.child(0).unwrap().integers();
    let ends: Vec<_> = inner.ends().iter().map(|&x| x as usize).collect();
    (0..ends.len()).map(|i| bytes[if i == 0 { 0 } else { ends[i - 1] }..ends[i]].iter().map(|&x| x as u8).collect()).collect()
}

#[test]
fn strings_sort_lexicographically() {
    let mut rng = Rng(7);
    for trial in 0..40 {
        let n = 1 + rng.below(300) as usize;
        let alphabet: &[u8] = if trial % 2 == 0 { b"\x00ab\xff" } else { b"ab" };
        let strs: Vec<Vec<u8>> = (0..n)
            .map(|_| (0..rng.below(if trial % 3 == 0 { 20 } else { 5 })).map(|_| alphabet[rng.below(alphabet.len() as u64) as usize]).collect())
            .collect();
        let mut want = strs.clone();
        want.sort();
        let arg = one_row(&strs);
        let sorted = Program::compile_ml("input sort").unwrap().run(arg.clone());
        assert_eq!(rows_of(&sorted), want, "sort, trial {trial}");
        for k in [1usize, 3, 10, 1000] {
            let got = Program::compile_ml(&format!("input sort_limit {k}")).unwrap().run(arg.clone());
            assert_eq!(rows_of(&got), want[..k.min(n)].to_vec(), "sort_limit {k}, trial {trial}");
        }
        let mut dedup = want.clone();
        dedup.dedup();
        let got = Program::compile_ml("input dedup").unwrap().run(arg.clone());
        assert_eq!(rows_of(&got), dedup, "dedup, trial {trial}");
    }
}

/// rows of `List<Int>` lists held as `i64`s, several rows: the general (non-byte) path, per-row blocks.
#[test]
fn number_lists_sort_lexicographically_per_row() {
    let mut rng = Rng(11);
    for trial in 0..40 {
        let rows: Vec<Vec<Vec<i64>>> = (0..1 + rng.below(5))
            .map(|_| (0..rng.below(80)).map(|_| (0..rng.below(6)).map(|_| rng.below(3) as i64 - 1).collect()).collect())
            .collect();
        let (mut outer, mut inner, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        for row in &rows {
            for l in row {
                vals.extend_from_slice(l);
                inner.push(vals.len());
            }
            outer.push(inner.len());
        }
        let arg = col::list(outer, col::list(inner, col::ints(vals)));
        let flat = |v: &col::Root| -> Vec<Vec<i64>> {
            let inner = v.root().child(0).unwrap();
            let p = inner.child(0).unwrap().integers();
            let ends: Vec<_> = inner.ends().iter().map(|&x| x as usize).collect();
            (0..ends.len()).map(|i| (if i == 0 { 0 } else { ends[i - 1] }..ends[i]).map(|j| p[j]).collect()).collect()
        };
        let k = 4;
        let (mut want_sort, mut want_lim) = (Vec::new(), Vec::new());
        for row in &rows {
            let mut r = row.clone();
            r.sort();
            want_lim.extend(r.iter().take(k).cloned());
            want_sort.extend(r);
        }
        let got = Program::compile_ml("input sort").unwrap().run(arg.clone());
        assert_eq!(flat(&got), want_sort, "sort, trial {trial}");
        let got = Program::compile_ml(&format!("input sort_limit {k}")).unwrap().run(arg.clone());
        assert_eq!(flat(&got), want_lim, "sort_limit, trial {trial}");
    }
}

#[test]
fn sort_limit_saturates_at_the_end_of_each_row() {
    use corgi::{Builder, CmpOp, NumOp};
    for input in [
        col::list(vec![1, 2], col::ints(vec![2, 1])),
        col::list(vec![0, 3, 3, 5], col::ints(vec![3, 1, 2, 5, 4])),
        col::list(vec![1, 2], col::unit(2)), // no sort levels: final truncation only
        col::list(vec![0, 0], col::ints(vec![])),
        col::list(vec![], col::ints(vec![])),
    ] {
        for (k, reference) in [
            (usize::MAX, "input sort"),
            (0, "(0 iota, input) gather"),
            (1, "let xs = input sort in ((xs len, 1) min iota, xs) gather"),
        ] {
            let mut b = Builder::<NumOp>::default();
            let i = b.input();
            let out = b.add(CmpOp::SortLimit(k), vec![i]);
            let p = Program::from_graph(b.finish(out));
            assert_eq!(p.shape(&input.root().shape()), Ok(input.root().shape()));
            let expected = Program::compile_ml(reference).unwrap().run(input.clone());
            assert_eq!(p.run(input.clone()), expected, "limit {k}, input {input:?}");
        }
    }
}

#[test]
fn sort_limit_ignores_payload_free_key_fields() {
    let keys = col::prod(vec![
        col::unit(4),
        col::ints(vec![3, 1, 2, 1]),
        col::prod(vec![col::unit(4), col::unit(4)]),
    ]);
    let input = col::list(vec![4], keys);
    let got = Program::compile_ml("input sort_limit 2").unwrap().run(input);
    let expected = col::list(
        vec![2], col::prod(vec![
            col::unit(2),
            col::ints(vec![1, 1]),
            col::prod(vec![col::unit(2), col::unit(2)]),
        ]));
    assert_eq!(got, expected);

    let nested = col::list(
        vec![4], col::list(vec![2, 2, 5, 6], col::unit(6)));
    let got = Program::compile_ml("input sort_limit 3").unwrap().run(nested);
    let expected = col::list(
        vec![3], col::list(vec![0, 1, 3], col::unit(3)));
    assert_eq!(got, expected);
}
