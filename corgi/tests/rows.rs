#[path = "../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use col::{equal_idx, gather, gather_lanes, group_bounds, hash, sort_rows, survey};
use corgi::{Heap, Lens, Run};

fn ints(xs: &[i64]) -> col::Root { col::ints(xs.to_vec()) }

#[test]
fn stable_sort_starts_a_run_at_a_segment_boundary_even_on_a_tie() {
    let v = ints(&[3, 1, 3, 3, 5, 5]);
    assert_eq!(sort_rows(&v, &[]), (vec![1, 0, 2, 3, 4, 5], vec![true, true, false, false, true, false]));
    assert_eq!(sort_rows(&v, &[0, 3, 3, 6]), (vec![1, 0, 2, 3, 4, 5], vec![true, true, false, true, true, false]));
    assert_eq!(sort_rows(&ints(&[]), &[]), (vec![], vec![]));
}

#[test]
fn sorted_runs_and_column_operations() {
    let a = ints(&[1, 1, 2, 4]);
    let b = ints(&[1, 2, 2, 3]);
    assert_eq!(group_bounds(&a), [2, 3, 4]);
    assert_eq!(group_bounds(&b), [1, 3, 4]);
    assert_eq!(survey(&a, &b), [Run::Both(0, 2, 0, 1), Run::Both(2, 3, 1, 3), Run::B(3, 4), Run::A(3, 4)]);
    let hashes = hash(&a);
    assert_eq!(hashes[0], hashes[1]);
    assert_eq!(gather_lanes(&[Some(&a), None, Some(&b)], &[2, 0, 2], &[1, 3, 3]), ints(&[2, 4, 3]));
    assert_eq!(gather(&a, &[3, 1, 1]), ints(&[4, 1, 1]));
    assert_eq!(equal_idx(&a, &b, &[2, 1, 3], &[1, 2, 3]), [0, 1, 1]);
    assert_eq!(hashes, hash(&col::bytes(vec![1, 1, 2, 4])));
}

#[test]
fn spans_with_shared_and_individual_lengths() {
    let mut h = Heap::new();
    let a = h.i64(vec![1, 1, 2, 4]);
    let b = h.i64(vec![1, 2, 2, 3]);
    let shared = h.gather_spans(&[&a], &[0, 0], &[2, 0], Lens::All(2));
    let individual = h.gather_spans(&[&a, &b], &[1, 0, 1], &[1, 4, 3], Lens::Each(&[2, 0, 1]));
    assert_eq!(col::finish(&mut h, shared), ints(&[2, 4, 1, 1]));
    assert_eq!(col::finish(&mut h, individual), ints(&[2, 2, 3]));
}
