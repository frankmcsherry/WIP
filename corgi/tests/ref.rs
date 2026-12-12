//! `Ref<List<T>>`: referenced list rows. A host may hold them (`Value::Ref`), and the readers
//! `get`/`gather`/`find`/`slices`/`len` accept a referenced list. The evaluator reads a reference as
//! a route to the rows it names, so `ref` and `clone` change nothing, and read-back can retain the input arena.
//! These tests pin that a referenced haystack answers exactly as the list it references, and that the
//! two spellings of a capture — by value and by reference — agree.

use corgi::{eval_graph, parse_ml, shape_of_value, show, Value};

fn run(src: &str, input: Value) -> Value {
    let g = parse_ml(src).unwrap_or_else(|e| panic!("parse {src:?}: {e}"));
    eval_graph(&g, input)
}

fn seed(n: i64) -> Value {
    Value::i64(vec![n])
}

/// a 3-row list over a 6-element payload
fn haystack() -> Value {
    Value::List(vec![2, 5, 6].into(), Box::new(Value::i64(vec![10, 11, 20, 21, 22, 30])))
}

/// `ref` and `clone` change nothing: a result holds the rows, not a reference to them.
#[test]
fn ref_and_clone_are_the_value() {
    let h = haystack();
    assert_eq!(run("input ref", h.clone()), h);
    assert_eq!(run("input ref clone", h.clone()), h);
    let p = Value::Prod(vec![Value::i64(vec![1, 2, 3]), h.clone()]);
    assert_eq!(shape_of_value(&run("input ref", p.clone())).to_string(), "(Int, List<Int>)");
    assert_eq!(run("input ref clone", p.clone()), p);
    // and `clone` of a value with no references is the value
    assert_eq!(run("input clone", p.clone()), p);
}


/// a list of references (row 0 holds three, row 1 two) into one arena of three rows, some named
/// more than once, and the lists those references name, copied out.
fn sub_list_references() -> (Value, Value) {
    use std::sync::Arc;
    let arena = Arc::new(Value::List(vec![1, 2, 4].into(), Box::new(Value::i64(vec![3, 7, 3, 1]))));
    let rows = Arc::new(vec![0, 1, 0, 2, 0]);
    let by_ref = Value::List(vec![3, 5].into(), Box::new(Value::Ref(arena, rows)));
    let by_val = Value::List(
        vec![3, 5].into(),
        Box::new(Value::List(vec![1, 2, 3, 5, 6].into(), Box::new(Value::i64(vec![3, 7, 3, 3, 1, 3])))),
    );
    (by_ref, by_val)
}

/// `clone` is deep: nested references come back as the lists they name.
#[test]
fn clone_removes_nested_references() {
    let (by_ref, by_val) = sub_list_references();
    assert_eq!(run("input clone", by_ref), by_val);
}

/// compare, sort, dedup and group read a referenced row as the list it names.
#[test]
fn order_reads_through_references() {
    let (by_ref, by_val) = sub_list_references();
    for op in ["sort", "dedup", "map (s -> (s, s)) group", "map (s -> (s, s) lt)"] {
        let r = run(&format!("input {op}"), by_ref.clone());
        let v = run(&format!("input {op}"), by_val.clone());
        assert_eq!(corgi::hash(&r), corgi::hash(&v), "{op}");
        assert_eq!(run("input clone", r), v, "{op}");
    }
}

/// a fold whose seed is a reference reads it as the rows it names.
#[test]
fn fold_state_from_a_reference() {
    use std::sync::Arc;
    let arena = Arc::new(Value::List(vec![2, 3].into(), Box::new(Value::i64(vec![5, 6, 7]))));
    let seed = Value::Ref(arena.clone(), Arc::new(vec![0, 1]));
    let xs = Value::List(vec![3, 4].into(), Box::new(Value::i64(vec![0, 1, 0, 1])));
    let out = run(
        "let (s, xs) = input in (s, xs) fold ((acc, x) -> (x, acc, acc) select)",
        Value::Prod(vec![seed.clone(), xs]),
    );
    assert_eq!(out, run("input clone", seed));
}

/// the codec carries a reference column as its row numbers and its arena once: same shape, same
/// rows, including a reference to an empty row.
#[test]
fn bytes_round_trip_a_reference() {
    use std::sync::Arc;
    let arena = Arc::new(Value::List(vec![2, 3, 3].into(), Box::new(Value::i64(vec![10, 11, 12]))));
    let r = Value::Prod(vec![Value::i64(vec![1, 2, 3]), Value::Ref(arena.clone(), Arc::new(vec![1, 0, 2]))]);
    let mut buf = Vec::new();
    corgi::bytes::write_to(&r, &mut buf).unwrap();
    assert_eq!(buf.len(), corgi::bytes::length_in_bytes(&r));
    let (back, used) = corgi::bytes::read_from(&buf).unwrap();
    assert_eq!((back, used), (r, buf.len()));
    // a row past its arena, or an arena that is not a list, is refused, not trusted
    for bad in [
        Value::Ref(arena, Arc::new(vec![3])),
        Value::Ref(Arc::new(Value::i64(vec![10])), Arc::new(vec![0])),
    ] {
        let mut buf = Vec::new();
        corgi::bytes::write_to(&bad, &mut buf).unwrap();
        assert!(corgi::bytes::read_from(&buf).is_err());
    }
}

/// every reader gives the same answer on `h ref` as on `h`.
#[test]
fn readers_agree_through_a_box() {
    let h = haystack();
    let idx = Value::i64(vec![1, 2, 0]);
    let lists = Value::List(vec![1, 3, 4].into(), Box::new(Value::i64(vec![1, 2, 0, 0])));
    let needles = Value::List(vec![1, 2, 3].into(), Box::new(Value::i64(vec![11, 21, 22, 5])));
    let ranges = Value::List(
        vec![1, 3, 4].into(),
        Box::new(Value::Prod(vec![Value::i64(vec![0, 0, 2, 0]), Value::i64(vec![2, 1, 3, 1])])),
    );
    for (name, lhs, by_value, by_ref) in [
        ("get", Some(idx), "let (i, h) = input in (i, h) get", "let (i, h) = input in (i, h ref) get"),
        ("gather", Some(lists), "let (i, h) = input in (i, h) gather", "let (i, h) = input in (i, h ref) gather"),
        ("find", Some(needles), "let (n, h) = input in (n, h) find", "let (n, h) = input in (n, h ref) find"),
        ("slices", Some(ranges), "let (r, h) = input in (r, h) slices", "let (r, h) = input in (r, h ref) slices"),
        ("len", None, "input len", "input ref len"),
    ] {
        let arg = match lhs {
            Some(l) => Value::Prod(vec![l, h.clone()]),
            None => h.clone(),
        };
        let a = run(by_value, arg.clone());
        let b = run(by_ref, arg);
        assert_eq!(a, b, "{name}: referenced haystack disagrees with the list");
    }
}

#[test]
fn cap_list_of_a_referenced_list_agrees_with_the_copy() {
    let by_ref = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in \
         (xs ref, ys) cap_list map ((c, y) -> (y, c) get)",
        seed(6),
    );
    let by_value = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in \
         (xs, ys) cap_list map ((c, y) -> (y, c) get)",
        seed(6),
    );
    let via_gather = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in (ys, xs) gather",
        seed(6),
    );
    assert_eq!(by_ref, by_value);
    assert_eq!(show(&by_ref), show(&via_gather));
    assert_eq!(show(&by_ref), "List ends=[6] <[0, 0, 1, 1, 2, 2]>");
}

/// `ref` of a product references its list fields, so `Field` is ordinary projection and a list
/// field comes back referenced; `clone` then copies just that field.
#[test]
fn field_of_a_referenced_product() {
    let out = run(
        "let xs = input iota in let p = (xs, xs map (y -> (y, 2) div)) in let b = p ref in (b.1 clone, b.0 clone)",
        seed(6),
    );
    let expect = run("let xs = input iota in (xs map (y -> (y, 2) div), xs)", seed(6));
    assert_eq!(out, expect);
    // and a list field of a referenced product comes back as a referenced LIST (spans), readable by `gather`
    let by_ref = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in let b = (xs, xs) ref in (ys, b.1) gather",
        seed(6),
    );
    let by_value = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in (ys, xs) gather",
        seed(6),
    );
    assert_eq!(by_ref, by_value);
    assert_eq!(show(&by_ref), "List ends=[6] <[0, 0, 1, 1, 2, 2]>");
}

/// the WCO step: per anchor, every element of the small side searches its anchor's range of a
/// shared adjacency held by reference. The ref spelling agrees with the copying one.
#[test]
fn wco_step_searches_through_references() {
    use std::sync::Arc;
    let anchors = 4;
    let adj_vals: Vec<i64> = (0..40).collect();
    let adj = Value::List(vec![adj_vals.len()].into(), Box::new(Value::i64(adj_vals)));
    let by_ref = Value::Ref(Arc::new(adj), Arc::new(vec![0; anchors]));
    let ranges = Value::List(
        vec![1, 2, 3, 4].into(),
        Box::new(Value::Prod(vec![Value::i64(vec![0, 10, 20, 30]), Value::i64(vec![10, 20, 30, 40])])),
    );
    let small = Value::List(vec![2, 4, 6, 8].into(), Box::new(Value::i64(vec![3, 9, 10, 15, 25, 29, 30, 99])));
    let prog = |adj: &str| {
        format!(
            "let (small, ranges, adj) = input in let hay = ((ranges len, 1) sub, (ranges, {adj}) slices) get in (small, hay) find"
        )
    };
    let arg = Value::Prod(vec![small, ranges, by_ref]);
    let a = run(&prog("adj"), arg.clone());
    let b = run(&prog("adj clone"), arg);
    assert_eq!(a, b);
    // row-relative (lo, hi) per needle: 3 -> (3,4), 9 -> (9,10) in [0,10); 10 -> (0,1), 15 -> (5,6) in
    // [10,20); 25 -> (5,6), 29 -> (9,10); 30 -> (0,1), 99 -> (10,10) (absent) in [30,40)
    assert_eq!(
        show(&a),
        "List ends=[2, 4, 6, 8] <([3, 9, 0, 5, 5, 9, 0, 10], [4, 10, 1, 6, 6, 10, 1, 10])>"
    );
}

/// a fold whose state is made by `ref` every round, over ragged rows (lengths 1 and n), is the
/// fold without it.
#[test]
fn fold_state_made_by_ref_each_round() {
    let n = 2000;
    let seed = Value::List(vec![1, 2].into(), Box::new(Value::i64(vec![0, 0])));
    let xs = Value::List(vec![1, 1 + n].into(), Box::new(Value::i64(vec![3; 1 + n])));
    let out = run(
        "let (s, xs) = input in (s ref, xs) fold ((acc, x) -> x iota ref)",
        Value::Prod(vec![seed, xs]),
    );
    assert_eq!(show(&out), "List ends=[3, 6] <[0, 1, 2, 0, 1, 2]>");
}

/// gathering a column of references twice composes their row numbers, and a miss in the second
/// gather names the arena's empty row: the result reads as the empty list, as gathering the lists
/// themselves twice does, not as row 0, which composing the positions first would read.
#[test]
fn a_miss_survives_gathering_references_twice() {
    let at = |n: i64| Value::List(vec![1].into(), Box::new(Value::i64(vec![n])));
    // one row holding the lists [7] and [9]
    let h = Value::List(vec![2].into(), Box::new(Value::List(vec![1, 2].into(), Box::new(Value::i64(vec![7, 9])))));
    let input = Value::Prod(vec![at(1), at(1), h]);
    let by_ref = run("let (p, q, h) = input in (q, (p, h map (x -> x ref)) gather) gather clone", input.clone());
    let by_val = run("let (p, q, h) = input in (q, (p, h) gather) gather", input);
    let empty = Value::List(vec![1].into(), Box::new(Value::List(vec![0].into(), Box::new(Value::i64(vec![])))));
    assert_eq!(by_ref, by_val);
    assert_eq!(by_ref, empty);
}

/// Reading a route back keeps its arena through both public boundaries.
#[test]
fn gather_and_graph_keep_shared_list_storage() {
    use corgi::flat::{bridge::{into_corgi, view}, heap::Heap};
    use std::sync::Arc;

    let arena = Arc::new(Value::List(corgi::Bounds::Stride(1024, 1), Box::new(Value::i64((0..1024).collect()))));
    let input = Value::Ref(arena.clone(), Arc::new(vec![0; 1024]));
    let expanded = Value::List(corgi::Bounds::Stride(1024, 1024), Box::new(Value::i64((0..1024).cycle().take(1024 * 1024).collect())));
    let hashes = corgi::hash(&expanded);
    let mut h = Heap::new();
    let x = view(&mut h, &input);
    let picked = h.gather_rows(&x, &(0..1024).rev().collect::<Vec<_>>());
    for result in [into_corgi(h, &input, picked), run("input", input.clone())] {
        let Value::Ref(backing, _) = &result else { panic!("lost the shared arena") };
        assert!(Arc::ptr_eq(backing, &arena));
        assert_eq!(corgi::bytes::length_in_bytes(&result), 16_456);
        assert_eq!(corgi::hash(&result), hashes);
    }
}

#[test]
fn clone_expands_only_its_own_output() {
    let (input, expected) = sub_list_references();
    assert_eq!(run("(input, input clone)", input.clone()), Value::Prod(vec![input, expected]));
}

/// A route over a product, list, and sum composes the reference's indices at the bottom.
#[test]
fn nested_gather_keeps_the_arena_and_the_order_of_rows() {
    use corgi::flat::{bridge::{to_corgi, view}, heap::Heap};
    use std::sync::Arc;

    let arena = Arc::new(haystack());
    let refs = Value::Ref(arena.clone(), Arc::new(vec![2, 0, 1]));
    let sum = Value::sum(vec![0, 0, 0], vec![refs, Value::Unit(0)]);
    let v = Value::Prod(vec![Value::List(vec![1, 3].into(), Box::new(sum))]);
    let mut h = Heap::new();
    let x = view(&mut h, &v);
    let g = h.gather_rows(&x, &[1, 0, 1]);
    let Value::Prod(fields) = to_corgi(&mut h, &g) else { panic!() };
    let Value::List(ends, elems) = &fields[0] else { panic!() };
    assert_eq!(ends.to_vec(), [2, 3, 5]);
    let Value::Sum(_, lanes) = elems.as_ref() else { panic!() };
    let Value::Ref(backing, rows) = &lanes[0] else { panic!() };
    assert!(Arc::ptr_eq(backing, &arena));
    assert_eq!(rows.as_slice(), [0, 1, 2, 0, 1]);
}

#[test]
fn a_missed_reference_reads_back_as_an_encodable_empty_row() {
    use corgi::flat::{bridge::{to_corgi, view}, heap::Heap};
    let input = Value::Ref(haystack().into(), vec![2, 0].into());
    let mut h = Heap::new();
    let x = view(&mut h, &input);
    let g = h.gather_rows(&x, &[1, usize::MAX, 0]);
    let output = to_corgi(&mut h, &g);
    assert!(matches!(output, Value::Ref(..)));
    let mut bytes = Vec::new();
    corgi::bytes::write_to(&output, &mut bytes).unwrap();
    assert_eq!(corgi::bytes::read_from(&bytes).unwrap().0, output);
    let expected = Value::List(vec![2, 2, 3].into(), Box::new(Value::i64(vec![10, 11, 30])));
    assert_eq!(run("input clone", output), expected);
}
