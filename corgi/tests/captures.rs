//! Shared rows inside an evaluation. Flat routes a captured or gathered list rather than copying
//! it, and reads through the route; these tests pin that the answers are those of the copies.

use corgi::{eval_graph, parse_ml, show, Value};

fn run(src: &str, input: Value) -> Value {
    let g = parse_ml(src).unwrap_or_else(|e| panic!("parse {src:?}: {e}"));
    eval_graph(&g, input)
}

fn seed(n: i64) -> Value {
    Value::i64(vec![n])
}

/// a list captured as the context of every element answers as gathering from the list.
#[test]
fn cap_list_of_a_list_agrees_with_gather() {
    let captured = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in \
         (xs, ys) cap_list map ((c, y) -> (y, c) get)",
        seed(6),
    );
    let via_gather = run(
        "let xs = input iota in let ys = xs map (y -> (y, 2) div) in (ys, xs) gather",
        seed(6),
    );
    assert_eq!(show(&captured), show(&via_gather));
    assert_eq!(show(&captured), "List ends=[6] <[0, 0, 1, 1, 2, 2]>");
}

/// gathering lists twice composes their row numbers, and a miss in the second gather reads as the
/// empty list, as it does without routes, not as row 0, which composing the positions first would
/// read.
#[test]
fn a_miss_survives_gathering_lists_twice() {
    let at = |n: i64| Value::List(vec![1].into(), Box::new(Value::i64(vec![n])));
    // one row holding the lists [7] and [9]
    let h = Value::List(vec![2].into(), Box::new(Value::List(vec![1, 2].into(), Box::new(Value::i64(vec![7, 9])))));
    let input = Value::Prod(vec![at(1), at(1), h]);
    let routed = run("let (p, q, h) = input in (q, (p, h) gather) gather", input.clone());
    let copied = run("let (p, q, h) = input in (q, (p, h) gather clone) gather", input);
    let empty = Value::List(vec![1].into(), Box::new(Value::List(vec![0].into(), Box::new(Value::i64(vec![])))));
    assert_eq!(routed, copied);
    assert_eq!(routed, empty);
}
