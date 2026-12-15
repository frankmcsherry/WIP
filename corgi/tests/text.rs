//! Text bucket tests: the awkward rows the corpus programs don't dwell on — empty rows,
//! adjacent delimiters, overflow — since `Split` and `ParseInt` claim totality over every
//! well-typed input, not over the happy corpus.

#[path = "../support/columns.rs"]
pub mod columns;
use crate::columns as col;
use corgi::{show, Program, Shape};

fn run(src: &str, arg: &col::Root) -> String {
    let p = Program::compile_ml(src).expect("parse error");
    let out = p.run(arg.clone());
    let inferred = p.shape(&arg.root().shape()).expect("type error");
    assert_eq!(inferred, out.root().shape(), "typer disagrees with evaluator");
    show(&out)
}

/// a column of strings: one row of bytes per `&str`.
fn strings(rows: &[&str]) -> col::Root {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for r in rows {
        bytes.extend_from_slice(r.as_bytes());
        ends.push(bytes.len());
    }
    col::list(ends, col::bytes(bytes))
}

#[test]
fn split_keeps_empty_pieces() {
    // n delimiters -> n+1 pieces: adjacent delimiters and bare ends yield empty pieces, and an
    // empty row is one empty piece — never zero.
    let arg = strings(&["a,,b", "", ",x,"]);
    assert_eq!(
        run("input split \",\"", &arg),
        "List ends=[3, 4, 7] <List ends=[1, 1, 2, 2, 2, 3, 3] <[97, 98, 120]>>"
    );
}

#[test]
fn parse_int_is_total() {
    // malformed rows (empty, non-digit, a sign) land in the Err lane, which counts them; i64::MAX
    // is well-formed. Nothing panics.
    let arg = strings(&["42", "", "9x", "-7", "9223372036854775807"]);
    assert_eq!(
        run("input parse_int", &arg),
        "Sum tags=[0, 1, 1, 1, 0] [[42, 9223372036854775807], ()x3]"
    );
}

#[test]
fn parse_int_overflow_is_err_not_wrap() {
    // i64::MAX + 1: the checked accumulate rejects it — an Err row, not a wrapped value.
    let arg = strings(&["9223372036854775808"]);
    let out = run("input parse_int", &arg);
    assert!(out.starts_with("Sum tags=[1]"), "expected an Err row, got {out}");
}

#[test]
fn text_ops_reject_non_strings() {
    // the judge wants List<Int>; a bare Int column is a located type error, not an eval panic.
    let p = Program::compile_ml("input parse_int").unwrap();
    assert!(p.shape(&Shape::Int).is_err());
    let p = Program::compile_ml("input split \",\"").unwrap();
    assert!(p.shape(&Shape::Int).is_err());
    // and the delimiter must be one byte.
    assert!(Program::compile_ml("input split \",,\"").is_err());
}
