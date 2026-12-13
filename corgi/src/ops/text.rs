//! The text bucket. A string is a list of integers, its bytes (held as bytes) — the `"…"` literal
//! already constructs one — so there is no string type to add: the core never learns "text", and
//! the typer sees only `List<Int>` in and shapes out. Both ops are TOTAL over their input shape:
//! `Split` has no failure case (n delimiters make n+1 pieces), and `ParseInt` returns its failures
//! as a committed `Sum` lane rather than panicking on data — a malformed row is reachable by some
//! well-typed program, so it must be a value, not a crash.

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TextOp {
    Split(u8), // List<Int> -> List<List<Int>>   split each row's bytes at the delimiter; adjacent
               // delimiters and bare ends yield empty pieces, the delimiter byte is dropped.
    ParseInt,  // List<Int> -> Sum{Int | Unit}   parse each row as decimal: lane 0 (Ok) holds the
               // value; lane 1 (Err) counts the rows that are empty, non-digit, or past `i64`.
}
