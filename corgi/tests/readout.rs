//! Reading a flat arena back out as a corgi value, as a host does at the end of an operation.
//! `into_corgi` moves what the arena wrote and shares what it left unchanged; neither is copied.

use corgi::flat::{bridge, heap::Heap, kernels::wise::Bin};
use corgi::Value;

/// The address of an integer leaf's buffer.
fn buffer(v: &Value) -> *const i64 {
    v.as_i64("readout test").unwrap().as_ptr()
}

#[test]
fn into_corgi_moves_computed_columns_and_shares_unchanged_inputs() {
    let input = Value::prod(vec![Value::i64(vec![1, 2, 3]), Value::i64(vec![10, 20, 30])]);
    let Some(fields) = input.fields() else { unreachable!() };
    let unchanged = buffer(&fields[1]);

    let mut h = Heap::new();
    let x = bridge::view(&mut h, &input);
    let a = h.field_of(&x, 0);
    let b = h.field_of(&x, 1);
    h.release(x);
    let kept = h.share(&b);
    let sum = h.bin(a, b, Bin::Add);
    let computed = h.ints(&sum).as_ptr();
    let out = h.prod([sum, kept]);

    let value = bridge::into_corgi(h, &input, out);
    assert_eq!(value, Value::prod(vec![Value::i64(vec![11, 22, 33]), Value::i64(vec![10, 20, 30])]));
    let Some(fields) = value.fields() else { panic!("a product expected") };
    assert_eq!(buffer(&fields[0]), computed, "the column the arena computed was copied, not moved");
    assert_eq!(buffer(&fields[1]), unchanged, "the unchanged input column was copied, not shared");
}
