//! Check storage directly since value equality ignores integer widths.
//! Byte leaves matter for memory use and for hosts that borrow text.
use corgi::{Bounds, Leaf, Value};

fn storage(v: &Value) -> String {
    match v {
        Value::Prim(_) => match v.borrowed_leaf().unwrap() {
            Leaf::U8(_) => "byte", Leaf::I64(_) => "int", Leaf::F64Keys(_) => "float",
        }.into(),
        Value::Prod(fs) => format!("({})", fs.iter().map(storage).collect::<Vec<_>>().join(",")),
        Value::List(_, xs) => format!("[{}]", storage(xs)),
        _ => panic!("unexpected result {v:?}"),
    }
}

fn text(words: &[&str]) -> Value {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for w in words {
        bytes.extend_from_slice(w.as_bytes());
        ends.push(bytes.len());
    }
    Value::List(Bounds::offsets(ends), Box::new(Value::u8(bytes)))
}

#[test]
fn constants_keep_their_storage() {
    let ints = Value::i64(vec![1, 2, 3, 4]);
    let bytes = Value::u8(vec![1, 2, 3, 4]);
    let pair = Value::Prod(vec![text(&["ab", "c", "", "dog"]), text(&["x", "yz", "w", ""])]);
    let cases = [
        ("1", &ints, "byte"),
        ("300", &ints, "int"),
        ("\"dog\"", &ints, "[byte]"),
        ("((input, 2) gt, 1, 0) select", &ints, "byte"),
        ("((input, 2) gt, 300, 0) select", &ints, "int"),
        ("((input, 2) gt, input, 0) select", &bytes, "byte"),
        ("((input, 2) gt, input, 300) select", &bytes, "int"),
        ("((input, 2) gt, input, 0) select", &ints, "int"),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (_ -> 0), Bwd (_ -> 1))", &ints, "byte"),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (x -> x), Bwd (_ -> 1))", &bytes, "byte"),
        ("((input.0 len, 1) gt, \"dog\", input.1) select", &pair, "[byte]"),
        ("((input.0 len, 1) gt, input.0, \"dog\") select", &pair, "[byte]"),
        ("(input.0, \"dog\") append", &pair, "[byte]"),
        ("(input, 3) min", &bytes, "byte"),
        ("(input, 3) add", &bytes, "int"),
        ("(input, 300) min", &bytes, "int"),
        ("(input, 3) and", &bytes, "byte"),
        ("(input, 3) xor", &bytes, "byte"),
        ("(input, (input, 3) min) max", &bytes, "byte"),
        ("(input, 1) eq", &bytes, "byte"),
        ("input.0 sort", &pair, "[byte]"),
        ("((input, 7), (input, 300)) enlist", &bytes, "[((byte,byte),(byte,int))]"),
    ];
    for (src, input, expected) in cases {
        let g = corgi::optimize(&corgi::parse_ml(src).unwrap());
        assert_eq!(storage(&corgi::eval_graph(&g, input.clone())), expected, "{src}");
    }
}
