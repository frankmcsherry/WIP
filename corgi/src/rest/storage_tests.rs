//! Check storage directly since value equality ignores integer widths.
//! Byte leaves matter for memory use and for hosts that borrow text.

use super::{Data, Field, Lay};
use crate::columns as col;

fn storage(v: Field) -> String {
    match v.value.nodes[v.index].kind {
        Data::Leaf(Lay::Int(_, crate::flat::col::Width::W1), _) => "byte".into(),
        // A constant (width zero) has no width of its own: it is bytes when its value is.
        Data::Leaf(Lay::Int(k, crate::flat::col::Width::W0), _) if (0..=255).contains(&k) => "byte".into(),
        Data::Leaf(Lay::Float, _) => "float".into(),
        Data::Leaf(_, _) => "int".into(),
        Data::Prod { count, .. } => format!("({})", (0..count).map(|i| storage(v.child(i).unwrap())).collect::<Vec<_>>().join(",")),
        Data::List { .. } => format!("[{}]", storage(v.child(0).unwrap())),
        _ => panic!("unexpected result"),
    }
}

fn text(words: &[&str]) -> col::Root {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for w in words {
        bytes.extend_from_slice(w.as_bytes());
        ends.push(bytes.len());
    }
    col::list(ends, col::bytes(bytes))
}

#[test]
fn constants_keep_their_storage() {
    let ints = col::ints(vec![1, 2, 3, 4]);
    let bytes = col::bytes(vec![1, 2, 3, 4]);
    let pair = col::prod(vec![text(&["ab", "c", "", "dog"]), text(&["x", "yz", "w", ""])]);
    let cases = [
        ("1", &ints, "byte"),
        ("300", &ints, "int"),
        ("\"dog\"", &ints, "[byte]"),
        ("((input, 2) gt, 1, 0) select", &ints, "byte"),
        ("((input, 2) gt, 300, 0) select", &ints, "int"),
        ("((input, 2) gt, input, 0) select", &bytes, "byte"),
        ("((input, 2) gt, input, 300) select", &bytes, "int"),
        ("((input, 2) gt, input, 0) select", &ints, "byte"),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (_ -> 0), Bwd (_ -> 1))", &ints, "byte"),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (x -> x), Bwd (_ -> 1))", &bytes, "byte"),
        ("((input.0 len, 1) gt, \"dog\", input.1) select", &pair, "[byte]"),
        ("((input.0 len, 1) gt, input.0, \"dog\") select", &pair, "[byte]"),
        ("(input.0, \"dog\") append", &pair, "[byte]"),
        ("(input, 3) min", &bytes, "byte"),
        ("(input, 3) add", &bytes, "byte"),
        ("(input, 300) min", &bytes, "byte"),
        ("(input, 3) and", &bytes, "byte"),
        ("(input, 3) xor", &bytes, "byte"),
        ("(input, (input, 3) min) max", &bytes, "byte"),
        ("(input, 1) eq", &bytes, "byte"),
        ("input.0 sort", &pair, "[byte]"),
        ("((input, 7), (input, 300)) enlist", &bytes, "[((byte,byte),(byte,int))]"),
    ];
    let mut wrong = Vec::new();
    for (src, input, expected) in cases {
        let g = crate::optimize(&crate::parse_ml(src).unwrap());
        let got = storage(crate::eval_graph(&g, input.clone()).root());
        if got != expected { wrong.push(format!("{src}: {got}, expected {expected}")); }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
