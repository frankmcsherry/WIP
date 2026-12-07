//! Storage widths: `eval_graph` (the flat evaluator) stores each integer leaf as the reference
//! evaluator does.
//! Values compare equal across `u8` and `i64` storage, so these tests compare the storage itself.
//! A byte where corgi kept bytes matters downstream: it is an eighth of the memory, and a host
//! reading the value may expect it.

use corgi::{Bounds, Value};

/// The corpus programs (`programs/*.col`, see `tests/corpus.rs`): each one's seed `n` and text.
fn corpus() -> Vec<(String, u64, String)> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("programs");
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let path = e.unwrap().path();
        if path.extension().is_none_or(|e| e != "col") { continue; }
        let (mut n, mut prog) = (8, String::new());
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            if let Some(r) = line.strip_prefix("# n =") { n = r.trim().parse().unwrap(); }
            else if !line.trim_start().starts_with('#') { prog.push_str(line.trim()); prog.push(' '); }
        }
        out.push((path.file_name().unwrap().to_string_lossy().into_owned(), n, prog));
    }
    out.sort();
    out
}

/// Each leaf's storage, in the value's structure.
fn storage(v: &Value) -> String {
    match v {
        // The storage is not public, but its name leads the leaf's debug form.
        Value::Prim(p) => format!("{p:?}").split('(').next().unwrap().to_string(),
        Value::Unit(_) => "()".into(),
        Value::Prod(fs) => format!("({})", fs.iter().map(storage).collect::<Vec<_>>().join(", ")),
        Value::List(_, xs) => format!("[{}]", storage(xs)),
        Value::Sum(_, lanes) => format!("<{}>", lanes.iter().map(storage).collect::<Vec<_>>().join(" | ")),
        Value::Ref(arena, _) => format!("&{}", storage(arena)),
    }
}

/// The program's result under each evaluator, with their storage compared: flat stores no leaf
/// wider than the reference does.
/// It may store one narrower: corgi widens bytes blended with an empty `i64` lane (an enum's
/// unused lane, say), where flat ignores the empty lane.
fn same_storage(src: &str, input: &Value) -> Result<(), String> {
    let g = corgi::optimize(&corgi::parse_ml(src).unwrap_or_else(|e| panic!("{src}: parse: {e}")));
    let want = corgi::reference::eval_graph(&g, input.clone());
    let got = corgi::eval_graph(&g, input.clone());
    assert_eq!(want, got, "{src}: values differ");
    let (w, o) = (storage(&want), storage(&got));
    let leaves = |s: &str| s.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty()).map(str::to_string).collect::<Vec<_>>();
    let (lw, lo) = (leaves(&w), leaves(&o));
    assert_eq!(lw.len(), lo.len(), "{src}: reference stores {w}, flat stores {o}");
    if lw.iter().zip(&lo).all(|(a, b)| a == b || (a == "I64" && b == "U8")) { Ok(()) } else { Err(format!("{src}: reference stores {w}, flat stores {o}")) }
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
    let cases: Vec<(&str, &Value)> = vec![
        ("1", &ints),
        ("300", &ints),
        ("\"dog\"", &ints),
        ("((input, 2) gt, 1, 0) select", &ints),
        ("((input, 2) gt, 300, 0) select", &ints),
        ("((input, 2) gt, input, 0) select", &bytes),
        ("((input, 2) gt, input, 300) select", &bytes),
        ("((input, 2) gt, input, 0) select", &ints),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (_ -> 0), Bwd (_ -> 1))", &ints),
        ("enum D = Fwd int | Bwd int in ((input, 2) gt, input inject Fwd, input inject Bwd) select match (Fwd (x -> x), Bwd (_ -> 1))", &bytes),
        ("((input.0 len, 1) gt, \"dog\", input.1) select", &pair),
        ("((input.0 len, 1) gt, input.0, \"dog\") select", &pair),
        ("(input.0, \"dog\") append", &pair),
        ("(input, 3) min", &bytes),
        ("(input, 3) add", &bytes),
        ("(input, 300) min", &bytes),
        ("(input, 3) and", &bytes),
        ("(input, 3) xor", &bytes),
        ("(input, (input, 3) min) max", &bytes),
        ("(input, 1) eq", &bytes),
        ("input.0 sort", &pair),
        ("((input, 7), (input, 300)) enlist", &bytes),
    ];
    let bad: Vec<String> = cases.iter().filter_map(|(src, input)| same_storage(src, input).err()).collect();
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn corpus_keeps_its_storage() {
    let mut bad = Vec::new();
    for (who, n, prog) in corpus() {
        if let Err(e) = same_storage(&prog, &Value::i64(vec![n as i64])) { bad.push(format!("{who}: {e}")); }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}
