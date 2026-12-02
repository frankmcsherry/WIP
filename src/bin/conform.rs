//! Differential checks against corgi: each case is a corgi program (ML text) and an input shape.
//! The program is parsed and optimized by corgi, translated op by op into a flat program, and
//! both run on the same random inputs; their results are compared as plain vectors. A case whose
//! program uses an op the flat evaluator lacks reports which op.
//!
//! `conform` runs every case; `conform NAME` runs the cases whose name contains NAME;
//! `conform --time` also times both at 65,536 rows.

use corgi::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op as COp, Pred, Red, Scalar, Shape, TextOp, Value};
use corgi_flat::col::ColData;
use corgi_flat::eval::{Builder, Eval, Op, Program};
use corgi_flat::kernels::{gather::GatherOp, order::OrderOp, rows::{Red as R, RowsOp}, shape::ShapeOp, wise::WiseOp};
use corgi_flat::kernels::wise::{Bin, Num, Pred as P, Shift};
use corgi_flat::col::Kind;
use corgi_flat::heap::{BoundsIn, Const, Heap, Shape as FShape, TagsIn, V};
use corgi_flat::inspect::Plain;
use std::time::Instant;

// ---- translation ---------------------------------------------------------------------------

fn translate(g: &Graph<NumOp>) -> Result<Program, String> {
    let mut b = Builder::default();
    for node in g.nodes() {
        match node {
            NodeRef::Input => { b.input(); }
            NodeRef::Tuple(xs) => { b.tuple(xs); }
            NodeRef::Op(op, x) => { let o = op_of(op)?; b.op(o, x); }
        }
    }
    Ok(b.finish(g.output()))
}

fn num(s: &Scalar) -> Num {
    match s {
        Scalar::Int(k) => Num::I(*k),
        // corgi holds a float constant as its order key; undo it.
        Scalar::Float(k) => { let b = if k >> 63 == 1 { k ^ (1 << 63) } else { !k }; Num::F(f64::from_bits(b)) }
    }
}

fn bin(b: &BinOp) -> Bin {
    match b { BinOp::Add => Bin::Add, BinOp::Sub => Bin::Sub, BinOp::Mul => Bin::Mul, BinOp::Div => Bin::Div, BinOp::Rem => Bin::Rem }
}

fn bits(b: &corgi::BitOp) -> Bin {
    use corgi::BitOp as B;
    match b { B::AddB64 => Bin::Add, B::SubB64 => Bin::Sub, B::MulB64 => Bin::Mul, B::And => Bin::And, B::Or => Bin::Or, B::Xor => Bin::Xor }
}

fn red(r: &Red) -> R {
    match r { Red::Add => R::Add, Red::Mul => R::Mul, Red::Min => R::Min, Red::Max => R::Max, Red::All => R::All, Red::Any => R::Any }
}

fn pred(p: &Pred) -> P {
    match p { Pred::Eq => P::Eq, Pred::Ne => P::Ne, Pred::Lt => P::Lt, Pred::Le => P::Le, Pred::Gt => P::Gt, Pred::Ge => P::Ge }
}

fn flat_shape(s: &Shape) -> FShape {
    match s {
        Shape::Int => FShape::Leaf(Kind::I64),
        Shape::Float => FShape::Leaf(Kind::F64),
        Shape::Unit => FShape::Prod(vec![]),
        Shape::Prod(ss) => FShape::Prod(ss.iter().map(flat_shape).collect()),
        Shape::Sum(ss) => FShape::Sum(ss.iter().map(flat_shape).collect()),
        Shape::List(s) => FShape::List(Box::new(flat_shape(s))),
        Shape::Ref(s) => flat_shape(s),
    }
}

/// Row `r` of a plain value, as a constant.
fn const_of(p: &Plain, r: usize) -> Const {
    match p {
        Plain::Ints(xs) => Const::Int(xs[r]),
        Plain::Floats(xs) => Const::Float(f64::from_bits(xs[r])),
        Plain::Tuple(fs) => Const::Tuple(fs.iter().map(|f| const_of(f, r)).collect()),
        Plain::List(ends, inner) => {
            let a = if r == 0 { 0 } else { ends[r - 1] };
            Const::List((a..ends[r]).map(|i| const_of(inner, i)).collect())
        }
        Plain::Sum(..) => panic!("sum constants"),
    }
}

fn op_of(op: &NumOp) -> Result<Op, String> {
    Ok(match op {
        NumOp::Core(c) => match c {
            COp::Field(i) => Op::Field(*i),
            COp::Lit(v) => Op::Lit(const_of(&plain(v), 0)),
            COp::Unit => Op::Unit,
            COp::Select => WiseOp::Select.into(),
            COp::Enlist => ShapeOp::Enlist.into(),
            COp::Zip => ShapeOp::Zip.into(),
            COp::Transpose => ShapeOp::Transpose.into(),
            COp::Flatten => ShapeOp::Flatten.into(),
            COp::Chunk(k) => ShapeOp::Chunk(*k).into(),
            COp::Cut => ShapeOp::Cut.into(),
            COp::Filter => GatherOp::Filter.into(),
            COp::Append => GatherOp::Append.into(),
            COp::CapList => GatherOp::CapList.into(),
            COp::Gather => GatherOp::Gather.into(),
            COp::Range => RowsOp::Range.into(),
            COp::Iota => RowsOp::Iota.into(),
            COp::Inject(t, shapes) => ShapeOp::Inject(*t, shapes.iter().map(|s| s.as_ref().map(flat_shape).unwrap_or(FShape::Prod(vec![]))).collect()).into(),
            COp::Branch(n) => GatherOp::Branch(*n).into(),
            COp::Unwrap => GatherOp::Unwrap.into(),
            COp::Hash => OrderOp::Hash.into(),
            COp::Pattern(_) => Op::Id,
            COp::Ref => Op::Ref,
            COp::Clone => Op::Clone,
            COp::Len => ShapeOp::Len.into(),
            COp::MapList(g) => Op::Map(translate(g)?),
            COp::Fold(g) => Op::Fold(translate(g)?),
            COp::FoldScan(g) => Op::FoldScan(translate(g)?),
            COp::MapSum(arms) => Op::MapSum(arms.iter().map(|(k, g)| translate(g).map(|p| (*k, p))).collect::<Result<_, _>>()?),
            other => return Err(format!("{other:?}")),
        },
        NumOp::Arith(a) => match a {
            ArithOp::Bin(b) => WiseOp::Bin(bin(b)).into(),
            ArithOp::BinImm(b, k) => WiseOp::BinK(bin(b), num(k), false).into(),
            ArithOp::ImmBin(k, b) => WiseOp::BinK(bin(b), num(k), true).into(),
            ArithOp::Bits(b) => WiseOp::Bin(bits(b)).into(),
            ArithOp::BitsImm(b, k) => WiseOp::BinK(bits(b), Num::I(*k), false).into(),
            ArithOp::ImmBits(k, b) => WiseOp::BinK(bits(b), Num::I(*k), true).into(),
            ArithOp::Shift(s, n) => WiseOp::Shift(match s {
                corgi::ShiftOp::ShlB64 => Shift::Shl, corgi::ShiftOp::ShrB64 => Shift::Shr,
                corgi::ShiftOp::RotlB64 => Shift::Rotl, corgi::ShiftOp::RotrB64 => Shift::Rotr,
            }, *n).into(),
            ArithOp::Neg => WiseOp::Neg.into(),
            ArithOp::ToFloat => WiseOp::ToFloat.into(),
            ArithOp::Reduce(r) => RowsOp::Reduce(red(r)).into(),
            ArithOp::Scan(r) => RowsOp::Scan(red(r)).into(),
        },
        NumOp::Cmp(c) => match c {
            CmpOp::Rel(p) => WiseOp::Cmp(pred(p)).into(),
            CmpOp::RelImm(p, k) => WiseOp::CmpK(pred(p), num(k)).into(),
            CmpOp::Min => WiseOp::Bin(Bin::Min).into(),
            CmpOp::Max => WiseOp::Bin(Bin::Max).into(),
            CmpOp::MinImm(k) => WiseOp::BinK(Bin::Min, num(k), false).into(),
            CmpOp::MaxImm(k) => WiseOp::BinK(Bin::Max, num(k), false).into(),
            CmpOp::SortBy => OrderOp::SortBy.into(),
            CmpOp::SortLimit(k) => OrderOp::SortLimit(*k).into(),
            CmpOp::Adjacent => OrderOp::Adjacent.into(),
            CmpOp::Find => OrderOp::Find.into(),
            other => return Err(format!("{other:?}")),
        },
        NumOp::Text(t) => match t {
            TextOp::Split(d) => RowsOp::Split(*d).into(),
            TextOp::ParseInt => return Err("ParseInt".into()),
        },
        NumOp::Host(_) => return Err("Host".into()),
    })
}

// Keep the imports used even before every family is translated.
#[allow(dead_code)]
fn _unused(_: CmpOp, _: Pred, _: TextOp) {}

// ---- values ----------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
    fn below(&mut self, n: u64) -> u64 { self.next() % n }
}

/// A random corgi value of `shape` with `rows` rows. Integers are small, so equal keys repeat.
fn random(rng: &mut Rng, shape: &Shape, rows: usize) -> Value {
    match shape {
        Shape::Int => Value::i64((0..rows).map(|_| rng.below(11) as i64 - 5).collect()),
        Shape::Float => Value::f64((0..rows).map(|_| (rng.below(2001) as f64 - 1000.0) / 8.0).collect()),
        Shape::Unit => Value::Unit(rows),
        Shape::Prod(ss) if ss.is_empty() => Value::Unit(rows),
        Shape::Prod(ss) => Value::Prod(ss.iter().map(|s| random(rng, s, rows)).collect()),
        Shape::List(s) => {
            let mut ends = Vec::with_capacity(rows);
            let mut total = 0;
            for _ in 0..rows { total += rng.below(5) as usize; ends.push(total); }
            Value::List(corgi::Bounds::offsets(ends), Box::new(random(rng, s, total)))
        }
        Shape::Sum(ss) => {
            let tags: Vec<usize> = (0..rows).map(|_| rng.below(ss.len() as u64) as usize).collect();
            let lanes = ss.iter().enumerate().map(|(l, s)| random(rng, s, tags.iter().filter(|&&t| t == l).count())).collect();
            Value::sum(tags, lanes)
        }
        Shape::Ref(_) => panic!("no random references"),
    }
}

fn is_int(v: &Value) -> bool { matches!(corgi::shape_of_value(v), Shape::Int) }

/// A corgi value, built into the arena.
fn to_flat(h: &mut Heap, v: &Value) -> V {
    match v {
        Value::Prim(_) if is_int(v) => h.leaf(ColData::i64(v.as_i64("to_flat").unwrap().into_owned())),
        Value::Prim(_) => h.leaf(ColData::f64(v.as_f64("to_flat").unwrap())),
        Value::Unit(n) => h.unit(*n),
        Value::Prod(fs) => { let fs: Vec<V> = fs.iter().map(|f| to_flat(h, f)).collect(); h.prod(fs) }
        Value::List(b, xs) => {
            let e = to_flat(h, xs);
            h.list(BoundsIn::Ends(ColData::i64(b.to_vec().into_iter().map(|e| e as i64).collect()).into()), e)
        }
        Value::Sum(tags, lanes) => {
            let n = v.len();
            let ls: Vec<V> = lanes.iter().map(|l| to_flat(h, l)).collect();
            let t = TagsIn::Column { tags: (0..n).map(|i| tags.tag_at(i) as u8).collect(), offs: (0..n).map(|i| tags.offset_at(i) as i64).collect() };
            h.sum(t, ls)
        }
        Value::Ref(arena, rows) => {
            let a = to_flat(h, arena);
            let g = h.gather(&[&a], &vec![0; rows.len()], rows);
            h.release(a);
            g
        }
    }
}

/// A corgi value as plain vectors.
fn plain(v: &Value) -> Plain {
    match v {
        Value::Prim(_) if is_int(v) => Plain::Ints(v.as_i64("plain").unwrap().into_owned()),
        Value::Prim(_) => Plain::Floats(v.as_f64("plain").unwrap().into_iter().map(f64::to_bits).collect()),
        Value::Unit(_) => Plain::Tuple(Vec::new()),
        Value::Prod(fs) => Plain::Tuple(fs.iter().map(plain).collect()),
        Value::List(b, xs) => Plain::List(b.to_vec(), Box::new(plain(xs))),
        Value::Sum(tags, lanes) => {
            let n = v.len();
            let at: Vec<(usize, usize)> = (0..n).map(|i| (tags.tag_at(i), tags.offset_at(i))).collect();
            let lanes = lanes.iter().enumerate().map(|(l, lane)| {
                let offs: Vec<usize> = at.iter().filter(|(t, _)| *t == l).map(|&(_, o)| o).collect();
                pick(&plain(lane), &offs)
            }).collect();
            Plain::Sum(at.iter().map(|&(t, _)| t).collect(), lanes)
        }
        Value::Ref(arena, rows) => pick(&plain(arena), rows),
    }
}

fn pick(p: &Plain, at: &[usize]) -> Plain {
    // Plain::pick is crate-private; rebuild it through a heap round trip would be heavier, so
    // pick by hand for the forms corgi lanes take.
    match p {
        Plain::Ints(xs) => Plain::Ints(at.iter().map(|&i| xs[i]).collect()),
        Plain::Floats(xs) => Plain::Floats(at.iter().map(|&i| xs[i]).collect()),
        Plain::Tuple(fs) => Plain::Tuple(fs.iter().map(|f| pick(f, at)).collect()),
        Plain::List(ends, inner) => {
            let (mut out, mut picks) = (Vec::new(), Vec::new());
            for &i in at {
                let (a, z) = (if i == 0 { 0 } else { ends[i - 1] }, ends[i]);
                picks.extend(a..z);
                out.push(picks.len());
            }
            Plain::List(out, Box::new(pick(inner, &picks)))
        }
        Plain::Sum(tags, lanes) => {
            let mut rank = vec![0; tags.len()];
            let mut seen = vec![0; lanes.len()];
            for (i, &t) in tags.iter().enumerate() { rank[i] = seen[t]; seen[t] += 1; }
            let lanes = (0..lanes.len()).map(|l| {
                let offs: Vec<usize> = at.iter().filter(|&&i| tags[i] == l).map(|&i| rank[i]).collect();
                pick(&lanes[l], &offs)
            }).collect();
            Plain::Sum(at.iter().map(|&i| tags[i]).collect(), lanes)
        }
    }
}

// ---- cases -----------------------------------------------------------------------------------

fn ints() -> Shape { Shape::Int }
fn list(s: Shape) -> Shape { Shape::List(Box::new(s)) }
fn pair(a: Shape, b: Shape) -> Shape { Shape::Prod(vec![a, b]) }

fn floats() -> Shape { Shape::Float }
fn triple(a: Shape, b: Shape, c: Shape) -> Shape { Shape::Prod(vec![a, b, c]) }
fn sum2(a: Shape, b: Shape) -> Shape { Shape::Sum(vec![a, b]) }
fn text() -> Shape { list(ints()) }

fn cases() -> Vec<(&'static str, &'static str, Shape)> {
    let ii = || pair(ints(), ints());
    vec![
        // families 1 and 6: headers and the evaluator
        ("field", "input.1", pair(ints(), list(ints()))),
        ("ref-clone", "input map (x -> x ref) map (x -> x clone)", list(list(ints()))),
        ("unit", "input unit", ints()),
        ("lit", "(input, 7)", ints()),
        ("enlist", "input enlist", ints()),
        ("zip", "(input.0, input.1) zip", pair(list(ints()), list(ints()))),
        ("transpose", "input transpose", list(ii())),
        ("cap-list", "(input.0, input.1) cap_list", pair(ints(), list(ints()))),
        ("inject", "enum N = I int | F float in input inject I", ints()),
        ("map", "input map (x -> ((x, 3) mul, 1) add)", list(ints())),
        ("map-tuple", "input map ((a, b) -> (b, a))", list(ii())),
        ("fold", "let (s, xs) = input in (s, xs) fold ((acc, x) -> (acc, x) add)", pair(ints(), list(ints()))),
        ("fold-pair", "let (s, xs) = input in ((s, 0), xs) fold ((acc, x) -> ((acc.0, x) add, (acc.1, 1) add))", pair(ints(), list(ints()))),
        ("foldscan", "let (s, xs) = input in (s, xs) foldscan ((acc, x) -> ((acc, x) add, (acc, x) mul))", pair(ints(), list(ints()))),
        ("match", "input match (0 (x -> (x, 1) add), 1 (x -> (x, 2) mul))", sum2(ints(), ints())),
        ("map-variant", "input map_variant 1 (h -> (h, 100) add)", sum2(ints(), ints())),
        // family 2: moving data
        ("gather", "(input.0, input.1) gather", pair(ints(), list(ints()))),
        ("gather-list", "(input.0, input.1) gather", pair(list(ints()), list(text()))),
        ("filter", "input map (x -> ((x, 0) gt, x)) filter", list(ints())),
        ("cut", "input map (x -> ((x, 0) eq, x)) cut", list(ints())),
        ("chunk", "input chunk 2", list(ints())),
        ("flatten", "input flatten", list(list(ints()))),
        ("append", "(input.0, input.1) append", pair(list(ints()), list(ints()))),
        ("select", "(input.0, input.1, input.2) select", triple(ints(), ints(), ints())),
        ("select-imm", "((input, 0) gt, input, 0) select", ints()),
        ("branch", "(input, (input, 0) gt) branch 2", ints()),
        ("unwrap", "input unwrap", sum2(ints(), ints())),
        // family 3: element-wise
        ("add", "(input.0, input.1) add", ii()),
        ("sub", "(input.0, input.1) sub", ii()),
        ("mul", "(input.0, input.1) mul", ii()),
        ("div", "(input.0, input.1) div", ii()),
        ("rem", "(input.0, input.1) rem", ii()),
        ("add-imm", "(input, 3) add", ints()),
        ("sub-imm", "(input, 3) sub", ints()),
        ("imm-sub", "(3, input) sub", ints()),
        ("div-imm", "(input, 3) div", ints()),
        ("rem-imm", "(input, 3) rem", ints()),
        ("neg", "input neg", ints()),
        ("min", "(input.0, input.1) min", ii()),
        ("max-imm", "(input, 0) max", ints()),
        ("eq", "(input.0, input.1) eq", ii()),
        ("lt-imm", "(input, 0) lt", ints()),
        ("ge", "(input.0, input.1) ge", ii()),
        ("eq-pairs", "(input.0, input.1) eq", pair(ii(), ii())),
        ("lt-lists", "(input.0, input.1) lt", pair(text(), text())),
        ("and", "(input.0, input.1) and", ii()),
        ("xor", "(input.0, input.1) xor", ii()),
        ("shr", "input shr_b64 1", ints()),
        ("float-add", "(input.0, input.1) add", pair(floats(), floats())),
        ("float-div", "(input.0, input.1) div", pair(floats(), floats())),
        ("to-float", "input to_float", ints()),
        // family 4: per list row
        ("len", "input len", list(ints())),
        ("range", "(input.0, input.1) range", ii()),
        ("iota", "input iota", ints()),
        ("fold-add", "input fold_add", list(ints())),
        ("fold-min", "input fold_min", list(ints())),
        ("fold-max", "input fold_max", list(ints())),
        ("fold-any", "input map (x -> (x, 0) gt) fold_any", list(ints())),
        ("scan-add", "input scan_add", list(ints())),
        ("scan-max", "input scan_max", list(ints())),
        ("split", "input split \"0\"", text()),
        // family 5: order
        ("sort-by", "input sort_by", list(ii())),
        ("sort", "input sort", list(ints())),
        ("sort-text", "input sort", list(text())),
        ("sort-limit", "input sort_limit 3", list(ints())),
        ("dedup", "input dedup", list(ints())),
        ("group", "input group", list(ii())),
        ("adjacent", "input adjacent", list(ints())),
        ("find", "let (n, h) = input in (n, h sort) find", pair(list(ints()), list(ints()))),
        ("hash", "input hash", ii()),
        ("hash-group", "input map (w -> (w, ())) hash_group map ((k, rows) -> (k clone, rows len)) sort", list(ints())),
    ]
}

/// Run one case: Ok(rows checked), or the reason it was not run or did not match.
fn check(name: &str, src: &str, shape: &Shape, time: bool) -> Result<String, String> {
    let g = corgi::parse_ml(src).map_err(|e| format!("parse: {e}"))?;
    let g = corgi::optimize(&g);
    let prog = translate(&g).map_err(|op| format!("unsupported: {op}"))?;
    let mut rng = Rng(0x9e3779b97f4a7c15 ^ name.len() as u64);
    for rows in [0usize, 1, 7, 100] {
        let input = random(&mut rng, shape, rows);
        let expect = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| plain(&corgi::eval_graph(&g, input.clone()))))
            .map_err(|_| "corgi panicked".to_string())?;
        let mut h = Heap::new();
        let v = to_flat(&mut h, &input);
        let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { let out = Eval::default().run(&mut h, &prog, v); h.flat(&out); h.plain(&out) }))
            .map_err(|_| format!("flat panicked at {rows} rows"))?;
        if got != expect { return Err(format!("differs at {rows} rows: corgi {expect:?}, flat {got:?}").chars().take(400).collect()); }
    }
    if !time { return Ok("ok".into()); }
    let rows = 65_536;
    let input = random(&mut rng, shape, rows);
    let (mut tc, mut tf) = (f64::MAX, f64::MAX);
    let mut ev = Eval::default();
    let reps: usize = std::env::var("CONFORM_REPS").ok().and_then(|r| r.parse().ok()).unwrap_or(5);
    for _ in 0..reps {
        let i = input.clone();
        let t = Instant::now();
        let out = corgi::eval_graph(&g, i);
        tc = tc.min(t.elapsed().as_secs_f64());
        drop(out);
        let mut h = Heap::new();
        let v = to_flat(&mut h, &input);
        let t = Instant::now();
        let out = ev.run(&mut h, &prog, v);
        h.flat(&out);
        tf = tf.min(t.elapsed().as_secs_f64());
    }
    Ok(format!("ok | {:.1} | {:.1} | {:.2}", tc * 1e9 / rows as f64, tf * 1e9 / rows as f64, tf / tc))
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let time = args.iter().any(|a| a == "--time");
    let filter = args.iter().find(|a| !a.starts_with("--")).cloned();
    if std::env::var("CONFORM_DEBUG").is_err() { std::panic::set_hook(Box::new(|_| {})); }
    let (mut ok, mut bad, mut missing) = (0, 0, 0);
    println!("| case | result{} |", if time { " | corgi ns/row | flat ns/row | flat / corgi" } else { "" });
    println!("|---|---{}|", if time { "|---:|---:|---:" } else { "" });
    for (name, src, shape) in cases() {
        if filter.as_ref().is_some_and(|f| !name.contains(f.as_str())) { continue; }
        match check(name, src, &shape, time) {
            Ok(r) => { ok += 1; println!("| {name} | {r} |"); }
            Err(e) if e.starts_with("unsupported") => { missing += 1; println!("| {name} | {e} |"); }
            Err(e) => { bad += 1; println!("| {name} | **{e}** |"); }
        }
    }
    println!("\n{ok} match, {bad} differ or fail, {missing} use an op not yet in the flat evaluator");
}
