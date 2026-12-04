//! The bridge from corgi to the flat evaluator, for the `conform` and `corpus` binaries and the
//! shadow ([`crate::shadow`]):
//! a corgi graph translated op by op into a flat program, corgi values built into an arena, and
//! corgi values as plain vectors for comparison.

use corgi::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op as COp, Pred, Red, Scalar, Shape, TextOp, Value};
use crate::col::{ColData, Kind};
use crate::eval::{Builder, Call, Op, Program};
use crate::heap::{BoundsIn, Const, Heap, Shape as FShape, TagsIn, V};
use crate::inspect::Plain;
use crate::kernels::{moves::MoveOp, order::OrderOp, rows::{Red as R, RowsOp}, shape::ShapeOp, wise::WiseOp};
use crate::kernels::wise::{Bin, Num, Pred as P, Shift};

// ---- translation ---------------------------------------------------------------------------

/// A corgi graph as a flat program. A graph with host ops (`call`) needs [`translate_with`].
pub fn translate(g: &Graph<NumOp>) -> Result<Program, String> {
    translate_with(g, &|_| None)
}

/// Flat's kernel for a corgi host op, found by the host op's name: flat runs its own
/// implementations of host functions, not corgi's.
pub type Kernels<'k> = &'k dyn Fn(&str) -> Option<Call>;

/// [`translate`], with `kernels` giving flat's kernel for each host op the graph calls.
pub fn translate_with(g: &Graph<NumOp>, kernels: Kernels) -> Result<Program, String> {
    let mut b = Builder::default();
    for node in g.nodes() {
        match node {
            NodeRef::Input => { b.input(); }
            NodeRef::Tuple(xs) => { b.tuple(xs); }
            NodeRef::Op(op, x) => { let o = op_of(op, kernels)?; b.op(o, x); }
        }
    }
    Ok(b.finish(g.output()))
}

pub fn num(s: &Scalar) -> Num {
    match s {
        Scalar::Int(k) => Num::I(*k),
        // corgi holds a float constant as its order key; undo it.
        Scalar::Float(k) => { let b = if k >> 63 == 1 { k ^ (1 << 63) } else { !k }; Num::F(f64::from_bits(b)) }
    }
}

pub fn bin(b: &BinOp) -> Bin {
    match b { BinOp::Add => Bin::Add, BinOp::Sub => Bin::Sub, BinOp::Mul => Bin::Mul, BinOp::Div => Bin::Div, BinOp::Rem => Bin::Rem }
}

pub fn bits(b: &corgi::BitOp) -> Bin {
    use corgi::BitOp as B;
    match b { B::AddB64 => Bin::Add, B::SubB64 => Bin::Sub, B::MulB64 => Bin::Mul, B::And => Bin::And, B::Or => Bin::Or, B::Xor => Bin::Xor }
}

pub fn red(r: &Red) -> R {
    match r { Red::Add => R::Add, Red::Mul => R::Mul, Red::Min => R::Min, Red::Max => R::Max, Red::All => R::All, Red::Any => R::Any }
}

pub fn pred(p: &Pred) -> P {
    match p { Pred::Eq => P::Eq, Pred::Ne => P::Ne, Pred::Lt => P::Lt, Pred::Le => P::Le, Pred::Gt => P::Gt, Pred::Ge => P::Ge }
}

pub fn flat_shape(s: &Shape) -> FShape {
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
pub fn const_of(p: &Plain, r: usize) -> Const {
    match p {
        Plain::Ints(xs) => Const::Int(xs[r]),
        Plain::Floats(xs) => Const::Float(f64::from_bits(xs[r])),
        Plain::Tuple(fs) => Const::Tuple(fs.iter().map(|f| const_of(f, r)).collect()),
        Plain::List(ends, inner) => {
            let a = if r == 0 { 0 } else { ends[r - 1] };
            Const::List(shape_of_plain(inner), (a..ends[r]).map(|i| const_of(inner, i)).collect())
        }
        Plain::Sum(..) => panic!("sum constants"),
    }
}

/// The shape of a plain value's rows.
fn shape_of_plain(p: &Plain) -> FShape {
    match p {
        Plain::Ints(_) => FShape::Leaf(Kind::I64),
        Plain::Floats(_) => FShape::Leaf(Kind::F64),
        Plain::Tuple(fs) => FShape::Prod(fs.iter().map(shape_of_plain).collect()),
        Plain::List(_, inner) => FShape::List(Box::new(shape_of_plain(inner))),
        Plain::Sum(_, lanes) => FShape::Sum(lanes.iter().map(shape_of_plain).collect()),
    }
}

pub fn op_of(op: &NumOp, kernels: Kernels) -> Result<Op, String> {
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
            COp::Filter => MoveOp::Filter.into(),
            COp::Append => MoveOp::Append.into(),
            COp::CapList => MoveOp::CapList.into(),
            COp::CapSum => MoveOp::CapSum.into(),
            COp::Gather => MoveOp::Gather.into(),
            COp::GatherRange => MoveOp::GatherRange.into(),
            COp::Range => RowsOp::Range.into(),
            COp::Iota => RowsOp::Iota.into(),
            COp::Inject(t, shapes) => ShapeOp::Inject(*t, shapes.iter().map(|s| s.as_ref().map(flat_shape).unwrap_or(FShape::Prod(vec![]))).collect()).into(),
            COp::Branch(n) => MoveOp::Branch(*n).into(),
            COp::Unwrap => MoveOp::Unwrap.into(),
            COp::Weave => ShapeOp::Weave.into(),
            COp::Unweave => ShapeOp::Unweave.into(),
            COp::Hash => OrderOp::Hash.into(),
            COp::Pattern(_) => Op::Id,
            COp::Ref => Op::Ref,
            COp::Clone => Op::Clone,
            COp::Len => ShapeOp::Len.into(),
            COp::MapList(g) => Op::Map(translate_with(g, kernels)?),
            COp::Fold(g) => Op::Fold(translate_with(g, kernels)?),
            COp::FoldScan(g) => Op::FoldScan(translate_with(g, kernels)?),
            COp::MapSum(arms) => Op::MapSum(arms.iter().map(|(k, g)| translate_with(g, kernels).map(|p| (*k, p))).collect::<Result<_, _>>()?),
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
            TextOp::ParseInt => RowsOp::ParseInt.into(),
        },
        NumOp::Host(k) => match kernels(k.0.name()) {
            Some(c) => Op::Call(c),
            None => return Err(format!("Host({})", k.0.name())),
        },
    })
}


// ---- values ----------------------------------------------------------------------------------

pub fn is_int(v: &Value) -> bool { matches!(corgi::shape_of_value(v), Shape::Int) }

/// A corgi value, built into the arena.
pub fn to_flat(h: &mut Heap, v: &Value) -> V {
    match v {
        // Integers keep their storage: corgi's byte leaves (text) stay bytes.
        Value::Prim(_) if is_int(v) => match v.as_i64("to_flat").unwrap() {
            std::borrow::Cow::Borrowed(x) => h.leaf(ColData::i64(x.to_vec())),
            std::borrow::Cow::Owned(x) => h.leaf(ColData::u8(x.into_iter().map(|b| b as u8).collect())),
        },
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

/// A corgi value in the arena without copying its columns: integer and byte leaves, row ends,
/// a sum's tags and offsets, and a reference's rows are borrowed as read-only lanes, and only
/// headers are written (`usize` row ends and offsets read as `i64`, the same words). Floats are
/// the one copy: corgi holds a float as its order key, the arena as the float.
pub fn view<'a>(h: &mut Heap<'a>, v: &'a Value) -> V {
    use corgi::arrange::{borrowed_leaf, sum_columns, Leaf};
    use crate::col::Lane;
    let words = |xs: &'a [usize]| -> &'a [i64] { bytemuck::cast_slice(xs) };
    match v {
        Value::Prim(_) => match borrowed_leaf(v) {
            Some(Leaf::I64(xs)) => h.leaf(Lane::I64(xs)),
            Some(Leaf::U8(xs)) => h.leaf(Lane::U8(xs)),
            Some(Leaf::F64Keys(ks)) => h.leaf(ColData::f64(ks.iter().map(|&w| f64::from_bits(if w >> 63 == 1 { w ^ (1 << 63) } else { !w })).collect())),
            None => to_flat(h, v),
        },
        Value::Unit(n) => h.unit(*n),
        Value::Prod(fs) => { let fs: Vec<V> = fs.iter().map(|f| view(h, f)).collect(); h.prod(fs) }
        Value::List(b, xs) => {
            let e = view(h, xs);
            match b {
                corgi::Bounds::Offsets(ends) => h.list(BoundsIn::Ends(Lane::I64(words(ends.as_slice())).into()), e),
                corgi::Bounds::Stride(k, rows) => h.list(BoundsIn::Stride { k: *k, rows: *rows }, e),
            }
        }
        Value::Sum(tags, lanes) => {
            let ls: Vec<V> = lanes.iter().map(|l| view(h, l)).collect();
            match sum_columns(tags) {
                Some((t, o)) => h.sum_borrowed(Lane::U8(t), Lane::I64(words(o)), ls),
                None => {
                    let n = v.len();
                    let t = match tags {
                        corgi::Tags::Const(tag, rows) => TagsIn::Const { tag: *tag, rows: *rows },
                        _ => TagsIn::Column { tags: (0..n).map(|i| tags.tag_at(i) as u8).collect(), offs: (0..n).map(|i| tags.offset_at(i) as i64).collect() },
                    };
                    h.sum(t, ls)
                }
            }
        }
        Value::Ref(arena, rows) => {
            let a = view(h, arena);
            let at = h.leaf(Lane::I64(words(rows.as_slice())));
            let out = h.route_to(&a, &at);
            h.release(a);
            h.release(at);
            out
        }
    }
}

/// A corgi value as plain vectors.
pub fn plain(v: &Value) -> Plain {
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

pub fn pick(p: &Plain, at: &[usize]) -> Plain {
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
