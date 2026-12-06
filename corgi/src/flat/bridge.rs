//! The bridge from corgi to the flat evaluator, for the `conform` and `corpus` binaries and the
//! shadow ([`crate::shadow`]):
//! a corgi graph translated op by op into a flat program, corgi values built into an arena, and
//! corgi values as plain vectors for comparison, and flat values back as corgi values.

use crate::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op as COp, Pred, Red, Scalar, Shape, TextOp, Value};
use crate::flat::col::{ColData, ColRef, Kind};
use crate::flat::eval::{Builder, Call, Op, Program};
use crate::flat::heap::{BoundsIn, Const, Heap, NodeKind, Shape as FShape, TagsIn, NONE, V};
use crate::flat::inspect::Plain;
use crate::flat::kernels::{moves::MoveOp, order::OrderOp, rows::{Red as R, RowsOp}, shape::ShapeOp, wise::WiseOp};
use crate::flat::kernels::wise::{Bin, Num, Pred as P, Shift};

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
    // Each corgi node's flat node: one corgi op may take several flat ones.
    let mut at: Vec<usize> = Vec::with_capacity(g.node_count());
    for node in g.nodes() {
        let n = match node {
            NodeRef::Input => b.input(),
            NodeRef::Tuple(xs) => b.tuple(&xs.iter().map(|&x| at[x]).collect::<Vec<_>>()),
            // `xs eq c` with `c` a constant list of leaves (corgi's optimizer makes it from
            // `(xs, [..]) eq`): the list as a literal, which every row routes to, compared.
            NodeRef::Op(NumOp::Cmp(CmpOp::ListImm(ne, c)), x) => {
                let elems = Value::Prim(c.clone());
                let list = Value::List(vec![elems.len()].into(), Box::new(elems));
                let lit = b.op(Op::Lit(const_of(&plain(&list), 0)), at[x]);
                let pair = b.tuple(&[at[x], lit]);
                b.op(WiseOp::Cmp(if *ne { P::Ne } else { P::Eq }), pair)
            }
            NodeRef::Op(op, x) => { let o = op_of(op, kernels)?; b.op(o, at[x]) }
        };
        at.push(n);
    }
    Ok(b.finish(at[g.output()]))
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

pub fn bits(b: &crate::BitOp) -> Bin {
    use crate::BitOp as B;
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

/// An ascription's pattern. Flat has no references (`ref` is a route, which has its list's
/// shape), so a reference pattern checks what it refers to.
fn pattern(p: &crate::Pattern) -> crate::flat::eval::Pattern {
    use crate::flat::eval::Pattern as F;
    match p {
        crate::Pattern::Any => F::Any,
        crate::Pattern::Tuple(ps) => F::Tuple(ps.iter().map(pattern).collect()),
        crate::Pattern::Int => F::Int,
        crate::Pattern::Float => F::Float,
        crate::Pattern::List(p) => F::List(Box::new(pattern(p))),
        crate::Pattern::Sum(ps) => F::Sum(ps.iter().map(pattern).collect()),
        crate::Pattern::Ref(p) => pattern(p),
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
            COp::Inject(t, shapes) => ShapeOp::Inject(*t, shapes.iter().map(|s| s.as_ref().map(flat_shape)).collect()).into(),
            COp::Branch(n) => MoveOp::Branch(*n).into(),
            COp::Unwrap => MoveOp::Unwrap.into(),
            COp::Weave => ShapeOp::Weave.into(),
            COp::Unweave => ShapeOp::Unweave.into(),
            COp::Hash => OrderOp::Hash.into(),
            COp::Pattern(p) => Op::Check(pattern(p)),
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
                crate::ShiftOp::ShlB64 => Shift::Shl, crate::ShiftOp::ShrB64 => Shift::Shr,
                crate::ShiftOp::RotlB64 => Shift::Rotl, crate::ShiftOp::RotrB64 => Shift::Rotr,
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

pub fn is_int(v: &Value) -> bool { matches!(crate::shape_of_value(v), Shape::Int) }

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
    use crate::arrange::{borrowed_leaf, sum_columns, Leaf};
    use crate::flat::col::Lane;
    let words = |xs: &'a [usize]| -> &'a [i64] { bytemuck::cast_slice(xs) };
    match v {
        Value::Prim(_) => match borrowed_leaf(v) {
            Some(Leaf::I64(xs)) => h.leaf(Lane::I64(xs)),
            Some(Leaf::U8(xs)) => h.leaf(Lane::U8(xs)),
            Some(Leaf::F64Keys(ks)) => h.leaf(ColData::f64(ks.iter().map(|&w| crate::arrange::f64_of_key(w)).collect())),
            None => to_flat(h, v),
        },
        Value::Unit(n) => h.unit(*n),
        Value::Prod(fs) => { let fs: Vec<V> = fs.iter().map(|f| view(h, f)).collect(); h.prod(fs) }
        Value::List(b, xs) => {
            let e = view(h, xs);
            match b {
                crate::Bounds::Offsets(ends) => h.list(BoundsIn::Ends(Lane::I64(words(ends.as_slice())).into()), e),
                crate::Bounds::Stride(k, rows) => h.list(BoundsIn::Stride { k: *k, rows: *rows }, e),
            }
        }
        Value::Sum(tags, lanes) => {
            let ls: Vec<V> = lanes.iter().map(|l| view(h, l)).collect();
            match sum_columns(tags) {
                Some((t, o)) => h.sum_borrowed(Lane::U8(t), Lane::I64(words(o)), ls),
                None => {
                    let n = v.len();
                    let t = match tags {
                        crate::Tags::Const(tag, rows) => TagsIn::Const { tag: *tag, rows: *rows },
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

/// The flat value `v` as a corgi value, for a host that still holds `crate::Value` while it
/// moves off it (DDIR): every route is resolved, affine columns are written out, and a sum's
/// lanes are put in row order, as corgi's offsets assume. Temporary: it goes with `Value`.
pub fn to_corgi(h: &mut Heap, v: &V) -> Value {
    h.flat_all(v);
    corgi_of(h, v.id())
}

fn corgi_of(h: &mut Heap, n: usize) -> Value {
    let rows = h.hdrs[n].rows;
    match h.hdrs[n].kind {
        NodeKind::Leaf { col, kind } if col == NONE => match kind {
            Kind::U8 => Value::u8(Vec::new()),
            Kind::F64 => Value::f64(Vec::new()),
            Kind::I64 => Value::i64(Vec::new()),
        },
        NodeKind::Leaf { col, .. } => match h.col(col) {
            ColRef::I64(s) => Value::i64(s.to_vec()),
            ColRef::U8(s) => Value::u8(s.to_vec()),
            ColRef::F64(s) => Value::f64(s.to_vec()),
            ColRef::Affine(f) => Value::i64(f.to_vec()),
        },
        NodeKind::Prod { n: 0, .. } => Value::Unit(rows),
        NodeKind::Prod { start, n: k } => {
            let kids: Vec<usize> = h.kids[start..start + k].to_vec();
            Value::Prod(kids.into_iter().map(|kid| corgi_of(h, kid)).collect())
        }
        NodeKind::List { elems, .. } => {
            let ends = h.ends(n).to_vec();
            Value::List(ends.into(), Box::new(corgi_of(h, elems)))
        }
        NodeKind::Sum { start, n: k, in_order, .. } => {
            // Lane `l` in corgi is its rows in row order; flat's offsets may name them in any
            // order, and a lane may hold rows no tag names.
            let (tags, offs) = h.tag_columns(n);
            let lanes: Vec<usize> = h.kids[start..start + k].to_vec();
            let lanes = lanes.into_iter().enumerate().map(|(l, lane)| {
                if in_order { return corgi_of(h, lane); }
                let at: Vec<usize> = tags.iter().zip(&offs).filter(|(t, _)| **t == l).map(|(_, &o)| o).collect();
                let src = h.handle(lane);
                let g = h.gather_copy(&[&src], &vec![0; at.len()], &at);
                h.release(src);
                let out = corgi_of(h, g.id());
                h.release(g);
                out
            }).collect();
            Value::sum(tags, lanes)
        }
        NodeKind::Select { .. } => unreachable!("resolved by flat_all"),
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
