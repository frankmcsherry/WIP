//! Translate logical shapes and graphs into flat programs.

use crate::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op as COp, Scalar, Shape, TextOp};
use crate::flat::col::Kind;
use crate::flat::eval::{Builder, Op, Program};
use crate::flat::heap::Shape as FShape;
use crate::flat::kernels::{moves::MoveOp, order::OrderOp, rows::RowsOp, shape::ShapeOp, wise::WiseOp};
use crate::flat::kernels::wise::Bin;

// ---- translation ---------------------------------------------------------------------------

/// Each node emits one step in graph order, so edges and the output keep their indices.
/// Closed bodies translate into their own programs.
pub fn translate(g: &Graph<NumOp>) -> Program {
    let mut b = Builder::default();
    for node in g.nodes() {
        match node {
            NodeRef::Input => b.input(),
            NodeRef::Tuple(xs) => b.tuple(xs),
            NodeRef::Op(op, x) => b.op(op_of(op), x),
        };
    }
    b.finish(g.output())
}

pub fn bin(b: &BinOp) -> Bin {
    match b { BinOp::Add => Bin::Add, BinOp::Sub => Bin::Sub, BinOp::Mul => Bin::Mul, BinOp::Div => Bin::Div, BinOp::Rem => Bin::Rem }
}

pub fn bits(b: &crate::BitOp) -> Bin {
    use crate::BitOp as B;
    match b { B::AddB64 => Bin::Add, B::SubB64 => Bin::Sub, B::MulB64 => Bin::Mul, B::And => Bin::And, B::Or => Bin::Or, B::Xor => Bin::Xor }
}

pub fn flat_shape(s: &Shape) -> FShape {
    match s {
        Shape::Int => FShape::Leaf(Kind::I64),
        Shape::Float => FShape::Leaf(Kind::F64),
        Shape::Unit => FShape::Prod(vec![]),
        Shape::Prod(ss) => FShape::Prod(ss.iter().map(flat_shape).collect()),
        Shape::Sum(ss) => FShape::Sum(ss.iter().map(flat_shape).collect()),
        Shape::List(s) => FShape::List(Box::new(flat_shape(s))),
    }
}

/// A flat shape as corgi's: integer leaves of any width are `Int`, and the empty product is `Unit`.
pub fn corgi_shape(s: &FShape) -> Shape {
    match s {
        FShape::Leaf(k) if k.is_int() => Shape::Int,
        FShape::Leaf(_) => Shape::Float,
        FShape::Prod(fs) if fs.is_empty() => Shape::Unit,
        FShape::Prod(fs) => Shape::Prod(fs.iter().map(corgi_shape).collect()),
        FShape::Sum(ls) => Shape::Sum(ls.iter().map(corgi_shape).collect()),
        FShape::List(e) => Shape::List(Box::new(corgi_shape(e))),
    }
}

pub fn op_of(op: &NumOp) -> Op {
    match op {
        NumOp::Core(c) => match c {
            COp::Field(i) => Op::Field(*i),
            COp::Lit(v) => Op::Lit(v.root().constant()),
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
            COp::Pattern(p) => Op::Check(p.clone()),
            COp::Clone => Op::Clone,
            COp::Len => ShapeOp::Len.into(),
            COp::MapList(g) => Op::Map(translate(g)),
            COp::Fold(g) => Op::Fold(translate(g)),
            COp::FoldScan(g) => Op::FoldScan(translate(g)),
            COp::MapSum(arms) => Op::MapSum(arms.iter().map(|(k, g)| (*k, translate(g))).collect()),
        },
        NumOp::Arith(a) => match a {
            ArithOp::Bin(b) => WiseOp::Bin(bin(b)).into(),
            ArithOp::BinImm(b, k) => WiseOp::BinK(bin(b), *k, false).into(),
            ArithOp::ImmBin(k, b) => WiseOp::BinK(bin(b), *k, true).into(),
            ArithOp::Bits(b) => WiseOp::Bin(bits(b)).into(),
            ArithOp::BitsImm(b, k) => WiseOp::BinK(bits(b), Scalar::Int(*k), false).into(),
            ArithOp::ImmBits(k, b) => WiseOp::BinK(bits(b), Scalar::Int(*k), true).into(),
            ArithOp::Shift(s, n) => WiseOp::Shift(*s, *n).into(),
            ArithOp::Neg => WiseOp::Neg.into(),
            ArithOp::ToFloat => WiseOp::ToFloat.into(),
            ArithOp::Reduce(r) => RowsOp::Reduce(*r).into(),
            ArithOp::Scan(r) => RowsOp::Scan(*r).into(),
        },
        NumOp::Cmp(c) => match c {
            CmpOp::Rel(p) => WiseOp::Cmp(*p).into(),
            CmpOp::RelImm(p, k) => WiseOp::CmpK(*p, *k).into(),
            CmpOp::Min => WiseOp::Bin(Bin::Min).into(),
            CmpOp::Max => WiseOp::Bin(Bin::Max).into(),
            CmpOp::MinImm(k) => WiseOp::BinK(Bin::Min, *k, false).into(),
            CmpOp::MaxImm(k) => WiseOp::BinK(Bin::Max, *k, false).into(),
            CmpOp::SortBy => OrderOp::SortBy.into(),
            CmpOp::SortLimit(k) => OrderOp::SortLimit(*k).into(),
            CmpOp::Adjacent => OrderOp::Adjacent.into(),
            CmpOp::Find => OrderOp::Find.into(),
        },
        NumOp::Text(t) => match t {
            TextOp::Split(d) => RowsOp::Split(*d).into(),
            TextOp::ParseInt => RowsOp::ParseInt.into(),
        },
        NumOp::Host(k) => Op::Call(k.clone()),
    }
}
