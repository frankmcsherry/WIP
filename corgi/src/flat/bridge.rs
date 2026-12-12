//! The bridge from corgi to the flat evaluator, for the `conform` and `corpus` binaries and the
//! shadow ([`crate::shadow`]):
//! a corgi graph translated op by op into a flat program, corgi values built into an arena, and
//! corgi values as plain vectors for comparison, and flat values back as corgi values.

use crate::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op as COp, Pred, Red, Scalar, Shape, TextOp, Value};
use crate::flat::col::{ColData, ColRef, Kind, Store};
use crate::value::Prim;
use crate::flat::eval::{Builder, Call, Op, Program};
use crate::flat::heap::{BoundsIn, Const, Heap, NodeKind, Shape as FShape, TagsIn, NONE, V};
use crate::flat::inspect::Plain;
use crate::flat::kernels::{moves::MoveOp, order::OrderOp, rows::{Red as R, RowsOp}, shape::ShapeOp, wise::WiseOp};
use crate::flat::kernels::wise::{Bin, Num, Pred as P, Shift};

// ---- translation ---------------------------------------------------------------------------

/// A corgi graph as a flat program.
pub fn translate(g: &Graph<NumOp>) -> Result<Program, String> {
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
                let lit = b.op(Op::Lit(const_of(&list, 0)), at[x]);
                let pair = b.tuple(&[at[x], lit]);
                b.op(WiseOp::Cmp(if *ne { P::Ne } else { P::Eq }), pair)
            }
            NodeRef::Op(op, x) => { let o = op_of(op)?; b.op(o, at[x]) }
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

/// Row `r` of a corgi value, as a constant, at the value's storage: an integer stored as a
/// byte stays a byte, as corgi's literals are.
pub fn const_of(v: &Value, r: usize) -> Const {
    match v {
        Value::Prim(Prim::U8(xs)) => Const::Int(xs[r] as i64, Kind::U8),
        Value::Prim(Prim::I64(xs)) => Const::Int(xs[r], Kind::I64),
        Value::Prim(Prim::F64(_)) => Const::Float(v.as_f64("const_of").unwrap()[r]),
        Value::Unit(_) => Const::Tuple(Vec::new()),
        Value::Prod(fs) => Const::Tuple(fs.iter().map(|f| const_of(f, r)).collect()),
        Value::List(b, xs) => {
            let (a, z) = b.span(r);
            Const::List(stored_shape(xs), (a..z).map(|i| const_of(xs, i)).collect())
        }
        Value::Sum(..) => panic!("sum constants"),
        Value::Ref(arena, rows) => const_of(arena, rows[r]),
    }
}

/// The shape of a corgi value's rows, with each leaf at its storage.
fn stored_shape(v: &Value) -> FShape {
    match v {
        Value::Prim(Prim::U8(_)) => FShape::Leaf(Kind::U8),
        Value::Prim(Prim::I64(_)) => FShape::Leaf(Kind::I64),
        Value::Prim(Prim::F64(_)) => FShape::Leaf(Kind::F64),
        Value::Unit(_) => FShape::Prod(Vec::new()),
        Value::Prod(fs) => FShape::Prod(fs.iter().map(stored_shape).collect()),
        Value::List(_, xs) => FShape::List(Box::new(stored_shape(xs))),
        Value::Sum(_, lanes) => FShape::Sum(lanes.iter().map(stored_shape).collect()),
        Value::Ref(arena, _) => stored_shape(arena),
    }
}

pub fn op_of(op: &NumOp) -> Result<Op, String> {
    Ok(match op {
        NumOp::Core(c) => match c {
            COp::Field(i) => Op::Field(*i),
            COp::Lit(v) => Op::Lit(const_of(v, 0)),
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
            COp::Ref => Op::Ref,
            COp::Clone => Op::Clone,
            COp::Len => ShapeOp::Len.into(),
            COp::MapList(g) => Op::Map(translate(g)?),
            COp::Fold(g) => Op::Fold(translate(g)?),
            COp::FoldScan(g) => Op::FoldScan(translate(g)?),
            COp::MapSum(arms) => Op::MapSum(arms.iter().map(|(k, g)| translate(g).map(|p| (*k, p))).collect::<Result<_, _>>()?),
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
        NumOp::Host(k) => Op::Call(Call(k.0.clone())),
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
    use crate::Leaf;
    use crate::flat::col::Lane;
    let words = |xs: &'a [usize]| -> &'a [i64] { bytemuck::cast_slice(xs) };
    match v {
        Value::Prim(_) => match v.borrowed_leaf() {
            Some(Leaf::I64(xs)) => h.leaf(Lane::I64(xs)),
            Some(Leaf::U8(xs)) => h.leaf(Lane::U8(xs)),
            Some(Leaf::F64Keys(ks)) => h.leaf(ColData::f64(ks.iter().map(|&w| crate::f64_of_key(w)).collect())),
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
            match tags.sum_columns() {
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
            if h.peek(&out).is_some() { h.ref_routes.insert(out.id(), arena); }
            h.release(a);
            h.release(at);
            out
        }
    }
}

/// The flat value `v` as a corgi value, for a host that still holds `crate::Value` while it
/// moves off it (DDIR): routes over input references keep their arenas, other routes are resolved, affine columns are written out, and a sum's
/// lanes are put in row order, as corgi's offsets assume. Temporary: it goes with `Value`.
pub fn to_corgi(h: &mut Heap, v: &V) -> Value {
    prepare(h, v.id());
    Readout { input: None, take: false, moved: Vec::new() }.value(h, v.id())
}

/// [`to_corgi`] for an arena about to be dropped, whose input was `input` (borrowed by [`view`]):
/// a column the arena wrote leaves as its buffer, not a copy, and a column that is an input
/// column unchanged leaves as the input's own buffer. Only what the arena computed is copied: a
/// row-ordered sum lane, and integer row ends (corgi holds them as `usize`).
///
/// It consumes the arena, so a host reads out all of an operation's results in one call, as
/// one value. Temporary, as `to_corgi` is: it goes with `Value`.
pub fn into_corgi(mut h: Heap, input: &Value, v: V) -> Value {
    // A sum whose lanes are out of row order is read out by gathering its lanes, which reads
    // their columns after others may have moved out: then every column is copied.
    let take = prepare(&mut h, v.id());
    Readout { input: Some(input), take, moved: Vec::new() }.value(&mut h, v.id())
}

/// Resolve routes except those read back as references. Return whether every sum can be
/// read in place, before any leaf buffer moves out of the arena.
fn prepare(h: &mut Heap, n: usize) -> bool {
    if h.ref_routes.contains_key(&n) { return true; }
    h.flat_node(n);
    match h.hdrs[n].kind {
        NodeKind::Prod { start, n: k } | NodeKind::Sum { start, n: k, .. } => {
            let mut ordered = !matches!(h.hdrs[n].kind, NodeKind::Sum { in_order: false, .. });
            for i in start..start + k {
                ordered &= prepare(h, h.kids[i]);
            }
            ordered
        }
        NodeKind::List { elems, .. } => prepare(h, elems),
        NodeKind::Leaf { .. } => true,
        NodeKind::Select { .. } => unreachable!("route resolved above"),
    }
}

/// How [`to_corgi`] and [`into_corgi`] read a value out of the arena.
struct Readout<'v> {
    /// The value the arena borrowed its input from, whose buffers an unchanged column can share.
    input: Option<&'v Value>,
    /// Whether columns the arena wrote may be moved out (the arena is dropped after).
    take: bool,
    /// The columns moved out so far, by column number, for a column the value holds twice.
    moved: Vec<(usize, Value)>,
}

impl Readout<'_> {
    fn value(&mut self, h: &mut Heap, n: usize) -> Value {
        let rows = h.hdrs[n].rows;
        match h.hdrs[n].kind {
            NodeKind::Leaf { col, kind } if col == NONE => match kind {
                Kind::U8 => Value::u8(Vec::new()),
                Kind::F64 => Value::f64(Vec::new()),
                Kind::I64 => Value::i64(Vec::new()),
            },
            NodeKind::Leaf { col, kind } => self.leaf(h, n, col, kind),
            NodeKind::Prod { n: 0, .. } => Value::Unit(rows),
            NodeKind::Prod { start, n: k } => {
                let kids: Vec<usize> = h.kids[start..start + k].to_vec();
                Value::Prod(kids.into_iter().map(|kid| self.value(h, kid)).collect())
            }
            NodeKind::List { elems, ends } => {
                let bounds = match h.col(ends) {
                    ColRef::Affine(f) if f.a == f.b && f.a >= 0 => crate::Bounds::Stride(f.a as usize, f.len),
                    ColRef::I64(s) => match self.input.and_then(|i| input_ends(i, s.as_ptr() as usize, s.len())) {
                        Some(b) => b,
                        None => s.iter().map(|&e| e as usize).collect::<Vec<_>>().into(),
                    },
                    _ => h.ends(n).to_vec().into(),
                };
                Value::List(bounds, Box::new(self.value(h, elems)))
            }
            NodeKind::Sum { start, n: k, in_order, .. } => {
                // Lane `l` in corgi is its rows in row order; flat's offsets may name them in any
                // order, and a lane may hold rows no tag names.
                let lanes: Vec<usize> = h.kids[start..start + k].to_vec();
                if in_order {
                    // Each lane is already its rows in row order, so flat's offsets are corgi's:
                    // the tags and offsets go across at their storage, a constant tag as
                    // `Tags::Const` with no column written.
                    assert!(0 < k && k <= 256, "Value::sum: {k} variants, where 1 to 256 fit the u8 tag");
                    let rows = h.hdrs[n].rows;
                    let tags = match h.const_tag(n) {
                        Some(t) if rows > 0 => crate::Tags::Const(t, rows),
                        _ => {
                            let NodeKind::Sum { tags, offs, .. } = h.hdrs[n].kind else { unreachable!() };
                            let t = match h.col(tags) {
                                ColRef::U8(s) => s.to_vec(),
                                c => c.map_ints(|t| t as u8),
                            };
                            crate::Tags::column(Prim::U8(std::sync::Arc::new(t)), h.col(offs).map_ints(|o| o as usize))
                        }
                    };
                    let lanes = lanes.into_iter().map(|lane| self.value(h, lane)).collect();
                    return Value::sum_tagged(tags, lanes);
                }
                let (tags, offs) = h.tag_columns(n);
                // Each lane's offsets in row order, grouped by lane in one pass.
                let by = crate::flat::kernels::by_lane(tags.len(), k, |i| tags[i], |i| offs[i], false);
                let lanes = lanes.into_iter().enumerate().map(|(l, lane)| {
                    let at = by.lane(l);
                    let src = h.handle(lane);
                    let g = h.gather_rows(&src, at);
                    prepare(h, g.id());
                    h.release(src);
                    let out = self.value(h, g.id());
                    h.release(g);
                    out
                }).collect();
                Value::sum(tags, lanes)
            }
            NodeKind::Select { positions, .. } => {
                let arena = h.ref_routes[&n];
                let mut rows = h.positions_of(positions);
                let len = arena.len();
                let arena = if rows.iter().any(|&r| r >= len) {
                    let (arena, empty) = crate::value::with_empty_row(arena);
                    for r in &mut rows { if *r >= len { *r = empty; } }
                    arena
                } else { arena.clone() };
                Value::Ref(arena, rows.into())
            }
        }
    }

    /// A leaf's column: the input's own buffer, a buffer the arena wrote moved out, or a copy.
    fn leaf(&mut self, h: &mut Heap, n: usize, col: usize, kind: Kind) -> Value {
        if let Some((_, v)) = self.moved.iter().find(|(c, _)| *c == col) { return v.clone(); }
        if let (Some(input), crate::flat::heap::Slot::Borrowed(lane)) = (self.input, &h.cols[col]) {
            let (at, len) = match lane {
                crate::flat::col::Lane::I64(s) => (s.as_ptr() as usize, s.len()),
                crate::flat::col::Lane::U8(s) => (s.as_ptr() as usize, s.len()),
                crate::flat::col::Lane::F64(s) => (s.as_ptr() as usize, s.len()),
            };
            if let Some(v) = input_leaf(input, at, len) { return v; }
        }
        // Metadata may still read this column. A preserved route can also hold the leaf
        // header itself as its positions, without adding a column reference.
        if self.take && h.crefs[col] == 1 && (h.ref_routes.is_empty() || h.hdrs[n].refs == 1) {
            if let crate::flat::heap::Slot::Local(_) = h.cols[col] {
                let crate::flat::heap::Slot::Local(d) = std::mem::replace(&mut h.cols[col], crate::flat::heap::Slot::Dead) else { unreachable!() };
                let v = match d.store {
                    Store::I64(xs) => Value::i64(xs),
                    Store::U8(xs) => Value::u8(xs),
                    Store::F64(xs) => Value::f64(xs),
                    Store::Affine(f) => affine_value(f, kind),
                };
                self.moved.push((col, v.clone()));
                return v;
            }
        }
        match h.col(col) {
            ColRef::I64(s) => Value::i64(s.to_vec()),
            ColRef::U8(s) => Value::u8(s.to_vec()),
            ColRef::F64(s) => Value::f64(s.to_vec()),
            ColRef::Affine(f) => affine_value(f, kind),
        }
    }
}

/// An affine column written out at the storage its leaf stands for.
fn affine_value(f: crate::flat::col::Affine, kind: Kind) -> Value {
    if kind == Kind::U8 { Value::u8(f.to_vec().into_iter().map(|x| x as u8).collect()) } else { Value::i64(f.to_vec()) }
}

/// The leaf of `v` whose buffer starts at address `at` and holds `len` elements, if any: a column
/// the arena borrowed and handed back unchanged.
fn input_leaf(v: &Value, at: usize, len: usize) -> Option<Value> {
    use crate::Leaf;
    match v {
        Value::Prim(_) => match v.borrowed_leaf()? {
            Leaf::I64(xs) => (xs.as_ptr() as usize == at && xs.len() == len).then(|| v.clone()),
            Leaf::U8(xs) => (xs.as_ptr() as usize == at && xs.len() == len).then(|| v.clone()),
            Leaf::F64Keys(_) => None,
        },
        Value::Unit(_) => None,
        Value::Prod(fs) => fs.iter().find_map(|f| input_leaf(f, at, len)),
        Value::List(_, xs) => input_leaf(xs, at, len),
        Value::Sum(_, lanes) => lanes.iter().find_map(|l| input_leaf(l, at, len)),
        Value::Ref(arena, _) => input_leaf(arena, at, len),
    }
}

/// The row ends of a list in `v` whose buffer starts at address `at` and holds `len` ends.
fn input_ends(v: &Value, at: usize, len: usize) -> Option<crate::Bounds> {
    match v {
        Value::Prim(_) | Value::Unit(_) => None,
        Value::Prod(fs) => fs.iter().find_map(|f| input_ends(f, at, len)),
        Value::List(b, xs) => match b {
            crate::Bounds::Offsets(e) if e.as_ptr() as usize == at && e.len() == len => Some(b.clone()),
            _ => input_ends(xs, at, len),
        },
        Value::Sum(_, lanes) => lanes.iter().find_map(|l| input_ends(l, at, len)),
        Value::Ref(arena, _) => input_ends(arena, at, len),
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
