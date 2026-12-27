//! Evaluate a graph in dependency order. Each value moves to its last reader
//! and is shared (one increment) with the others, so an op that receives the
//! only handle to a column may write it in place.

use crate::{ArithOp, BinOp, CmpOp, Graph, NodeRef, NumOp, Op, Scalar, Shape, TextOp};
use crate::flat::col::f64_of_key;
use crate::flat::heap::{Heap, Runs, TypeError, V};
use crate::split::Split;
use crate::flat::kernels::{moves::MoveOp, order::OrderOp, rows::RowsOp, shape::ShapeOp, wise::{Bin, WiseOp}};
#[cfg(feature = "profile")]
use std::collections::HashMap;
#[cfg(feature = "profile")]
use std::time::{Duration, Instant};

fn bin(b: &BinOp) -> Bin {
    match b { BinOp::Add => Bin::Add, BinOp::Sub => Bin::Sub, BinOp::Mul => Bin::Mul, BinOp::Div => Bin::Div, BinOp::Rem => Bin::Rem }
}

fn bits(b: &crate::BitOp) -> Bin {
    use crate::BitOp as B;
    match b { B::AddB64 => Bin::Add, B::SubB64 => Bin::Sub, B::MulB64 => Bin::Mul, B::And => Bin::And, B::Or => Bin::Or, B::Xor => Bin::Xor }
}

/// The evaluator's scratch, kept from run to run: node values and remaining reads, as stacks
/// that a map's body pushes onto and pops, and the fields of a tuple being built.
#[derive(Default)]
pub struct Eval {
    vals: Vec<Option<V>>,
    uses: Vec<usize>,
    fields: Vec<V>,
    /// Run every graph whole, to compare with.
    #[cfg(test)]
    pub(crate) whole: bool,
    /// Time per op, when asked for ([`Eval::profiled`]).
    #[cfg(feature = "profile")]
    prof: Option<Profile>,
}

/// Each op's runs and own time, excluding nested calls.
#[cfg(feature = "profile")]
#[derive(Default)]
struct Profile {
    /// The time of the ops run inside each op still running.
    stack: Vec<Duration>,
    ops: HashMap<String, (u64, Duration)>,
}

impl Eval {
    /// An evaluator that times each op.
    #[cfg(feature = "profile")]
    pub fn profiled() -> Self { Eval { prof: Some(Profile::default()), ..Self::default() } }

    /// (op, runs, own time), most time first, since this evaluator was made.
    #[cfg(feature = "profile")]
    pub fn report(&self) -> Vec<(String, u64, Duration)> {
        let mut v: Vec<_> = self.prof.iter().flat_map(|p| p.ops.iter().map(|(k, &(n, t))| (k.clone(), n, t))).collect();
        v.sort_by_key(|r| std::cmp::Reverse(r.2));
        v
    }

    /// Run the graph and return any shape error to the caller.
    pub fn try_run(&mut self, h: &mut Heap<'_>, p: &Graph<NumOp>, arg: V) -> Result<V, TypeError> {
        #[cfg(test)]
        if self.whole { return self.run_graph(h, p, arg, |_, _| {}); }
        if h.rows(&arg) > 1 { if let Some(split) = p.split() {
            // Which rows share what each part needs. If no part's rows share, it all stays together.
            let runs: Vec<_> = split.parts.iter().map(|part| match &part.path {
                None => Some(h.one_run(&arg)),
                Some(path) => h.runs(&arg, path),
            }).collect();
            if runs.iter().any(Option::is_some) { return self.run_split(h, split, runs, arg); }
        } }
        self.run_graph(h, p, arg, |_, _| {})
    }

    /// Run each part on the first row of each run, or on every row if they share nothing, and then
    /// the rest on every row.
    fn run_split(&mut self, h: &mut Heap<'_>, split: &Split<NumOp>, runs: Vec<Option<Runs>>, arg: V) -> Result<V, TypeError> {
        let mut fields = vec![h.share(&arg)];
        for (part, runs) in split.parts.iter().zip(runs) {
            let mut x = h.share(&arg);
            for &i in part.path.iter().flatten() { x = h.field(x, i); }
            if let Some(runs) = &runs {
                let firsts = h.gather_rows(&x, &runs.firsts);
                h.release(std::mem::replace(&mut x, firsts));
            }
            let mut out = self.try_run(h, &part.graph, x)?;
            if let Some(runs) = runs {
                let all = h.route_to(&out, &runs.run);
                h.release(std::mem::replace(&mut out, all));
                h.release(runs.run);
            }
            fields.push(out);
        }
        h.release(arg);
        let arg = h.prod(fields);
        self.try_run(h, &split.rest, arg)
    }

    /// Observe this frame's results before their last reads consume them.
    /// Nested graphs enter through try_run with their own frame.
    pub(crate) fn run_graph(&mut self, h: &mut Heap<'_>, p: &Graph<NumOp>, arg: V,
        mut observe: impl FnMut(&Heap<'_>, &V),
    ) -> Result<V, TypeError> {
        // This run's frame on each stack: a map's or fold's body runs nested, above its caller's.
        let base = (self.vals.len(), self.uses.len());
        self.uses.extend_from_slice(p.reads());
        let rows = h.rows(&arg);
        let mut arg = Some(arg);
        for node in p.nodes() {
            let v = match node {
                NodeRef::Input => arg.take().expect("one Input node"),
                NodeRef::Tuple(xs) if xs.is_empty() => h.unit(rows),
                NodeRef::Tuple(xs) => {
                    for &x in xs { let f = self.take(h, base, x); self.fields.push(f); }
                    h.prod(self.fields.drain(..))
                }
                NodeRef::Op(op, x) => {
                    let x = self.take(h, base, x);
                    match self.apply(h, op, x) {
                        Ok(v) => v,
                        // The frame is dropped as it stands: the arena is the caller's to discard.
                        Err(e) => { self.vals.truncate(base.0); self.uses.truncate(base.1); return Err(e); }
                    }
                }
            };
            observe(h, &v);
            self.vals.push(Some(v));
        }
        // Release dead nodes and the argument if there was no Input node.
        let out = self.vals[base.0 + p.output()].take().expect("the output");
        for v in self.vals.drain(base.0..).flatten() { h.release(v); }
        self.uses.truncate(base.1);
        if let Some(a) = arg { h.release(a); }
        Ok(out)
    }

    /// Node `i`'s value: moved out on its last read, shared before that.
    fn take(&mut self, h: &mut Heap<'_>, base: (usize, usize), i: usize) -> V {
        let u = &mut self.uses[base.1 + i];
        *u -= 1;
        let slot = &mut self.vals[base.0 + i];
        if *u == 0 { slot.take().expect("read after last use") } else { h.share(slot.as_ref().expect("read after last use")) }
    }

    /// Attribute only the work outside nested calls to this op. Formatting a
    /// label happens after timing, and only when profiling was requested.
    #[cfg(not(feature = "profile"))]
    fn measured(&mut self, _: impl FnOnce() -> String, run: impl FnOnce(&mut Self) -> Result<V, TypeError>) -> Result<V, TypeError> {
        run(self)
    }

    #[cfg(feature = "profile")]
    fn measured(&mut self, label: impl FnOnce() -> String, run: impl FnOnce(&mut Self) -> Result<V, TypeError>) -> Result<V, TypeError> {
        let Some(p) = &mut self.prof else { return run(self) };
        p.stack.push(Duration::ZERO);
        let t = Instant::now();
        let out = run(self);
        let dt = t.elapsed();
        let p = self.prof.as_mut().unwrap();
        let inner = p.stack.pop().unwrap_or_default();
        if let Some(top) = p.stack.last_mut() { *top += dt; }
        let e = p.ops.entry(label()).or_default();
        e.0 += 1;
        e.1 += dt.saturating_sub(inner);
        out
    }

    /// Check before consuming the operand. Retry on the peeled shape only on failure.
    fn check(h: &mut Heap, x: &V, check: impl Fn(&Heap, &V) -> Result<(), TypeError>) -> Result<(), TypeError> {
        let Err(e) = check(h, x) else { return Ok(()) };
        Err(Self::note_one_field(h, x, e, check))
    }

    /// A shape error, with corgi's note when the operand holds a one-field tuple where the op
    /// would take its field: the trap of writing `(e)` for `e`. Found by checking the op again on
    /// the operand's shape with every one-field tuple replaced by its field, which costs nothing
    /// unless there is an error. An ascription notes it itself, at the part that fails.
    fn note_one_field(h: &mut Heap<'_>, x: &V, e: TypeError, check: impl Fn(&Heap, &V) -> Result<(), TypeError>) -> TypeError {
        fn peel(s: &Shape) -> Shape {
            match s {
                Shape::Prod(fs) if fs.len() == 1 => peel(&fs[0]),
                Shape::Prod(fs) => Shape::Prod(fs.iter().map(peel).collect()),
                Shape::Sum(ls) => Shape::Sum(ls.iter().map(peel).collect()),
                Shape::List(e) => Shape::List(Box::new(peel(e))),
                Shape::Opaque(_) | Shape::Int | Shape::Float | Shape::Unit => s.clone(),
            }
        }
        let shape = h.shape(x);
        let peeled = peel(&shape);
        if peeled == shape { return e; }
        let y = h.empty(&peeled);
        let fits = check(h, &y).is_ok();
        h.release(y);
        if fits { TypeError(e.0 + crate::shape::ONE_FIELD) } else { e }
    }

    fn shape(&mut self, h: &mut Heap, x: V, op: ShapeOp) -> Result<V, TypeError> {
        self.measured(|| format!("Shape({op:?})"), |_| {
            Self::check(h, &x, |h, x| h.check_shape(&op, x))?;
            Ok(h.apply_shape(&op, x))
        })
    }

    fn moves(&mut self, h: &mut Heap, x: V, op: MoveOp) -> Result<V, TypeError> {
        self.measured(|| format!("Move({op:?})"), |_| {
            Self::check(h, &x, |h, x| h.check_move(&op, x))?;
            Ok(h.apply_move(&op, x))
        })
    }

    fn order(&mut self, h: &mut Heap, x: V, op: OrderOp) -> Result<V, TypeError> {
        self.measured(|| format!("Order({op:?})"), |_| {
            Self::check(h, &x, |h, x| h.check_order(&op, x))?;
            Ok(h.apply_order(&op, x))
        })
    }

    fn rows(&mut self, h: &mut Heap, x: V, op: RowsOp) -> Result<V, TypeError> {
        self.measured(|| format!("Rows({op:?})"), |_| {
            Self::check(h, &x, |h, x| h.check_rows(&op, x))?;
            Ok(h.apply_rows(&op, x))
        })
    }

    fn wise(&mut self, h: &mut Heap, x: V, op: WiseOp) -> Result<V, TypeError> {
        self.measured(|| match &op {
            WiseOp::BinK(b, Scalar::Float(k), left) => format!("Wise(BinK({b:?}, F({:?}), {left}))", f64_of_key(*k)),
            WiseOp::CmpK(p, Scalar::Float(k)) => format!("Wise(CmpK({p:?}, F({:?})))", f64_of_key(*k)),
            _ => format!("Wise({op:?})"),
        }, |_| {
            Self::check(h, &x, |h, x| h.check_wise(&op, x))?;
            Ok(h.apply_wise(&op, x))
        })
    }

    /// Select a family once per batch. Bodies borrow their closed graphs and
    /// run in fresh frames above this one, including when typing on zero rows.
    fn apply(&mut self, h: &mut Heap, op: &NumOp, x: V) -> Result<V, TypeError> {
        match op {
            NumOp::Core(c) => match c {
                Op::Pattern(p) => self.measured(|| format!("Check({p:?})"), |_| {
                    p.check_sh(h.sh(&x)).map_err(TypeError)?;
                    Ok(x)
                }),
                Op::Clone => self.measured(|| "Clone".into(), |_| { h.flat(&x); Ok(x) }),
                Op::Field(i) => self.measured(|| format!("Field({i})"), |_| {
                    Self::check(h, &x, |h, x| match h.sh(x).arity() {
                        Some(n) if *i < n => Ok(()),
                        _ => TypeError::expected("field", &format!("a product of more than {i} fields"), h.sh(x)),
                    })?;
                    Ok(h.field(x, *i))
                }),
                Op::Lit(v) => self.measured(|| "Lit".into(), |_| {
                    if v.root().len() != 1 {
                        return Err(TypeError(format!("literal: expected one row, got {}", v.root().len())));
                    }
                    let rows = h.rows(&x);
                    h.release(x);
                    Ok(v.literal(h, rows))
                }),
                Op::Unit => self.measured(|| "Unit".into(), |_| {
                    let rows = h.rows(&x);
                    h.release(x);
                    Ok(h.unit(rows))
                }),
                Op::Inject(t, lanes) => self.measured(|| format!("Shape(Inject({t}))"), |_| {
                    Self::check(h, &x, |h, x| h.check_inject(x, *t, lanes))?;
                    Ok(h.inject(x, *t, lanes))
                }),
                Op::MapList(g) => self.measured(|| "Map".into(), |this| {
                    Self::check(h, &x, |h, x| h.check_body(c, x))?;
                    h.map_elems(x, |h, e| this.try_run(h, g, e))
                }),
                Op::MapSum(arms) => self.measured(|| "MapSum".into(), |this| {
                    Self::check(h, &x, |h, x| h.check_body(c, x))?;
                    h.map_lanes(x, arms, |h, g, v| this.try_run(h, g, v))
                }),
                Op::Fold(g) => self.measured(|| "Fold".into(), |this| {
                    Self::check(h, &x, |h, x| h.check_body(c, x))?;
                    let (seed, list) = h.unpair(x);
                    h.fold_rows(seed, list, |h, pair| this.try_run(h, g, pair))
                }),
                Op::FoldScan(g) => self.measured(|| "FoldScan".into(), |this| {
                    Self::check(h, &x, |h, x| h.check_body(c, x))?;
                    let (seed, list) = h.unpair(x);
                    h.fold_scan_rows(seed, list, |h, pair| this.try_run(h, g, pair))
                }),
                Op::Select => self.wise(h, x, WiseOp::Select),
                Op::Enlist => self.shape(h, x, ShapeOp::Enlist),
                Op::Zip => self.shape(h, x, ShapeOp::Zip),
                Op::Transpose => self.shape(h, x, ShapeOp::Transpose),
                Op::Flatten => self.shape(h, x, ShapeOp::Flatten),
                Op::Chunk(k) => self.shape(h, x, ShapeOp::Chunk(*k)),
                Op::Cut => self.shape(h, x, ShapeOp::Cut),
                Op::Filter => self.moves(h, x, MoveOp::Filter),
                Op::Append => self.moves(h, x, MoveOp::Append),
                Op::CapList => self.moves(h, x, MoveOp::CapList),
                Op::CapSum => self.moves(h, x, MoveOp::CapSum),
                Op::Gather => self.moves(h, x, MoveOp::Gather),
                Op::GatherRange => self.moves(h, x, MoveOp::GatherRange),
                Op::Range => self.rows(h, x, RowsOp::Range),
                Op::Iota => self.rows(h, x, RowsOp::Iota),
                Op::Branch(n) => self.moves(h, x, MoveOp::Branch(*n)),
                Op::Unwrap => self.moves(h, x, MoveOp::Unwrap),
                Op::Weave => self.shape(h, x, ShapeOp::Weave),
                Op::Unweave => self.shape(h, x, ShapeOp::Unweave),
                Op::Hash => self.order(h, x, OrderOp::Hash),
                Op::Len => self.shape(h, x, ShapeOp::Len),
            },
            NumOp::Arith(a) => match a {
                ArithOp::Bin(b) => self.wise(h, x, WiseOp::Bin(bin(b))),
                ArithOp::BinImm(b, k) => self.wise(h, x, WiseOp::BinK(bin(b), *k, false)),
                ArithOp::ImmBin(k, b) => self.wise(h, x, WiseOp::BinK(bin(b), *k, true)),
                ArithOp::Bits(b) => self.wise(h, x, WiseOp::Bin(bits(b))),
                ArithOp::BitsImm(b, k) => self.wise(h, x, WiseOp::BinK(bits(b), Scalar::Int(*k), false)),
                ArithOp::ImmBits(k, b) => self.wise(h, x, WiseOp::BinK(bits(b), Scalar::Int(*k), true)),
                ArithOp::Shift(s, n) => self.wise(h, x, WiseOp::Shift(*s, *n)),
                ArithOp::Neg => self.wise(h, x, WiseOp::Neg),
                ArithOp::ToFloat => self.wise(h, x, WiseOp::ToFloat),
                ArithOp::Reduce(r) => self.rows(h, x, RowsOp::Reduce(*r)),
                ArithOp::Scan(r) => self.rows(h, x, RowsOp::Scan(*r)),
            },
            NumOp::Cmp(c) => match c {
                CmpOp::Rel(p) => self.wise(h, x, WiseOp::Cmp(*p)),
                CmpOp::RelImm(p, k) => self.wise(h, x, WiseOp::CmpK(*p, *k)),
                CmpOp::Min => self.wise(h, x, WiseOp::Bin(Bin::Min)),
                CmpOp::Max => self.wise(h, x, WiseOp::Bin(Bin::Max)),
                CmpOp::MinImm(k) => self.wise(h, x, WiseOp::BinK(Bin::Min, *k, false)),
                CmpOp::MaxImm(k) => self.wise(h, x, WiseOp::BinK(Bin::Max, *k, false)),
                CmpOp::SortBy => self.order(h, x, OrderOp::SortBy),
                CmpOp::SortLimit(k) => self.order(h, x, OrderOp::SortLimit(*k)),
                CmpOp::Adjacent => self.order(h, x, OrderOp::Adjacent),
                CmpOp::Find => self.order(h, x, OrderOp::Find),
            },
            NumOp::Text(t) => match t {
                TextOp::Split(d) => self.rows(h, x, RowsOp::Split(*d)),
                TextOp::ParseInt => self.rows(h, x, RowsOp::ParseInt),
            },
            NumOp::Host(c) => self.measured(|| format!("Call({})", c.0.name()), |_| {
                let k = &c.0;
                crate::ops::host::check_declared(&**k).map_err(TypeError)?;
                Self::check(h, &x, |h, x| {
                    if h.sh(x).is_type(k.input()) { Ok(()) }
                    else { TypeError::expected(k.name(), &format!("input {}", k.input()), h.sh(x)) }
                })?;
                let rows = h.rows(&x);
                let output = k.output();
                // Typed from the declared output, without calling the kernel.
                if rows == 0 { h.release(x); return Ok(h.empty(output)); }
                let out = k.eval(h, x);
                assert!(h.sh(&out).is_type(output), "{}: declared output {}, returned {}", k.name(), k.output(), h.sh(&out));
                assert_eq!(h.rows(&out), rows, "{}: {rows} rows in, {} rows out", k.name(), h.rows(&out));
                Ok(out)
            }),
        }
    }
}

#[cfg(all(test, feature = "profile"))]
#[test]
fn profile_excludes_nested_work_from_the_parent() {
    let mut eval = Eval::profiled();
    let mut h = Heap::new();
    let out = eval.measured(|| "parent".into(), |eval| {
        // Charge the whole interval to nested work without depending on clock resolution.
        *eval.prof.as_mut().unwrap().stack.last_mut().unwrap() = Duration::MAX;
        Ok(h.unit(1))
    }).unwrap();
    h.release(out);
    assert_eq!(eval.report(), [("parent".into(), 1, Duration::ZERO)]);
}
