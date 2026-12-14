//! A small evaluator over the arena, in the shape of corgi's `try_eval_graph`.
//!
//! A program is a list of steps in dependency order. Each step reads earlier steps by index. A
//! step's value is moved to its last reader and shared (one increment) with the others, so an op
//! that receives the only handle to a column may write it in place.

use crate::flat::col::{Affine, ColData, Kind};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use crate::flat::heap::TypeError;
use crate::flat::heap::{Const, Heap, Shape, V};
use crate::flat::kernels::{moves::MoveOp, order::OrderOp, rows::RowsOp, shape::ShapeOp, wise::WiseOp};

/// One operation on one input value: the structural core, one family of kernels, or a body.
#[derive(Clone, Debug)]
pub enum Op {
    /// The input unchanged (corgi's `Pattern`, a type check).
    Id,
    /// `clone`: no change to the value; it resolves a route.
    Clone,
    /// Field `i` of a product.
    Field(usize),
    /// A constant, one copy per row of the input.
    Lit(Const),
    /// Forget the payload, keep the row count.
    Unit,
    /// The kernel families, each in its file under `kernels`.
    Shape(ShapeOp),
    Move(MoveOp),
    Wise(WiseOp),
    Rows(RowsOp),
    Order(OrderOp),
    /// The body, run once over a list's whole element column.
    Map(Program),
    /// On a pair `(seed, list)`: each row's left fold of its list from its seed. The body maps
    /// `(state, element)` to the next state, and runs once per round over every row still running.
    Fold(Program),
    /// On a pair `(seed, list)`: the fold whose body gives `(state, output)`; the result is
    /// `(state, list of outputs)`.
    FoldScan(Program),
    /// On a sum: a body for each listed lane; the other lanes are kept.
    MapSum(Vec<(usize, Program)>),
    /// A host kernel, supplied from outside flat (DDIR's `call`).
    Call(Call),
    /// An ascription: the value is passed on unchanged if its shape fits the pattern, and is a
    /// shape error otherwise.
    Check(Pattern),
}

/// An ascription's pattern: corgi's, checked against headers (`Pattern::check_sh`).
pub use crate::Pattern;

/// A host kernel as an op, named by its kernel: corgi's [`crate::HostKernel`], which is written
/// against `Value`, so its operand leaves the arena for the call and its result comes back.
#[derive(Clone)]
pub struct Call(pub Arc<dyn crate::HostKernel>);

impl std::fmt::Debug for Call {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Call({})", self.0.name()) }
}

impl Op {
    /// A short name, for profiles: the variant and its arguments, but not a body's program.
    pub fn name(&self) -> String {
        match self {
            Op::Map(_) => "Map".into(),
            Op::Fold(_) => "Fold".into(),
            Op::FoldScan(_) => "FoldScan".into(),
            Op::MapSum(_) => "MapSum".into(),
            Op::Lit(_) => "Lit".into(),
            Op::Call(c) => format!("{c:?}"),
            Op::Shape(ShapeOp::Inject(t, _)) => format!("Shape(Inject({t}))"),
            op => format!("{op:?}"),
        }
    }
}

impl From<ShapeOp> for Op { fn from(o: ShapeOp) -> Op { Op::Shape(o) } }
impl From<MoveOp> for Op { fn from(o: MoveOp) -> Op { Op::Move(o) } }
impl From<WiseOp> for Op { fn from(o: WiseOp) -> Op { Op::Wise(o) } }
impl From<RowsOp> for Op { fn from(o: RowsOp) -> Op { Op::Rows(o) } }
impl From<OrderOp> for Op { fn from(o: OrderOp) -> Op { Op::Order(o) } }

/// One step of a program.
#[derive(Clone, Debug)]
pub enum Step {
    /// The program's argument.
    Input,
    /// A product of earlier steps (no steps: the unit column).
    Tuple(Vec<usize>),
    /// An op applied to an earlier step.
    Op(Op, usize),
}

/// Steps in dependency order, and which one is the result.
#[derive(Clone, Debug)]
pub struct Program {
    pub steps: Vec<Step>,
    pub output: usize,
    /// How many times each step is read, the output counting once: fixed by the program.
    uses: Vec<usize>,
}

impl Program {
    /// How many times each step is read, counting the output as one read.
    fn uses(steps: &[Step], output: usize) -> Vec<usize> {
        let mut uses = vec![0; steps.len()];
        for step in steps {
            match step {
                Step::Input => {}
                Step::Tuple(xs) => for &x in xs { uses[x] += 1 },
                Step::Op(_, x) => uses[*x] += 1,
            }
        }
        uses[output] += 1;
        uses
    }
}

/// The evaluator's scratch, kept from run to run: step values and remaining reads, as stacks
/// that a map's body pushes onto and pops, and the fields of a tuple being built.
#[derive(Default)]
pub struct Eval {
    vals: Vec<Option<V>>,
    uses: Vec<usize>,
    fields: Vec<V>,
    /// Time per op, when asked for ([`Eval::profiled`]).
    prof: Option<Profile>,
}

/// Each op's runs and own time, excluding nested calls.
#[derive(Default)]
struct Profile {
    /// The time of the ops run inside each op still running.
    stack: Vec<Duration>,
    ops: HashMap<String, (u64, Duration)>,
}

/// Run `p` on `arg` in `h`, consuming `arg`, with fresh scratch.
pub fn eval(h: &mut Heap<'_>, p: &Program, arg: V) -> V {
    Eval::default().run(h, p, arg)
}

impl Eval {
    /// An evaluator that times each op.
    pub fn profiled() -> Self { Eval { prof: Some(Profile::default()), ..Self::default() } }

    /// (op, runs, own time), most time first, since this evaluator was made.
    pub fn report(&self) -> Vec<(String, u64, Duration)> {
        let mut v: Vec<_> = self.prof.iter().flat_map(|p| p.ops.iter().map(|(k, &(n, t))| (k.clone(), n, t))).collect();
        v.sort_by_key(|r| std::cmp::Reverse(r.2));
        v
    }

    /// Run `p` on `arg` in `h`, consuming `arg`. Once the scratch has grown, a run allocates only
    /// the columns its ops write.
    pub fn run(&mut self, h: &mut Heap<'_>, p: &Program, arg: V) -> V {
        self.try_run(h, p, arg).unwrap_or_else(|e| panic!("shape error: {}", e.0))
    }

    /// The program's output shape on input of `shape`, or the first shape error: the program run
    /// on zero rows, which builds headers and no columns, as corgi types a graph by evaluating it
    /// on empty columns.
    pub fn shape_of(&mut self, p: &Program, shape: &crate::flat::heap::Shape) -> Result<crate::flat::heap::Shape, TypeError> {
        let mut h = Heap::new();
        let x = h.empty(shape);
        let out = self.try_run(&mut h, p, x)?;
        Ok(h.shape(&out))
    }

    /// [`Eval::run`], with a shape error returned rather than raised.
    pub fn try_run(&mut self, h: &mut Heap<'_>, p: &Program, arg: V) -> Result<V, TypeError> {
        self.run_steps(h, p, arg, |_, _, _| {})
    }

    /// Observe this frame's results before their last reads consume them.
    /// Nested programs enter through try_run with their own frame.
    pub(crate) fn run_steps(&mut self, h: &mut Heap<'_>, p: &Program, arg: V,
        mut observe: impl FnMut(usize, &Heap<'_>, &V),
    ) -> Result<V, TypeError> {
        // This run's frame on each stack: a map's or fold's body runs nested, above its caller's.
        let base = (self.vals.len(), self.uses.len());
        self.uses.extend_from_slice(&p.uses);
        let rows = h.rows(&arg);
        let mut arg = Some(arg);
        for step in &p.steps {
            let v = match step {
                Step::Input => arg.take().expect("one Input step"),
                Step::Tuple(xs) if xs.is_empty() => h.unit(rows),
                Step::Tuple(xs) => {
                    for &x in xs { let f = self.take(h, base, x); self.fields.push(f); }
                    h.prod(self.fields.drain(..))
                }
                Step::Op(op, x) => {
                    let x = self.take(h, base, *x);
                    let v = if self.prof.is_some() { self.timed(h, op, x) } else { self.apply(h, op, x) };
                    match v {
                        Ok(v) => v,
                        // The frame is dropped as it stands: the arena is the caller's to discard.
                        Err(e) => { self.vals.truncate(base.0); self.uses.truncate(base.1); return Err(e); }
                    }
                }
            };
            observe(self.vals.len() - base.0, h, &v);
            self.vals.push(Some(v));
        }
        // Steps nothing read are released now; an unused Input never became a step's value.
        let out = self.vals[base.0 + p.output].take().expect("the output");
        for v in self.vals.drain(base.0..).flatten() { h.release(v); }
        self.uses.truncate(base.1);
        if let Some(a) = arg { h.release(a); }
        Ok(out)
    }

    /// Step `i`'s value: moved out on its last read, shared before that.
    fn take(&mut self, h: &mut Heap<'_>, base: (usize, usize), i: usize) -> V {
        let u = &mut self.uses[base.1 + i];
        *u -= 1;
        let slot = &mut self.vals[base.0 + i];
        if *u == 0 { slot.take().expect("read after last use") } else { h.share(slot.as_ref().expect("read after last use")) }
    }

    fn timed(&mut self, h: &mut Heap<'_>, op: &Op, x: V) -> Result<V, TypeError> {
        self.prof.as_mut().unwrap().stack.push(Duration::ZERO);
        let t = Instant::now();
        let out = self.apply(h, op, x);
        let dt = t.elapsed();
        let p = self.prof.as_mut().unwrap();
        let inner = p.stack.pop().unwrap_or_default();
        if let Some(top) = p.stack.last_mut() { *top += dt; }
        let e = p.ops.entry(op.name()).or_default();
        e.0 += 1;
        e.1 += dt.saturating_sub(inner);
        out
    }

    fn apply(&mut self, h: &mut Heap<'_>, op: &Op, x: V) -> Result<V, TypeError> {
        if let Err(e) = Self::check(h, op, &x) { return Err(Self::note_one_field(h, op, &x, e)); }
        let out = match op {
            Op::Id | Op::Check(_) => x,
            Op::Clone => { h.flat(&x); x }
            Op::Field(i) => h.field(x, *i),
            Op::Lit(c) => {
                let rows = h.rows(&x);
                h.release(x);
                // An integer is an affine constant, with no buffer. A float fills a column. Anything
                // else is one row, routed to every row by constant positions, or copied for a leaf.
                match c {
                    Const::Int(k, kind) => return Ok(h.affine_leaf(Affine::constant(*k, rows), *kind)),
                    Const::Float(k) => return Ok(h.leaf(ColData::f64(vec![*k; rows]))),
                    _ => {}
                }
                let one = h.constant(c);
                let zeros = h.affine_leaf(Affine::constant(0, rows), Kind::I64);
                let out = h.route_to(&one, &zeros);
                h.release(one);
                h.release(zeros);
                out
            }
            Op::Unit => { let rows = h.rows(&x); h.release(x); h.unit(rows) }
            Op::Shape(op) => h.apply_shape(op, x),
            Op::Move(op) => h.apply_move(op, x),
            Op::Wise(op) => h.apply_wise(op, x),
            Op::Rows(op) => h.apply_rows(op, x),
            Op::Order(op) => h.apply_order(op, x),
            Op::Call(c) => {
                let k = &c.0;
                let rows = h.rows(&x);
                let output = crate::flat::bridge::flat_shape(k.output());
                // Typed from the declared output, without calling the kernel.
                if rows == 0 { h.release(x); return Ok(h.empty(&output)); }
                // The operand as a `Value` the kernel owns, and its result back in the arena.
                let input = crate::flat::bridge::to_corgi(h, &x);
                h.release(x);
                let out = crate::flat::bridge::to_flat(h, &k.eval(input));
                assert!(h.sh(&out).is_type(&output), "{}: declared output {}, returned {}", k.name(), k.output(), h.sh(&out));
                assert_eq!(h.rows(&out), rows, "{}: {rows} rows in, {} rows out", k.name(), h.rows(&out));
                out
            }
            Op::Map(p) => return h.map_elems(x, |h, e| self.try_run(h, p, e)),
            Op::FoldScan(p) => {
                let (seed, list) = h.unpair(x);
                return h.fold_scan_rows(seed, list, |h, pair| self.try_run(h, p, pair));
            }
            Op::MapSum(arms) => {
                let lanes: Vec<usize> = arms.iter().map(|(k, _)| *k).collect();
                return h.map_lanes(x, &lanes, |h, i, v| self.try_run(h, &arms[i].1, v));
            }
            Op::Fold(p) => {
                let (seed, list) = h.unpair(x);
                return h.fold_rows(seed, list, |h, pair| self.try_run(h, p, pair));
            }
        };
        Ok(out)
    }

    /// The op's shape rule on its operand, read from the headers before any kernel runs. A body's
    /// own type is checked when the body runs.
    fn check(h: &Heap<'_>, op: &Op, x: &V) -> Result<(), TypeError> {
        match op {
            Op::Id | Op::Clone | Op::Lit(_) | Op::Unit => Ok(()),
            Op::Check(p) => p.check_sh(h.sh(x)).map_err(TypeError),
            Op::Field(i) => match h.sh(x).arity() {
                Some(n) if *i < n => Ok(()),
                _ => TypeError::expected("field", &format!("a product of more than {i} fields"), h.sh(x)),
            },
            Op::Shape(op) => h.check_shape(op, x),
            Op::Move(op) => h.check_move(op, x),
            Op::Wise(op) => h.check_wise(op, x),
            Op::Rows(op) => h.check_rows(op, x),
            Op::Order(op) => h.check_order(op, x),
            Op::Call(c) => {
                let k = &c.0;
                crate::ops::host::check_declared(&**k).map_err(TypeError)?;
                if h.sh(x).is_type(&crate::flat::bridge::flat_shape(k.input())) { Ok(()) }
                else { TypeError::expected(k.name(), &format!("input {}", k.input()), h.sh(x)) }
            }
            Op::Map(_) | Op::FoldScan(_) | Op::MapSum(_) | Op::Fold(_) => h.check_body(op, x),
        }
    }

    /// A shape error, with corgi's note when the operand holds a one-field tuple where the op
    /// would take its field: the trap of writing `(e)` for `e`. Found by checking the op again on
    /// the operand's shape with every one-field tuple replaced by its field, which costs nothing
    /// unless there is an error. An ascription notes it itself, at the part that fails.
    fn note_one_field(h: &mut Heap<'_>, op: &Op, x: &V, e: TypeError) -> TypeError {
        fn peel(s: &Shape) -> Shape {
            match s {
                Shape::Prod(fs) if fs.len() == 1 => peel(&fs[0]),
                Shape::Prod(fs) => Shape::Prod(fs.iter().map(peel).collect()),
                Shape::Sum(ls) => Shape::Sum(ls.iter().map(peel).collect()),
                Shape::List(e) => Shape::List(Box::new(peel(e))),
                Shape::Leaf(k) => Shape::Leaf(*k),
            }
        }
        if matches!(op, Op::Check(_)) { return e; }
        let shape = h.shape(x);
        let peeled = peel(&shape);
        if peeled == shape { return e; }
        let y = h.empty(&peeled);
        let fits = Self::check(h, op, &y).is_ok();
        h.release(y);
        if fits { TypeError(e.0 + crate::shape::ONE_FIELD) } else { e }
    }
}

/// Build a program step by step: each call returns the new step's index.
#[derive(Default)]
pub struct Builder {
    steps: Vec<Step>,
}

impl Builder {
    pub fn input(&mut self) -> usize { self.push(Step::Input) }
    pub fn tuple(&mut self, xs: &[usize]) -> usize { self.push(Step::Tuple(xs.to_vec())) }
    pub fn op(&mut self, op: impl Into<Op>, x: usize) -> usize { self.push(Step::Op(op.into(), x)) }
    pub fn finish(self, output: usize) -> Program {
        let uses = Program::uses(&self.steps, output);
        Program { steps: self.steps, output, uses }
    }
    fn push(&mut self, s: Step) -> usize { self.steps.push(s); self.steps.len() - 1 }
}
