//! A small evaluator over the arena, in the shape of corgi's `try_eval_graph`.
//!
//! A program is a list of steps in dependency order. Each step reads earlier steps by index. A
//! step's value is moved to its last reader and shared (one increment) with the others, so an op
//! that receives the only handle to a column may write it in place.

use crate::heap::{Heap, Shape, V};
use crate::kernels::rows::Red;
use crate::kernels::wise::{Bin, Num, Pred, Shift};

/// One operation on one input value.
#[derive(Clone, Debug)]
pub enum Op {
    /// The input unchanged (corgi's `Pattern`, a type check).
    Id,
    /// Make a route over the input (`ref`), or resolve one (`clone`): no change to the value.
    Ref,
    Clone,
    /// Field `i` of a product.
    Field(usize),
    /// A constant, one copy per row of the input.
    Lit(Const),
    /// Forget the payload, keep the row count.
    Unit,
    /// Element-wise on leaves: two operands, or one and a constant (`x op k`, or `k op x` when
    /// the flag is set).
    Bin(Bin),
    BinK(Bin, Num, bool),
    Neg,
    ToFloat,
    Shift(Shift, u32),
    /// Structural comparison of two values, or of a leaf with a constant: a mask.
    Cmp(Pred),
    CmpK(Pred, Num),
    /// `(mask, then, else)`: per-row blend.
    Select,
    /// Structure and movement (see `kernels::shape`).
    Enlist,
    Zip,
    Transpose,
    Flatten,
    Chunk(usize),
    Cut,
    Filter,
    Append,
    CapList,
    Gather,
    Range,
    Iota,
    Inject(usize, Vec<Shape>),
    Branch(usize),
    Unwrap,
    /// Per list row: folds, scans, and splitting bytes at a delimiter.
    Reduce(Red),
    Scan(Red),
    Split(u8),
    /// Order: sort with runs, top-k, run starts, equal ranges, content hash.
    SortBy,
    SortLimit(usize),
    Adjacent,
    Find,
    Hash,
    /// `x + y`, `x - y`, `x * y` on a pair of integer columns.
    Add,
    Sub,
    Mul,
    /// `x + k`, `x * k` on an integer column (corgi's immediates).
    AddK(i64),
    MulK(i64),
    /// Each list row's length.
    Len,
    /// Each list row's sum, for a list of integers.
    FoldAdd,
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
}

/// A constant value: one row of it.
#[derive(Clone, Debug, PartialEq)]
pub enum Const {
    Int(i64),
    Float(f64),
    Tuple(Vec<Const>),
    List(Vec<Const>),
}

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
}

/// Run `p` on `arg` in `h`, consuming `arg`, with fresh scratch.
pub fn eval(h: &mut Heap<'_>, p: &Program, arg: V) -> V {
    Eval::default().run(h, p, arg)
}

impl Eval {
    /// Run `p` on `arg` in `h`, consuming `arg`. Once the scratch has grown, a run allocates only
    /// the columns its ops write.
    pub fn run(&mut self, h: &mut Heap<'_>, p: &Program, arg: V) -> V {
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
                    self.apply(h, op, x)
                }
            };
            self.vals.push(Some(v));
        }
        // Steps nothing read are released now; an unused Input never became a step's value.
        let out = self.vals[base.0 + p.output].take().expect("the output");
        for v in self.vals.drain(base.0..).flatten() { h.release(v); }
        self.uses.truncate(base.1);
        if let Some(a) = arg { h.release(a); }
        out
    }

    /// Step `i`'s value: moved out on its last read, shared before that.
    fn take(&mut self, h: &mut Heap<'_>, base: (usize, usize), i: usize) -> V {
        let u = &mut self.uses[base.1 + i];
        *u -= 1;
        let slot = &mut self.vals[base.0 + i];
        if *u == 0 { slot.take().expect("read after last use") } else { h.share(slot.as_ref().expect("read after last use")) }
    }

    fn apply(&mut self, h: &mut Heap<'_>, op: &Op, x: V) -> V {
        match op {
            Op::Id => x,
            // `ref` is a semantic no-op: a route over the whole value would only be resolved later.
            Op::Ref => x,
            Op::Clone => { h.flat(&x); x }
            Op::Field(i) => h.field(x, *i),
            Op::Lit(c) => {
                let rows = h.rows(&x);
                h.release(x);
                // A number fills a column; anything else is one row, routed to every row.
                match c {
                    Const::Int(k) => return h.leaf(crate::col::ColData::i64(vec![*k; rows])),
                    Const::Float(k) => return h.leaf(crate::col::ColData::f64(vec![*k; rows])),
                    _ => {}
                }
                let one = h.constant(c);
                let zeros = vec![0; rows];
                let out = h.gather(&[&one], &zeros, &zeros);
                h.release(one);
                out
            }
            Op::Unit => { let rows = h.rows(&x); h.release(x); h.unit(rows) }
            Op::Bin(op) => { let (a, b) = h.unpair(x); h.bin(a, b, *op) }
            Op::BinK(op, k, left) => h.bin_k(x, *op, *k, *left),
            Op::Neg => h.neg(x),
            Op::ToFloat => h.to_float(x),
            Op::Shift(s, n) => h.shift(x, *s, *n),
            Op::Cmp(p) => { let (a, b) = h.unpair(x); h.cmp(a, b, *p) }
            Op::CmpK(p, k) => h.cmp_k(x, *p, *k),
            Op::Enlist => h.enlist(x),
            Op::Zip => h.zip(x),
            Op::Transpose => h.transpose(x),
            Op::Flatten => h.flatten(x),
            Op::Chunk(k) => h.chunk(x, *k),
            Op::Cut => h.cut(x),
            Op::Filter => h.filter(x),
            Op::Append => h.append(x),
            Op::CapList => h.cap_list(x),
            Op::Gather => h.gather_in(x),
            Op::Range => h.range(x),
            Op::Iota => h.iota(x),
            Op::Inject(t, lanes) => h.inject(x, *t, lanes),
            Op::Branch(n) => h.branch(x, *n),
            Op::Unwrap => h.unwrap(x),
            Op::Reduce(r) => h.reduce(x, *r),
            Op::Scan(r) => h.scan(x, *r),
            Op::Split(d) => h.split(x, *d),
            Op::SortBy => h.sort_by(x).expect("sort_by: a key shape not handled yet"),
            Op::SortLimit(k) => h.sort_limit(x, *k).expect("sort_limit: a key shape not handled yet"),
            Op::Adjacent => h.adjacent(x),
            Op::Find => h.find(x).expect("find: a key shape not handled yet"),
            Op::Hash => h.hash_rows(x),
            Op::Select => {
                let m = h.field_of(&x, 0);
                let t = h.field_of(&x, 1);
                let e = h.field_of(&x, 2);
                h.release(x);
                h.select(m, t, e)
            }
            Op::Add | Op::Sub | Op::Mul => {
                let (a, b) = h.unpair(x);
                match op {
                    Op::Add => h.zip_i64(a, b, |p, q| p.wrapping_add(q)),
                    Op::Sub => h.zip_i64(a, b, |p, q| p.wrapping_sub(q)),
                    _ => h.zip_i64(a, b, |p, q| p.wrapping_mul(q)),
                }
            }
            Op::AddK(k) => { let k = *k; h.map_i64(x, |p| p.wrapping_add(k)) }
            Op::MulK(k) => { let k = *k; h.map_i64(x, |p| p.wrapping_mul(k)) }
            Op::Len => h.len(x),
            Op::FoldAdd => h.fold_add(x),
            Op::Map(body) => h.map_elems(x, |h, e| self.run(h, body, e)),
            Op::FoldScan(body) => {
                let (seed, list) = h.unpair(x);
                h.fold_scan_rows(seed, list, |h, pair| self.run(h, body, pair))
            }
            Op::MapSum(arms) => {
                let lanes: Vec<usize> = arms.iter().map(|(k, _)| *k).collect();
                h.map_lanes(x, &lanes, |h, i, v| self.run(h, &arms[i].1, v))
            }
            Op::Fold(body) => {
                let (seed, list) = h.unpair(x);
                h.fold_rows(seed, list, |h, pair| self.run(h, body, pair))
            }
        }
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
    pub fn op(&mut self, op: Op, x: usize) -> usize { self.push(Step::Op(op, x)) }
    pub fn finish(self, output: usize) -> Program {
        let uses = Program::uses(&self.steps, output);
        Program { steps: self.steps, output, uses }
    }
    fn push(&mut self, s: Step) -> usize { self.steps.push(s); self.steps.len() - 1 }
}
