//! The core IR, generic over an op vocabulary `O: OpLike`. The graph owns the two
//! *structural* node kinds — `Input` (the parameter) and `Tuple` (the sole fan-in) —
//! and every other node delegates to `O`. A higher layer is simply a richer `O`
//! (e.g. `enum NumOp { Core(CoreOp), Arith(..) }` that embeds this one); the graph,
//! `eval_graph`, and `shape_of` are unchanged across layers.

use crate::ops::NumOp;
use crate::shape::{shape_of_value, Shape};
use crate::value::Value;

/// an op vocabulary: a value-level `eval` — whose `Err` is the SHAPE error, so that `eval` run on a
/// zero-row column is the typer — and any body sub-graphs it carries (so structural passes like
/// `check` can recurse).
pub trait OpLike: Sized {
    fn eval(&self, input: Value) -> Result<Value, String>;
    fn children(&self) -> Vec<&Graph<Self>> {
        Vec::new()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum NodeKind<O> {
    Input,  // arity 0: the graph's parameter (stratum root)
    Tuple,  // arity N: the sole fan-in
    Op(O),  // a unary op
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Node<O> {
    pub(crate) kind: NodeKind<O>,
    pub(crate) inputs: Vec<usize>, // indices of earlier nodes — the edges
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Graph<O> {
    pub(crate) nodes: Vec<Node<O>>,
    pub(crate) output: usize,
    /// The graph as a flat program, translated on first use and kept: see [`FlatCache`].
    pub(crate) flat: FlatCache,
}

/// A graph's flat program, translated when the graph is first run or typed and kept for later
/// calls. It is not part of the graph's value: graphs compare and hash by their nodes alone, and a
/// clone starts without it, since the passes that rewrite a graph start from a clone or rebuild it.
#[derive(Default)]
pub(crate) struct FlatCache(std::sync::OnceLock<Result<crate::flat::eval::Program, String>>);

impl Clone for FlatCache {
    fn clone(&self) -> Self { FlatCache::default() }
}
impl PartialEq for FlatCache {
    fn eq(&self, _: &Self) -> bool { true }
}
impl Eq for FlatCache {}
impl std::hash::Hash for FlatCache {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}
impl std::fmt::Debug for FlatCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("..") }
}

impl Graph<NumOp> {
    /// The graph as a flat program, translated on first use.
    pub(crate) fn program(&self) -> Result<&crate::flat::eval::Program, String> {
        self.flat.0.get_or_init(|| crate::flat::bridge::translate(self)).as_ref().map_err(|op| format!("no flat translation for {op}"))
    }
}

/// An immutable view of one node. Inputs are indices of earlier nodes.
pub enum NodeRef<'a, O> {
    Input,
    Tuple(&'a [usize]),
    Op(&'a O, usize),
}

impl<O> Graph<O> {
    /// Nodes in dependency order, without exposing mutable graph storage.
    pub fn nodes(&self) -> impl ExactSizeIterator<Item = NodeRef<'_, O>> {
        self.nodes.iter().map(|node| match &node.kind {
            NodeKind::Input => NodeRef::Input,
            NodeKind::Tuple => NodeRef::Tuple(&node.inputs),
            NodeKind::Op(op) => NodeRef::Op(op, node.inputs[0]),
        })
    }

    /// The index of the returned node.
    pub fn output(&self) -> usize { self.output }
}

impl<O: OpLike> Graph<O> {
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// structural well-formedness: `Input` 0 edges, `Tuple` any, ops exactly 1; every
    /// edge backward; recurse into body sub-graphs.
    pub fn check(&self) {
        for (i, node) in self.nodes.iter().enumerate() {
            let ok = match &node.kind {
                NodeKind::Input => node.inputs.is_empty(),
                NodeKind::Tuple => true,
                NodeKind::Op(_) => node.inputs.len() == 1,
            };
            assert!(ok, "node {i}: wrong edge count for its kind");
            assert!(node.inputs.iter().all(|&e| e < i), "node {i}: non-backward edge");
            if let NodeKind::Op(o) = &node.kind {
                for child in o.children() {
                    child.check();
                }
            }
        }
    }
}

/// Evaluate the graph on one argument, with the flat evaluator: the argument's columns are borrowed
/// into an arena (floats are copied, as corgi holds them as order keys), the graph's flat program
/// runs, and the result is read back out as a `Value`. A shape error panics; [`shape_of`] reports it.
pub fn eval_graph(g: &Graph<NumOp>, arg: Value) -> Value {
    crate::flat::run(g, &arg).unwrap_or_else(|e| panic!("eval_graph: {e}"))
}

/// The output shape of the graph on input of shape `input`, or its first shape error: the graph's
/// flat program run on zero rows, which builds headers and no columns.
pub fn shape_of(g: &Graph<NumOp>, input: &Shape) -> Result<Shape, String> {
    crate::flat::shape(g, input)
}

/// The reference evaluator, corgi's own: evaluate the graph on one argument, CONSUMING it. `Input`
/// takes it, `Tuple` gathers its edges
/// into a product (or unit at the input row count when empty), every op delegates to `O::eval`.
///
/// A node's value is MOVED to its last consumer and only cloned for earlier ones, so the final
/// reader holds the sole `Arc` to each leaf — `into_*` can move the buffer out (refcount 1) and an
/// op can `Arc::make_mut` in place. Taking `arg` by value extends that to the FIRST op: `Input`
/// moves the argument in rather than cloning it, so a caller that hands off sole ownership pays no
/// input copy. Backward edges (see [`Graph::check`]) make the per-node consumer count a single pass.
pub fn reference_eval_graph<O: OpLike>(g: &Graph<O>, arg: Value) -> Value {
    try_eval_graph(g, arg).unwrap_or_else(|e| panic!("eval_graph: {e}"))
}

/// [`reference_eval_graph`] with the shape error surfaced: the form the typer and body-bearing ops use.
pub(crate) fn try_eval_graph<O: OpLike>(g: &Graph<O>, arg: Value) -> Result<Value, String> {
    let mut uses = vec![0usize; g.nodes.len()];
    for node in &g.nodes { for &i in &node.inputs { uses[i] += 1; } }
    uses[g.output] += 1; // the returned value is a use too, so a consumer can't move it out first

    // take node `i`'s value: move it out on its last use, else clone (a cheap `Arc` bump).
    let take = |vals: &mut Vec<Option<Value>>, uses: &mut [usize], i: usize| -> Value {
        uses[i] -= 1;
        if uses[i] == 0 { vals[i].take().unwrap() }
        else { vals[i].as_ref().unwrap().clone() }
    };

    let rows = arg.len();
    let mut arg = Some(arg); // moved into the (single) `Input` node; `take` errors on a second one
    let mut vals: Vec<Option<Value>> = Vec::with_capacity(g.nodes.len());
    for node in &g.nodes {
        let v = match &node.kind {
            NodeKind::Input => arg.take().expect("graph has more than one Input node"),
            NodeKind::Tuple if node.inputs.is_empty() => Value::Unit(rows),
            NodeKind::Tuple => {
                Value::Prod(node.inputs.iter().map(|&i| take(&mut vals, &mut uses, i)).collect())
            }
            NodeKind::Op(o) => o.eval(take(&mut vals, &mut uses, node.inputs[0]))?,
        };
        vals.push(Some(v));
    }
    Ok(vals[g.output].take().unwrap())
}

/// The reference typer, corgi's own: shape-check the graph given the input's shape: `eval` on a
/// ZERO-ROW column of that shape. Every
/// op is total on zero rows (no data-dependent work remains), reports a mismatched operand as an
/// `Err`, and produces an output of the shape it would at any length — so the value's shape is the
/// program's, and there is no second, type-level copy of the vocabulary to keep in step.
pub fn reference_shape_of<O: OpLike>(g: &Graph<O>, input: &Shape) -> Result<Shape, String> {
    try_eval_graph(g, Value::empty(input)).map(|v| shape_of_value(&v))
}

/// Check every node, including dead code and closed bodies, and retain its shape.
pub(crate) fn node_shapes<O: OpLike>(graph: &Graph<O>, input: &Shape) -> Result<Vec<Shape>, String> {
    // Keep each intermediate shape: a Field needs the arity of its own input, not the root's.
    let mut values: Vec<Value> = Vec::with_capacity(graph.nodes.len());
    for node in &graph.nodes {
        let value = match &node.kind {
            NodeKind::Input => Value::empty(input),
            NodeKind::Tuple if node.inputs.is_empty() => Value::Unit(0),
            NodeKind::Tuple => {
                Value::Prod(node.inputs.iter().map(|&i| values[i].clone()).collect())
            }
            NodeKind::Op(op) => op.eval(values[node.inputs[0]].clone())?,
        };
        values.push(value);
    }
    Ok(values.iter().map(shape_of_value).collect())
}

pub struct Builder<O> {
    nodes: Vec<Node<O>>,
}

impl<O: OpLike> Default for Builder<O> {
    fn default() -> Self {
        Builder { nodes: Vec::new() }
    }
}

impl<O: OpLike> Builder<O> {
    fn push(&mut self, kind: NodeKind<O>, inputs: Vec<usize>) -> usize {
        self.nodes.push(Node { kind, inputs });
        self.nodes.len() - 1
    }
    /// the graph's parameter (one per graph).
    pub fn input(&mut self) -> usize {
        self.push(NodeKind::Input, vec![])
    }
    /// Fan-in: collect edges into a product. No edges produces unit with the
    /// row count of this graph's input, including inside a closed body.
    pub fn tuple(&mut self, inputs: Vec<usize>) -> usize {
        self.push(NodeKind::Tuple, inputs)
    }
    /// a unary op consuming earlier nodes by index. `impl Into<O>` lets a layer's
    /// sub-vocabularies (e.g. `Op<NumOp>` or `ArithOp`) be passed without wrapping.
    pub fn add(&mut self, op: impl Into<O>, inputs: Vec<usize>) -> usize {
        self.push(NodeKind::Op(op.into()), inputs)
    }
    /// copy `g`'s nodes in after the ones built so far, with `g`'s `Input` standing for the node
    /// `input`, and return the copy of `g`'s output: `g` applied to `input`, inside this graph. Bodies
    /// are closed (their `Input` is their own), so they copy as they are.
    pub fn graft(&mut self, g: &Graph<O>, input: usize) -> usize
    where
        O: Clone,
    {
        let mut at = Vec::with_capacity(g.nodes.len());
        for node in &g.nodes {
            at.push(match &node.kind {
                NodeKind::Input => input,
                kind => self.push(kind.clone(), node.inputs.iter().map(|&e| at[e]).collect()),
            });
        }
        at[g.output]
    }
    pub fn finish(self, output: usize) -> Graph<O> {
        Graph { nodes: self.nodes, output, flat: FlatCache::default() }
    }
}
