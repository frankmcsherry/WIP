//! The core IR, generic over an op vocabulary `O: OpLike`. The graph owns the two
//! *structural* node kinds — `Input` (the parameter) and `Tuple` (the sole fan-in) —
//! and every other node delegates to the vocabulary.

use crate::ops::NumOp;
use crate::shape::Shape;
use crate::value::Value;

/// An op vocabulary exposes its body graphs to structural passes.
pub trait OpLike: Sized {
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

/// Return the logical shape of each node in graph order, including dead nodes.
/// References read as the rows they name. Closed bodies are checked in their own
/// frames and their nodes do not appear in the enclosing graph's result.
pub fn node_shapes(graph: &Graph<NumOp>, input: &Shape) -> Result<Vec<Shape>, String> {
    use crate::flat::{bridge, eval::Eval, heap::Heap};
    let (program, at) = bridge::translate_nodes(graph)?;
    let mut shapes = Vec::with_capacity(at.len());
    let mut heap = Heap::new();
    let arg = heap.empty(&bridge::flat_shape(input));
    Eval::default().run_steps(&mut heap, &program, arg, |step, h, value| {
        if at.get(shapes.len()) == Some(&step) {
            shapes.push(bridge::corgi_shape(&h.shape(value)));
        }
    }).map_err(|e| e.0)?;
    debug_assert_eq!(shapes.len(), graph.node_count());
    Ok(shapes)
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
