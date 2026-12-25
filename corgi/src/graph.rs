//! The core IR, generic over an op vocabulary `O: OpLike`. The graph owns the two
//! *structural* node kinds — `Input` (the parameter) and `Tuple` (the sole fan-in) —
//! and every other node delegates to the vocabulary.

use crate::ops::NumOp;
use crate::shape::Shape;
use crate::rest::{Root, publish};
use crate::split::Split;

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
    reads: Cached<Vec<usize>>,
    split: Cached<Option<Box<Split<O>>>>,
}

/// What evaluation reads off this wiring alone, worked out once. It does not participate in
/// identity, and a clone or a rewritten graph starts cold.
struct Cached<T>(std::sync::OnceLock<T>);

impl<T> Default for Cached<T> {
    fn default() -> Self { Cached(std::sync::OnceLock::new()) }
}
impl<T> Clone for Cached<T> {
    fn clone(&self) -> Self { Cached::default() }
}
impl<T> PartialEq for Cached<T> {
    fn eq(&self, _: &Self) -> bool { true }
}
impl<T> Eq for Cached<T> {}
impl<T> std::hash::Hash for Cached<T> {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}
impl<T> std::fmt::Debug for Cached<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("..") }
}

impl<O> Graph<O> {
    pub(crate) fn new(nodes: Vec<Node<O>>, output: usize) -> Self {
        Self { nodes, output, reads: Cached::default(), split: Cached::default() }
    }

    /// Each edge reads once, including repeated tuple fields. Returning the
    /// output is one more read, even if later nodes also consume it.
    pub(crate) fn reads(&self) -> &[usize] {
        self.reads.0.get_or_init(|| {
            let mut counts = vec![0; self.nodes.len()];
            for n in &self.nodes {
                for &i in &n.inputs { counts[i] += 1; }
            }
            counts[self.output] += 1;
            counts
        })
    }
}

impl Graph<NumOp> {
    /// This graph with the work that rows may share taken out, if it has any.
    pub(crate) fn split(&self) -> Option<&Split<NumOp>> {
        self.split.0.get_or_init(|| crate::split::split(self).map(Box::new)).as_deref()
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

/// Evaluate a complete root and publish the result. Shape errors panic.
/// Use [`crate::Heap::eval`] for fallible execution or to chain operations.
pub fn eval_graph(g: &Graph<NumOp>, arg: Root) -> Root {
    let mut h = crate::Heap::new();
    let input = arg.import(&mut h);
    let out = h.eval(g, input).unwrap_or_else(|e| panic!("eval_graph: {e}"));
    publish(&mut h, out).expect("publish graph output")
}

/// The output shape of the graph on input of shape `input`, or its first shape error: by running
/// the graph on zero rows.
///
/// A caller can use [`Shape::Opaque`] to check the graph once for many input shapes.
/// For example, `select` accepts `(Int, T0, T0)` and returns `T0`.
/// A projection out of `T0` fails because its structure is unknown.
/// Supply concrete shapes to build data and run the graph.
pub fn shape_of(g: &Graph<NumOp>, input: &Shape) -> Result<Shape, String> {
    crate::flat::shape(g, input)
}

/// Return the logical shape of each node in graph order, including dead nodes.
/// References read as the rows they name. Closed bodies are checked in their own
/// frames and their nodes do not appear in the enclosing graph's result.
pub fn node_shapes(graph: &Graph<NumOp>, input: &Shape) -> Result<Vec<Shape>, String> {
    use crate::flat::{eval::Eval, heap::Heap};
    let mut shapes = Vec::with_capacity(graph.node_count());
    let mut heap = Heap::new();
    let arg = heap.empty(input);
    Eval::default().run_graph(&mut heap, graph, arg, |h, value| {
        shapes.push(h.shape(value));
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
        Graph::new(self.nodes, output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{columns as col, Op};
    use std::hash::{DefaultHasher, Hash, Hasher};

    #[test]
    fn read_counts_are_per_graph_and_do_not_affect_identity() {
        let hash = |g: &Graph<NumOp>| {
            let mut h = DefaultHasher::new();
            g.hash(&mut h);
            h.finish()
        };
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let x = b.add(Op::Enlist, vec![i]);
        b.tuple(vec![x, x]);
        let g = b.finish(x);
        let cold = g.clone();
        let before = hash(&g);
        for _ in 0..2 {
            assert_eq!(eval_graph(&g, col::ints(vec![3])), col::list(vec![1], col::ints(vec![3])));
            assert_eq!(g.reads(), &[1, 3, 0]);
        }
        assert_eq!(cold, g);
        assert_eq!(hash(&g), before);
        assert_eq!(format!("{cold:?}"), format!("{g:?}"));
        assert!(g.clone().reads.0.get().is_none());
    }

    #[test]
    fn tuple_without_fields_uses_argument_length_with_or_without_input() {
        for present in [false, true] {
            let mut b = Builder::<NumOp>::default();
            if present { b.input(); }
            let unit = b.tuple(vec![]);
            assert_eq!(eval_graph(&b.finish(unit), col::ints(vec![4, 5])), col::unit(2));
        }
    }

    #[test]
    fn closed_bodies_check_dead_nodes_in_their_own_frame() {
        let graph = |dead| {
            let mut body = Builder::<NumOp>::default();
            let i = body.input();
            body.add(dead, vec![i]);
            let mut b = Builder::<NumOp>::default();
            let list = b.input();
            let out = b.add(Op::MapList(Box::new(body.finish(i))), vec![list]);
            b.add(Op::Len, vec![out]);
            b.finish(out)
        };
        let shape = Shape::List(Box::new(Shape::Int));
        let g = graph(Op::Unit);
        assert_eq!(node_shapes(&g, &shape).unwrap(), [shape.clone(), shape.clone(), Shape::Int]);
        let NodeKind::Op(NumOp::Core(Op::MapList(body))) = &g.nodes[1].kind else { unreachable!() };
        assert_eq!(body.reads.0.get().unwrap(), &[2, 0]);
        assert!(node_shapes(&graph(Op::Len), &shape).is_err());
    }
}
