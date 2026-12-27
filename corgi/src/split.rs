//! Work that many rows share, taken out of a graph so that it can run once for them.
//!
//! In `(query, words) cap_list map ((q, w) -> (q sort, w) f)` every word of a row has the same `q`,
//! and `q sort` would run once per word. [`split`] reads off the wiring which work needs only one
//! field of the input, or only literals, and moves it to graphs of its own. The evaluator runs a
//! literal's work once, and a field's once for each run of rows that name one stored row, and
//! routes the results back to all the rows. Only the data says whether rows do share a field, so
//! the split is prepared here and used where it pays: see `Eval::try_run`.

use crate::graph::{Builder, Graph, Node, NodeKind};
use crate::ops::{NumOp, Op};

/// A graph as `rest` applied to its input and the outputs of `parts`.
pub(crate) struct Split<O> {
    pub(crate) parts: Vec<Part<O>>,
    pub(crate) rest: Graph<O>,
}

/// Work that needs only the field of a field of the input at `path`, which is this graph's input.
/// Without a path it needs only literals, and one row of anything will do.
pub(crate) struct Part<O> {
    pub(crate) path: Option<Vec<usize>>,
    pub(crate) graph: Graph<O>,
    /// The nodes of the whole graph that this one computes: its output, a tuple.
    outputs: Vec<usize>,
}

/// What a node needs: the least field of the input that holds all it reads, or only literals.
#[derive(Clone)]
struct Needs {
    path: Option<Vec<usize>>,
    /// The node is the value at `path`, and not something worked out from it.
    whole: bool,
}

/// One value for every row: a literal, or the empty tuple. Its input only says how many rows.
fn literal(node: &Node<NumOp>) -> bool {
    match &node.kind {
        NodeKind::Input => false,
        NodeKind::Tuple => node.inputs.is_empty(),
        NodeKind::Op(op) => matches!(op, NumOp::Core(Op::Unit | Op::Lit(_))),
    }
}

/// Whether running this node for fewer rows and routing the result could save anything. Not where
/// it only names or wraps columns, nor where it counts, which costs what copying the counts does.
fn works(node: &Node<NumOp>) -> bool {
    !literal(node) && match &node.kind {
        NodeKind::Input | NodeKind::Tuple => false,
        NodeKind::Op(op) => !matches!(op, NumOp::Core(Op::Field(_) | Op::Pattern(_) | Op::Enlist | Op::Inject(..) | Op::Iota | Op::Range)),
    }
}

fn needs(g: &Graph<NumOp>) -> Vec<Needs> {
    let mut out: Vec<Needs> = Vec::with_capacity(g.nodes.len());
    for node in &g.nodes {
        let common = |a: Vec<usize>, b: Vec<usize>| a.into_iter().zip(b).take_while(|(x, y)| x == y).map(|(x, _)| x).collect();
        out.push(match &node.kind {
            NodeKind::Input => Needs { path: Some(vec![]), whole: true },
            _ if literal(node) => Needs { path: None, whole: false },
            NodeKind::Op(NumOp::Core(Op::Pattern(_))) => out[node.inputs[0]].clone(),
            NodeKind::Op(NumOp::Core(Op::Field(f))) if out[node.inputs[0]].whole => {
                let mut field = out[node.inputs[0]].clone();
                field.path.as_mut().expect("the input or a field of it").push(*f);
                field
            }
            _ => Needs { path: node.inputs.iter().filter_map(|&x| out[x].path.clone()).reduce(common), whole: false },
        });
    }
    out
}

/// Nodes of `from` copied into a new graph as they are asked for.
struct Copy<'a> {
    from: &'a Graph<NumOp>,
    to: Builder<NumOp>,
    input: usize,
    /// Where each node is in the new graph, if it is there yet.
    at: Vec<Option<usize>>,
}

impl<'a> Copy<'a> {
    fn new(from: &'a Graph<NumOp>) -> Self {
        let mut to = Builder::default();
        let input = to.input();
        Copy { input, at: vec![None; from.nodes.len()], from, to }
    }

    fn node(&mut self, i: usize) -> usize {
        if let Some(at) = self.at[i] { return at; }
        let node = &self.from.nodes[i];
        // A literal has as many rows as the graph it is in.
        let inputs = node.inputs.iter().map(|&x| if literal(node) { self.input } else { self.node(x) }).collect();
        let at = match &node.kind {
            NodeKind::Input => unreachable!("placed before any node that reads it"),
            NodeKind::Tuple => self.to.tuple(inputs),
            NodeKind::Op(op) => self.to.add(op.clone(), inputs),
        };
        self.at[i] = Some(at);
        at
    }
}

/// Take out the work that needs only literals, or if there is none the work that needs only a
/// field of the input. `None` if there is neither.
///
/// Literals go first, and alone, because their work is always worth running once. The rest is a
/// graph like any other, whose fields are looked at in turn.
pub(crate) fn split(g: &Graph<NumOp>) -> Option<Split<NumOp>> {
    let needs = needs(g);
    take(g, &needs, |path| path.is_none()).or_else(|| take(g, &needs, |path| path.is_some_and(|p| !p.is_empty())))
}

/// Take out the work whose needs satisfy `apart`, a part for each path, as much as there is of it.
fn take(g: &Graph<NumOp>, needs: &[Needs], apart: impl Fn(Option<&Vec<usize>>) -> bool) -> Option<Split<NumOp>> {
    // From the output back: stop at a node that can be taken out, with all it reads.
    let mut read = vec![false; g.nodes.len()];
    read[g.output] = true;
    let mut found: Vec<(Option<Vec<usize>>, Vec<usize>)> = vec![];
    for (i, node) in g.nodes.iter().enumerate().rev().filter(|(i, _)| *i <= g.output) {
        if !read[i] { continue; }
        if !(works(node) && apart(needs[i].path.as_ref())) {
            for &x in &node.inputs { read[x] = true; }
            continue;
        }
        match found.iter_mut().find(|(path, _)| *path == needs[i].path) {
            Some((_, outputs)) => outputs.push(i),
            None => found.push((needs[i].path.clone(), vec![i])),
        }
    }
    if found.is_empty() { return None; }

    let parts: Vec<_> = found.into_iter().map(|(path, outputs)| {
        let mut part = Copy::new(g);
        for (at, n) in part.at.iter_mut().zip(needs) { if n.whole && n.path == path { *at = Some(part.input); } }
        let fields = outputs.iter().map(|&i| part.node(i)).collect();
        let output = part.to.tuple(fields);
        Part { path, graph: part.to.finish(output), outputs }
    }).collect();

    let mut rest = Copy::new(g);
    let arg = rest.to.add(Op::Field(0), vec![rest.input]);
    for (at, node) in rest.at.iter_mut().zip(&g.nodes) { if matches!(node.kind, NodeKind::Input) { *at = Some(arg); } }
    for (p, part) in parts.iter().enumerate() {
        let from = rest.to.add(Op::Field(p + 1), vec![rest.input]);
        for (f, &i) in part.outputs.iter().enumerate() { rest.at[i] = Some(rest.to.add(Op::Field(f), vec![from])); }
    }
    let output = rest.node(g.output);
    Some(Split { parts, rest: rest.to.finish(output) })
}

#[cfg(test)]
mod tests;
