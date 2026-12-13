//! Check the original graph while simplifying its typed wiring.
use crate::graph::{Graph, Node, NodeKind};
use crate::ops::{NumOp, Op};
use crate::Shape;

fn check_body(g: &mut Graph<NumOp>, input: &Shape) -> Result<(), String> {
    let owned = Graph { nodes: std::mem::take(&mut g.nodes), output: g.output, flat: Default::default() };
    *g = typed_wiring(owned, input)?;
    Ok(())
}

pub(in crate::optimize) fn typed_wiring(g: Graph<NumOp>, input: &Shape) -> Result<Graph<NumOp>, String> {
    // Check the original edges before rewrites can make invalid nodes dead.
    let values = crate::node_shapes(&g, input)?;
    let mut built: Vec<Node<NumOp>> = Vec::with_capacity(g.nodes.len());
    let mut remap = vec![0; g.nodes.len()];
    let mut origin = Vec::with_capacity(g.nodes.len());
    let mut root = None;
    for (old, mut node) in g.nodes.into_iter().enumerate() {
        if let NodeKind::Op(NumOp::Core(op)) = &mut node.kind {
            match (op, &values[node.inputs[0]]) {
                (Op::MapList(b), Shape::List(xs)) => check_body(b, xs)?,
                (Op::MapSum(arms), Shape::Sum(lanes)) => {
                    for (tag, b) in arms { check_body(b, &lanes[*tag])?; }
                }
                (Op::Fold(b) | Op::FoldScan(b), Shape::Prod(pair)) => {
                    let Shape::List(xs) = &pair[1] else { unreachable!() };
                    check_body(b, &Shape::Prod(vec![pair[0].clone(), *xs.clone()]))?;
                }
                _ => {}
            }
        }
        for e in &mut node.inputs { *e = remap[*e]; }
        let redirect = match &node.kind {
            NodeKind::Op(NumOp::Core(Op::Pattern(_))) => Some(node.inputs[0]),
            NodeKind::Op(NumOp::Core(Op::Field(i))) => {
                let source = &built[node.inputs[0]];
                matches!(source.kind, NodeKind::Tuple).then(|| source.inputs[*i])
            }
            NodeKind::Tuple if !node.inputs.is_empty() => {
                // Unit positions can come from any producer; prefer the other fields' source.
                let parent = node.inputs.iter()
                    .filter(|&&e| !matches!(values[origin[e]], Shape::Unit))
                    .chain(node.inputs.iter()).find_map(|&e| {
                    matches!(built[e].kind, NodeKind::Op(NumOp::Core(Op::Field(_))))
                        .then(|| built[e].inputs[0])
                });
                let eta = |p: usize| {
                    let Shape::Prod(fields) = &values[origin[p]] else { return false };
                    fields.len() == node.inputs.len() && node.inputs.iter().enumerate().all(|(i, &e)| {
                        matches!(built[e].kind, NodeKind::Op(NumOp::Core(Op::Field(j)))
                            if i == j && built[e].inputs[0] == p)
                        || (matches!(fields[i], Shape::Unit) && matches!(values[origin[e]], Shape::Unit))
                    })
                };
                parent.filter(|&p| eta(p)).or_else(|| root.filter(|&p| eta(p)))
            }
            NodeKind::Op(NumOp::Core(Op::MapList(b)))
                if matches!(b.nodes[b.output].kind, NodeKind::Input) => Some(node.inputs[0]),
            _ => None,
        };
        remap[old] = if let Some(id) = redirect { id } else {
            let id = built.len();
            if matches!(node.kind, NodeKind::Input) { root = Some(id); }
            built.push(node);
            origin.push(old);
            id
        };
    }
    // Eta must see the fields before known-unit fields become unit producers.
    for (node, &old) in built.iter_mut().zip(&origin) {
        if matches!(node.kind, NodeKind::Op(NumOp::Core(Op::Field(_)))) && matches!(values[old], Shape::Unit) {
            node.kind = NodeKind::Op(NumOp::Core(Op::Unit));
            node.inputs[0] = root.unwrap_or(node.inputs[0]);
        }
    }
    let g = Graph { nodes: built, output: remap[g.output], flat: Default::default() };
    Ok(g)
}
