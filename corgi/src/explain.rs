//! A graph as text, for reading what a program lowers to: one node per line, each body indented
//! under the op that carries it.

use crate::graph::{Graph, NodeKind};
use crate::ops::{NumOp, Op};
use std::fmt::Write;

/// the graph, one node per line (`%i = op %inputs`), bodies indented under their op.
pub fn explain(g: &Graph<NumOp>) -> String {
    let mut s = String::new();
    write_graph(&mut s, g, 0);
    s
}

fn write_graph(s: &mut String, g: &Graph<NumOp>, depth: usize) {
    let pad = "  ".repeat(depth);
    for (i, node) in g.nodes.iter().enumerate() {
        let ins: Vec<String> = node.inputs.iter().map(|j| format!("%{j}")).collect();
        let ins = ins.join(" ");
        let out = if i == g.output { "   <- out" } else { "" };
        let _ = match &node.kind {
            NodeKind::Input => writeln!(s, "{pad}%{i} = input{out}"),
            NodeKind::Tuple => writeln!(s, "{pad}%{i} = ({ins}){out}"),
            NodeKind::Op(op) => writeln!(s, "{pad}%{i} = {} {ins}{out}", op_name(op)),
        };
        if let NodeKind::Op(op) = &node.kind {
            if let NumOp::Core(Op::MapSum(arms)) = op {
                for (t, body) in arms {
                    let _ = writeln!(s, "{pad}  arm {t}:");
                    write_graph(s, body, depth + 2);
                }
            } else {
                use crate::graph::OpLike;
                for body in op.children() {
                    write_graph(s, body, depth + 1);
                }
            }
        }
    }
}

/// a short name for an op: its variant and parameters, without the bodies it carries.
pub(crate) fn op_name(op: &NumOp) -> String {
    match op {
        NumOp::Core(c) => match c {
            Op::MapList(_) => "map".into(),
            Op::Fold(_) => "fold".into(),
            Op::FoldScan(_) => "foldscan".into(),
            Op::MapSum(arms) => {
                let tags: Vec<String> = arms.iter().map(|(t, _)| t.to_string()).collect();
                format!("match[{}]", tags.join(","))
            }
            Op::Lit(v) => {
                let mut s = format!("{:?}", v.root().constant());
                if s.len() > 40 { s.truncate(40); s.push('…'); }
                format!("lit {s}")
            }
            Op::Inject(t, lanes) => format!("Inject({t} of {})", lanes.len()),
            other => format!("{other:?}"),
        },
        NumOp::Cmp(c) => format!("{c:?}"),
        NumOp::Arith(a) => format!("{a:?}"),
        NumOp::Text(t) => format!("{t:?}"),
        NumOp::Host(h) => format!("{h:?}"),
    }
}
