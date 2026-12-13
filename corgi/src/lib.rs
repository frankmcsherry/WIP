//! corgi — a minimal columnar, **single-input** term-graph IR.
//!
//! Every semantic op is a unary `T0 -> T1`, evaluated row by row over columns —
//! the "1:1 map" taken literally. There is no `arity()`: a node's shape requirement
//! lives in its input's type, which the typer needs anyway.
//!
//! A leaf holds integers (`Int`) or floats (`Float`, an `f64`). An integer's storage is the
//! engine's choice — bytes for text, masks and tags, `i64` otherwise — and never its value.
//! Booleans use the idiom `0 = false, nonzero = true` (a mask is an integer leaf, stored as
//! bytes) — no `Bool` leaf.
//!
//! Structural nodes (the only arity != 1 nodes):
//!   * `Input` — arity 0, the stratum root (reads the parameter)
//!   * `Tuple` — arity N, the sole fan-in (collect edges into a product)
//!
//! A literal fills to its input length. Maps and folds run closed body graphs.
//! Graph evaluation and typing both run flat, using zero rows for typing.

#![forbid(unsafe_code)]

pub mod bytes;
pub(crate) mod demand;
pub(crate) mod engine;
pub mod explain;
pub mod flat;
pub(crate) mod frontend;
pub(crate) mod graph;
pub(crate) mod hash;
pub(crate) mod ops;
pub(crate) mod optimize;
pub(crate) mod shape;
pub(crate) mod value;

pub use demand::{analyze_demand, Demand, DemandAnalysis};
pub use frontend::{parse_ml, parse_ml_in, Program, Scope};
pub use graph::{eval_graph, node_shapes, shape_of, Builder, Graph, NodeRef, OpLike};

/// Corgi's own evaluator and typer, which [`eval_graph`] and [`shape_of`] no longer use: kept as
/// the reference the flat evaluator is checked against, until it is removed.
pub mod reference {
    pub use crate::graph::{reference_eval_graph as eval_graph, reference_shape_of as shape_of};
}
pub use hash::hash;
pub use ops::host::{HostKernel, HostOp};
pub use ops::{ArithOp, BinOp, BitOp, CmpOp, NumOp, Op, Pattern, Pred, Red, ShiftOp, TextOp};
pub use optimize::{cancel_isos, compile, Compiled, cse, dce, fuse_maps, immediates, narrow, optimize, peephole, Narrowed};
pub use shape::{shape_of_value, Shape};
pub use value::{show, Bounds, Leaf, f64_of_key, Scalar, Tags, Value};
