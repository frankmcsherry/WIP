//! corgi — a minimal columnar, **single-input** term-graph IR.
//!
//! Every semantic op is a unary `T0 -> T1`, evaluated row by row over columns —
//! the "1:1 map" taken literally. There is no `arity()`: a node's shape requirement
//! lives in its input's type, which the typer needs anyway.
//!
//! A leaf holds integers (`Int`) or floats (`Float`, an `f64`). An integer's storage is the
//! engine's choice — a base and offsets of the narrowest width that holds the values — and
//! never its value.
//! Booleans use the idiom `0 = false, nonzero = true` (a mask is an integer leaf, stored as
//! bytes) — no `Bool` leaf.
//!
//! Structural nodes (the only arity != 1 nodes):
//!   * `Input` — arity 0, the stratum root (reads the parameter)
//!   * `Tuple` — arity N, the sole fan-in (collect edges into a product)
//!
//! A literal fills to its input length. Maps and folds run closed body graphs.
//! Graph evaluation and typing both run flat, using zero rows for typing.

//!
//! A [`Handle`] belongs to the [`Heap`] that produced it. Passing it by value
//! transfers ownership. Consume or release each returned handle in that heap.
//! [`write()`] publishes a frame. [`ValidatedValue`] and [`Field`] lend it back
//! to a heap without copying native columns.

#![forbid(unsafe_code)]

pub(crate) mod demand;
pub mod explain;
pub(crate) mod flat;
pub(crate) mod rest;
pub(crate) mod frontend;
pub(crate) mod graph;
pub(crate) mod ops;
pub(crate) mod optimize;
pub(crate) mod shape;

pub use demand::{analyze_demand, Demand, DemandAnalysis};
pub use frontend::{parse_ml, parse_ml_in, Program, Scope};
pub use graph::{eval_graph, node_shapes, shape_of, Builder, Graph, NodeRef, OpLike};

pub use ops::host::{HostKernel, HostOp};
pub use ops::{ArithOp, BinOp, BitOp, CmpOp, NumOp, Op, Pattern, Pred, Red, ShiftOp, TextOp};
pub use optimize::{cancel_isos, compile, Compiled, cse, dce, fuse_maps, immediates, narrow, optimize, peephole, Narrowed};
pub use shape::Shape;
pub use ops::Scalar;
pub use rest::show;

/// A run in a survey of two sorted values (see [`Heap::survey`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
    /// Rows `lo .. hi` of the first side, all below the second side's next row.
    A(usize, usize),
    /// Rows `lo .. hi` of the second side, all below the first side's next row.
    B(usize, usize),
    /// Rows of both sides, all equal.
    Both(usize, usize, usize, usize),
}

mod batch;
pub use batch::Partition;
pub use flat::col::{IntLane, IntReader, OffsRef, Offset};
pub use flat::heap::{Heap, V as Handle, Lens};
pub use rest::{Field, Limits, ValidatedValue, Root, build, publish, write};

#[cfg(test)]
extern crate self as corgi;
#[cfg(test)]
#[path = "../support/columns.rs"]
pub mod columns;
