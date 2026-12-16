//! Op vocabularies. `core` is the structural + comparison core (`Op<L>`, generic over
//! its body layer); `numeric` is the first layer above it (`NumOp`, embedding
//! `core::Op` plus arithmetic). Future buckets/layers (cmp, swizzle, …) live here too.

pub(crate) mod cmp;
pub(crate) mod core;
pub(crate) mod host;
pub(crate) mod numeric;
pub(crate) mod text;

pub use self::cmp::{CmpOp, Pred};
pub use self::core::{Op, Pattern};
pub use self::numeric::{ArithOp, BinOp, BitOp, NumOp, Red, ShiftOp};
pub use self::text::TextOp;

/// a one-row constant an immediate op carries: an integer, or a float as its total-order key
/// (a key, not an `f64`, so that ops holding it are `Eq` and `Hash`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scalar {
    Int(i64),
    Float(u64),
}

impl Scalar {
    /// Preserve the complete float representation, including signed zero and NaN payloads.
    pub fn float(x: f64) -> Self { Self::Float(crate::flat::col::key(x)) }

    pub fn as_float(self) -> Option<f64> {
        match self {
            Self::Float(k) => Some(crate::flat::col::f64_of_key(k)),
            Self::Int(_) => None,
        }
    }
}
