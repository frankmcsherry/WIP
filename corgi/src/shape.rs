//! Structural shapes turn the engine's shape panics into static errors.
//! Data has structure (Prod/Sum/List) over `Int` and `Float` leaves.
//! An integer has the same shape whether stored as a byte or an `i64`.
//! During checking, an opaque parameter can stand for any one shape.
//!
//! The evaluator checks each op on zero rows and propagates its output shape.
//! A `Sum` names all its lanes' shapes, so `Inject` carries the shapes of its other lanes.
//! Merge ops (`Unwrap`, `Select`, `Find`'s two lists) require equality, including parameter identity.
//! Lengths/strata are a separate pass.

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Shape {
    Int,   // a leaf of integers, at whatever storage holds them
    Float, // a leaf of floats (`f64`)
    Prod(Vec<Shape>),
    Sum(Vec<Shape>), // one shape per variant lane (a lane no row carries is an empty column of it)
    List(Box<Shape>),
    Unit, // the length-carrying unit (payload-free); `None` of `Option = Sum{Unit | T}`.
    /// A rigid parameter supplied by the caller of [`crate::shape_of`].
    /// Equal ids mean the same type throughout a check.
    /// Different ids must type independently, even if later given the same concrete shape.
    Opaque(usize),
}

impl Shape {
    /// Whether the shape contains no opaque parameters.
    pub fn is_concrete(&self) -> bool {
        match self {
            Shape::Opaque(_) => false,
            Shape::Prod(fields) | Shape::Sum(fields) => fields.iter().all(Shape::is_concrete),
            Shape::List(element) => element.is_concrete(),
            Shape::Int | Shape::Float | Shape::Unit => true,
        }
    }
}

/// the note on a shape error whose operand is a one-field tuple of what was wanted: the trap of
/// writing `(e)` for `e`, as parentheses build a tuple wherever they appear.
pub(crate) const ONE_FIELD: &str = " (a one-field tuple: parentheses build a tuple, so `(e)` is not `e`)";

impl std::fmt::Display for Shape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Shape::Opaque(i) => write!(f, "T{i}"),
            Shape::Int => write!(f, "Int"),
            Shape::Float => write!(f, "Float"),
            Shape::Prod(ts) => {
                let inner: Vec<String> = ts.iter().map(|t| t.to_string()).collect();
                write!(f, "({})", inner.join(", "))
            }
            Shape::Sum(ts) => {
                let inner: Vec<String> = ts.iter().map(|t| t.to_string()).collect();
                write!(f, "{{{}}}", inner.join(" | "))
            }
            Shape::List(t) => write!(f, "List<{t}>"),
            Shape::Unit => write!(f, "()"),
        }
    }
}
