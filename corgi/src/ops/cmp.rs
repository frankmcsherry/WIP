//! The comparison/order op bucket. The leaf compare `Rel` (two columns → mask; `RelImm` when one side
//! is a constant) — plus the list ops `SortBy` (the sort's own output; `sort`, `dedup` and `group`
//! are words over it), SortLimit, Adjacent and Find. Flat implements structural ordering
//! in its order kernels, comparing integer leaves by value across storage widths.

use crate::value::{Prim, Scalar};

/// A relational predicate for [`CmpOp::Rel`], read from the sign of a three-way comparison.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Pred {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Pred {
    /// Does the sign of the comparison satisfy this predicate?
    pub fn test(self, sign: i8) -> bool {
        match self {
            Pred::Eq => sign == 0,
            Pred::Ne => sign != 0,
            Pred::Lt => sign < 0,
            Pred::Le => sign <= 0,
            Pred::Gt => sign > 0,
            Pred::Ge => sign >= 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CmpOp {
    Rel(Pred), // (X, X) -> Int mask   compare row by row in structural order: leaves lane-wise by
               // value, lists/products/sums as `sort` orders them. The mask is 0/1, held as bytes.
    RelImm(Pred, Scalar), // X -> Int mask   `x pred c`, `c` a constant of x's kind
    ListImm(bool, Prim), // List<X> -> Int mask   `xs eq c` (false) or `xs ne c` (true), c a list of leaves
               // of xs's kind (a string literal, say): each row's length against c's, and only the
               // rows whose length agrees read their elements, against c's
    Min,       // (X, X) -> X   lane-wise minimum, by value
    Max,       // (X, X) -> X   lane-wise maximum
    MinImm(Scalar), // X -> X   lane-wise min with a constant, in place
    MaxImm(Scalar), // X -> X   lane-wise max with a constant
    SortBy,    // List<(K,V)> -> List<(K,V,Int)>   stable order by K alone, V carried along (a Unit
               // V carries nothing), and each element's run of equal keys (numbered densely)
    SortLimit(usize), // List<X> -> List<X>   the first k of each row in structural order (`sort`,
               // then take k), sorting only what can reach the first k: see `sort_limit`
    Adjacent,  // List<X> -> List<Int>   1 where an element differs from the one before it in its
               // row, and at each row's first element: where runs of equal elements start
    Find,      // (needle:List<X>, haystack:List<X>) -> List<(lo,hi)>  equal_range / needle elem
}
