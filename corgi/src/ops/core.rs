//! The operator vocabulary. Every *semantic* op is a unary `T0 -> T1` evaluated by
//! flat; the input's type carries the shape requirement (no `arity()`). The two
//! structural nodes (`Input`, `Tuple`) are handled by the evaluator, not here.

use crate::graph::{Graph, OpLike};
use crate::shape::{Shape, ONE_FIELD};
use crate::value::Value;

/// a shape with holes: what a tuple pattern takes apart, and what an ascription `: S` checks. A
/// pattern of n fields wants a product of exactly n fields (the unit, for none), each matching its
/// own pattern; `Int`, `Float`, `List`, `Sum` and `Ref` want what the shapes of those names are, at
/// every level; `_` (a name, in a tuple pattern) takes anything.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Pattern {
    Any,
    Tuple(Vec<Pattern>),
    Int,
    Float,
    List(Box<Pattern>),
    Sum(Vec<Pattern>),
    Ref(Box<Pattern>),
}

impl Pattern {
    /// Check the pattern against a shape read from the flat arena's headers. Flat has no references,
    /// so a reference pattern checks what it refers to.
    pub(crate) fn check_sh(&self, s: crate::flat::heap::Sh<'_>) -> Result<(), String> {
        self.mismatch_sh(s).map_or(Ok(()), |(part, got)| {
            let at = if std::ptr::eq(part, self) { String::new() } else { format!("in the pattern {self}, ") };
            let note = if got.arity() == Some(1) && part.mismatch_sh(got.field(0)).is_none() { ONE_FIELD } else { "" };
            Err(format!("{at}the pattern {part} wants {}, not {got}{note}", part.wants()))
        })
    }

    fn mismatch_sh<'h>(&self, s: crate::flat::heap::Sh<'h>) -> Option<(&Pattern, crate::flat::heap::Sh<'h>)> {
        let fits = match self {
            Pattern::Any => return None,
            Pattern::Ref(p) => return p.mismatch_sh(s),
            Pattern::Tuple(ps) if s.arity() == Some(ps.len()) => return ps.iter().enumerate().find_map(|(i, p)| p.mismatch_sh(s.field(i))),
            Pattern::Sum(ps) if s.lanes() == Some(ps.len()) => return ps.iter().enumerate().find_map(|(i, p)| p.mismatch_sh(s.lane(i))),
            Pattern::List(p) => match s.elem() { Some(e) => return p.mismatch_sh(e), None => false },
            Pattern::Int => s.is_int(),
            Pattern::Float => s.leaf().is_some_and(|k| !k.is_int()),
            _ => false,
        };
        (!fits).then_some((self, s))
    }

    /// what the pattern wants, in words.
    fn wants(&self) -> String {
        match self {
            Pattern::Tuple(ps) if ps.is_empty() => "the unit".into(),
            Pattern::Tuple(ps) if ps.len() == 1 => "a product of 1 field".into(),
            Pattern::Tuple(ps) => format!("a product of {} fields", ps.len()),
            Pattern::Sum(ps) => format!("a sum of {} lanes", ps.len()),
            Pattern::Int => "an Int".into(),
            Pattern::Float => "a Float".into(),
            Pattern::List(_) => "a list".into(),
            Pattern::Ref(_) => "a reference".into(),
            Pattern::Any => "anything".into(),
        }
    }

    /// what both patterns want, or `None` where they want different things: a hole takes the
    /// other side, and the rest must agree at every level.
    pub(crate) fn meet(&self, other: &Pattern) -> Option<Pattern> {
        let all = |a: &[Pattern], b: &[Pattern]| -> Option<Vec<Pattern>> {
            (a.len() == b.len()).then(|| a.iter().zip(b).map(|(x, y)| x.meet(y)).collect()).flatten()
        };
        Some(match (self, other) {
            (Pattern::Any, p) | (p, Pattern::Any) => p.clone(),
            (Pattern::Tuple(a), Pattern::Tuple(b)) => Pattern::Tuple(all(a, b)?),
            (Pattern::Sum(a), Pattern::Sum(b)) => Pattern::Sum(all(a, b)?),
            (Pattern::List(a), Pattern::List(b)) => Pattern::List(Box::new(a.meet(b)?)),
            (Pattern::Ref(a), Pattern::Ref(b)) => Pattern::Ref(Box::new(a.meet(b)?)),
            (Pattern::Int, Pattern::Int) => Pattern::Int,
            (Pattern::Float, Pattern::Float) => Pattern::Float,
            _ => return None,
        })
    }

    /// the shape this pattern names, if it has no holes.
    pub fn whole(&self) -> Option<Shape> {
        Some(match self {
            Pattern::Any => return None,
            Pattern::Tuple(ps) if ps.is_empty() => Shape::Unit,
            Pattern::Tuple(ps) => Shape::Prod(ps.iter().map(Pattern::whole).collect::<Option<_>>()?),
            Pattern::Sum(ps) => Shape::Sum(ps.iter().map(Pattern::whole).collect::<Option<_>>()?),
            Pattern::Int => Shape::Int,
            Pattern::Float => Shape::Float,
            Pattern::List(p) => Shape::List(Box::new(p.whole()?)),
            Pattern::Ref(p) => Shape::Ref(Box::new(p.whole()?)),
        })
    }
}

/// the pattern a shape is: the one wanting exactly that shape.
impl From<&Shape> for Pattern {
    fn from(s: &Shape) -> Pattern {
        match s {
            Shape::Int => Pattern::Int,
            Shape::Float => Pattern::Float,
            Shape::Unit => Pattern::Tuple(Vec::new()),
            Shape::Prod(ss) => Pattern::Tuple(ss.iter().map(Pattern::from).collect()),
            Shape::Sum(ss) => Pattern::Sum(ss.iter().map(Pattern::from).collect()),
            Shape::List(s) => Pattern::List(Box::new(Pattern::from(&**s))),
            Shape::Ref(s) => Pattern::Ref(Box::new(Pattern::from(&**s))),
        }
    }
}

impl std::fmt::Debug for Pattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// a pattern as it is written: `(int, _)`, `List(float)`. A sum, which the surface names by its
/// enum, shows its lanes as a shape does, `{int | ()}`.
impl std::fmt::Display for Pattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let list = |f: &mut std::fmt::Formatter<'_>, ps: &[Pattern], sep: &str| -> std::fmt::Result {
            for (i, p) in ps.iter().enumerate() {
                if i > 0 {
                    write!(f, "{sep}")?;
                }
                write!(f, "{p}")?;
            }
            Ok(())
        };
        match self {
            Pattern::Any => write!(f, "_"),
            Pattern::Int => write!(f, "int"),
            Pattern::Float => write!(f, "float"),
            Pattern::List(p) => write!(f, "List({p})"),
            Pattern::Ref(p) => write!(f, "Ref({p})"),
            Pattern::Tuple(ps) => {
                write!(f, "(")?;
                list(f, ps, ", ")?;
                write!(f, ")")
            }
            Pattern::Sum(ps) => {
                write!(f, "{{")?;
                list(f, ps, " | ")?;
                write!(f, "}}")
            }
        }
    }
}

/// the core op vocabulary: structure only — comparison/order is the `cmp` bucket (`ops::cmp`) and
/// arithmetic the `numeric` layer. Generic over `L`, the layer used for body sub-graphs, so a higher layer's
/// `map` bodies can use the higher vocabulary. `Op<L>` is not itself `OpLike` — the layer enum is (e.g.
/// `NumOp`), delegating to these inherent methods.
///
/// Organized as the KERNEL MATRIX — (intro / elim / map / capture) × (Prod / Sum / List) — plus
/// two further tiers: the structural isos (re-slicings the columnar layout stores for free) and
/// the fused forms / producers (each reducible to the kernel where the isos allow — the `law`
/// corpus programs witness it — but kept for the execution strategy the expansion would lose).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Op<L> {
    // ---- the kernel matrix ------------------------------------------------------------------
    // PROD — intro is the graph-structural `Tuple`. Products are transparent (fixed arity, no
    // witness column), so map is projection+rebuild and capture is `tuple` itself: no ops needed.
    Field(usize),   // elim:  (.., X_i, ..) -> X_i
    Pattern(Pattern), // check: X -> X, where X has the pattern's shape (see `Pattern`): what a
                    //        tuple pattern takes apart, checked whole where it takes it apart, and what
                    //        an ascription `: S` says. The pattern's names read through it.
    // SUM — witness: the tag column.
    Branch(usize),  // intro: (X, Int-tags) -> Sum{X × n}  data-driven demux: row i -> variant
                    //        tags[i]. (The boolean split is the idiom `Branch(2)` on a 0/1 mask.)
                    //        Total: a tag of n-1 or more goes to the last lane, so on a mask any
                    //        nonzero tag is "true", as `filter` reads masks.
    Inject(usize, Vec<Option<Shape>>), // intro: X -> Sum{..} — the constant-tag Branch: the input
                    //        fills lane `tag`, and the other lanes are empty columns of their declared
                    //        shapes. Lane `tag` may be undeclared (`None`): its shape is then X's, as
                    //        `Branch`'s lanes take theirs from the input; declared, it must be X.
    Unwrap,         // elim:  homogeneous Sum -> payload
    MapSum(Vec<(usize, Graph<L>)>), // map: closed bodies on chosen variants; unlisted variants
                    // pass through. The Vec breaks the type recursion, so no Box. A variadic
                    // match — disjoint indices keep the arms independent (the optimizer relies
                    // on this; `eval` rejects duplicates).
    CapSum,         // capture: (X, Sum{A | B | ..}) -> Sum{(X,A) | (X,B) | ..} — distribute a
                    // context into each lane; lets a `match` arm see an outer
                    // value (closure capture, made explicit).
    // LIST — witness: the bounds column.
    Enlist,         // intro: X -> List<X>  each element its own length-1 list (list-monad unit)
    MapList(Box<Graph<L>>), // map: closed body on a list's values (in the *layer* L)
    Fold(Box<Graph<L>>), // elim: (B, List<A>) -> B  seeded left fold of a binary body (B,A)->B along
                    // each row's list. The accumulator-carrying list eliminator (Head is the 0-step
                    // case; the named monoid reductions like ReduceSum are the SIMD fast paths). Body
                    // runs once per ROUND, vectorized across rows: round t folds in every row's t-th
                    // element in lockstep, so #invocations = the longest row, not the element count.
    FoldScan(Box<Graph<L>>), // (T, List<A>) -> (T, List<R>)  the mapAccumL / Mealy-machine fold: a body
                    // (T,A)->(T,R) threads a STATE T and emits an output R per element; returns the final
                    // state AND the output stream. The unifying scan kernel: `scan` is sugar for this
                    // (body `(a,x)->b` becomes `(a,x)->(b,b)`, take field 1). Expresses stateful maps a
                    // plain scan can't (running deltas, indexing, RLE). `Fold` is kept separate — the
                    // R=Unit specialization, ~1.6x cheaper than FoldScan (no output pair, no output stitching).
    CapList,        // capture: (X, List<Y>) -> List<(X,Y)> — pair a context with every element
                    // Flat can route each element to its context row.
    Ref,            // T -> T   flat already routes rows through their source
    Clone,          // T -> T   materialize routed rows

    // ---- structural operations: reshape nestings the layout already stores; linear bounds work
    // at most, no per-element compute. Isos: List⊗Prod (Transpose/Zip), List⊗Sum (Unweave/Weave).
    // Flatten joins two list layers, forgetting the inner partition.
    Transpose,      // List<(X,Y,..)> -> (List<X>, List<Y>, ..)
    Zip,            // (List<X>, List<Y>, ..) -> List<(X,Y,..)>  Transpose's inverse. With agreeing
                    // bounds a pure rewrap — no data moves. Total but lossy: a row whose columns
                    // differ in length keeps the shortest (only then is data copied). The word
                    // `try_zip` puts such a row in a lane of its own instead.
    Flatten,        // List<List<X>> -> List<X>: keep the items under new outer bounds
    Unweave,        // List<Sum{A|B|..}> -> (tags:List<U8>, List<A>, List<B>, ..)  destructure a
                    // sum column: the tag list plus each lane re-sliced per outer row. Lanes are
                    // already stored packed in row order, so only bounds are computed.
    Weave,          // (tags:List<U8>, List<A>, List<B>, ..) -> List<Sum{A|B|..}>  Unweave's
                    // inverse: interleave the lanes per the tags. Per-row tag counts must match
                    // each lane's row length (asserted); the lanes' flat storage is the Sum's.

    // ---- fused forms & producers -------------------------------------------------------------
    Lit(Value),     // a constant element, filled to the input's length (anchored)
    Hash,           // X -> Int   content hash of each row (all 64 bits, read as an i64):
                    //        structural, by value, one pass; equal within a build, not across versions
                    // (the boundary id function — see flat's `Heap::hash_rows`). TOTAL over any shape.
    Filter,         // List<(Int-mask, X)> -> List<X>  keep the elements whose mask is nonzero, in one
                    // pass. Total by construction: a list of pairs can't disagree in length. (The
                    // kernel expansion is map(branch); unweave; field — see the law.)
    // point access — fetch haystack elements by position. `Gather` is the one fetch kernel: per row,
    // positions of any shape into that row's haystack, each integer leaf replaced by the element it
    // names. `get` is `Gather` on one position per row, `head` is `get 0`, and `slices` is the word
    // `map(range); gather` (see `frontend::ml`).
    Gather,         // (idx:P, haystack:List<T>) -> P[T]  P any shape whose leaves are integers (one
                    // position, a list of them, nested lists, products, sums), each a position in its
                    // top-level row; the result has P's structure with every leaf replaced by its
                    // element. Chains compose in-language wherever the outer positions are in
                    // range — gather(gather(v,i),j) = gather(v, gather(i,j)), so index math stays
                    // index math. (Out of range, the composed index reads 0, a real position.)
                    // Total but lossy: a position outside its row reads the ZERO of the element's
                    // shape (zero bits, the empty list, a sum's lane 0). The words `try_get` and
                    // `try_gather` put such a row in a lane of its own instead.
    GatherRange,    // ((lo:Int, hi:Int), haystack:List<T>) -> List<T>; fused Range then Gather
    Range,          // (lo:Int, hi:Int) -> List<Int>  per row [lo, hi), empty when lo >= hi: `iota` with
                    // a start. Total.
    Iota,           // Int -> List<Int>  per row [0,1,…,n-1] (empty for n <= 0) — a List-introducer / data generator
    Unit,           // X -> Unit  forget the payload, keep the length — how a column becomes the `None`
                    // lane of `Option = Sum{Unit | T}` (e.g. `branch 2 map_variant 1 (x -> x unit)`).
    Select,         // (mask:Int, then:T, else:T) -> T  branchless per-row blend (the SIMD bitselect):
                    // row i takes `then` if mask[i] != 0 else `else`. The dual of `Branch(2)`+`Weave` —
                    // Branch avoids computing the unused side, Select avoids the partition; cheap bodies
                    // favour Select. Shape-generic: it IS `gather_lanes([else, then], mask, identity)`.

    // the List monoid + measure (both 1:1 on the SEQ — cardinality stays inside the list).
    Append,         // (List<X>, List<X>, ..) -> List<X>  row-wise concat: row i = a[i] ++ b[i] ++ .. (the
                    // ⊕ of the list monoid, [] its unit), over one or more lists. Same-shape elements,
                    // as in Zip.
    Len,            // List<X> -> Int                  each row's element count, read straight off the
                    // bounds (O(1) — the count the structure already holds, not a fold over the row).
    Cut,            // List<(Int-mask, X)> -> List<List<X>>  cut each row into pieces: a piece starts
                    // at each marked element and at the row's first. Only bounds are written; the
                    // values don't move. With `adjacent`'s marks, the pieces are runs of equal elements.
    Chunk(usize),   // List<X> -> List<List<X>>        partition each row into fixed `k`-wide sub-rows
                    // (the uniform inverse of Flatten): a pure re-partition — values don't move, the
                    // new inner list is a `Stride(k)`. The surface PRODUCER of wide strides, so a
                    // chunked record stream feeds the stride fast paths. Total but lossy: a row that
                    // doesn't divide by `k` drops its remainder (and only then are values copied).
                    // The word `try_chunk` puts such a row in a lane of its own instead.
}

impl<L: OpLike> Op<L> {
    pub(crate) fn children(&self) -> Vec<&Graph<L>> {
        match self {
            Op::MapList(b) => vec![b],
            Op::Fold(b) | Op::FoldScan(b) => vec![b],
            Op::MapSum(arms) => arms.iter().map(|(_, b)| b).collect(),
            _ => Vec::new(),
        }
    }
}
