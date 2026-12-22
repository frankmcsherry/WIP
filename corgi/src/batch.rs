//! Batch operations on working values. Every handle belongs to one heap.
//! Passing a handle by value transfers it, including on error.
use crate::flat::{
    col::{ColData, Lane},
    heap::{BoundsIn, Ends, NodeKind, TagsIn},
};
use crate::{Demand, Graph, Handle as V, Heap, NumOp, Shape};

/// Owned list boundaries, independent of the heap and the element handle.
pub struct Partition(Bounds);

enum Bounds {
    Stride(usize, usize),
    Ends(Vec<usize>),
}

impl Partition {
    /// Exclusive end of each row in the flattened elements.
    pub fn ends(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        let rows = match &self.0 {
            Bounds::Stride(_, n) => *n,
            Bounds::Ends(xs) => xs.len(),
        };
        (0..rows).map(|i| match &self.0 {
            Bounds::Stride(k, _) => (i + 1) * k,
            Bounds::Ends(xs) => xs[i],
        })
    }

    /// Gather indices repeating each parent once per element. None means identity.
    pub fn parents(&self) -> Option<Vec<usize>> {
        let total = match &self.0 {
            Bounds::Stride(1, _) | Bounds::Stride(_, 0) => return None,
            Bounds::Stride(k, n) => k * n,
            Bounds::Ends(xs) if xs.iter().copied().eq(1..=xs.len()) => return None,
            Bounds::Ends(xs) => xs.last().copied().unwrap_or(0),
        };
        let mut parents = Vec::with_capacity(total);
        for (row, end) in self.ends().enumerate() {
            parents.resize(end, row);
        }
        Some(parents)
    }
}

impl<'h> Heap<'h> {
    /// Stable structural order and run starts. Empty ends mean one segment.
    pub fn sort_segments(&mut self, v: &V, ends: &[i64]) -> (Vec<usize>, Vec<bool>) {
        let segments = if ends.is_empty() {
            Ends::Stride { k: self.rows(v), rows: 1 }
        } else {
            assert!(ends[0] >= 0 && ends.windows(2).all(|w| w[0] <= w[1]));
            assert_eq!(ends.last().copied(), Some(self.rows(v) as i64));
            Ends::wide(ends)
        };
        self.sort_rows(v, segments)
    }

    pub fn i64(&mut self, data: Vec<i64>) -> V { self.leaf(ColData::i64(data)) }
    pub fn u8(&mut self, data: Vec<u8>) -> V { self.leaf(ColData::u8(data)) }
    pub fn f64(&mut self, data: Vec<f64>) -> V { self.leaf(ColData::f64(data)) }
    /// Borrow integers where they are, reading none of them: the bounds are those the base and
    /// width allow, so what is computed from eight-byte offsets is stored at eight bytes. Use
    /// [`Self::i64`] for values that may be narrow. No element may pass `i64::MAX` (see
    /// [`IntLane`](crate::IntLane)); one that does gives wrong answers, and is
    /// checked for in debug builds only.
    pub fn borrow_ints(&mut self, data: crate::IntLane<'h>) -> V { self.leaf(Lane::Int(data.into())) }

    pub fn list_from_ends(&mut self, ends: Vec<usize>, elems: V) -> Result<V, String> {
        let n = self.rows(&elems);
        if ends.last().copied().unwrap_or(0) != n || n > i64::MAX as usize || !ends.is_sorted() {
            self.release(elems);
            return Err("list ends must partition the elements".into());
        }
        Ok(self.list_with(ends, elems))
    }

    pub fn list_stride(&mut self, k: usize, rows: usize, elems: V) -> Result<V, String> {
        let n = self.rows(&elems);
        if k.checked_mul(rows) != Some(n) || k.max(n).max(rows) > i64::MAX as usize {
            self.release(elems);
            return Err("list stride must partition the elements".into());
        }
        Ok(self.list(BoundsIn::Stride { k, rows }, elems))
    }

    /// Each lane supplies its rows in occurrence order.
    pub fn sum_from_tags(&mut self, tags: Vec<usize>, lanes: Vec<V>) -> Result<V, String> {
        let rows = tags.len();
        let mut counts = vec![0; lanes.len()];
        let valid = (1..=256).contains(&lanes.len())
            && tags.iter().all(|&t| {
                if t >= lanes.len() {
                    return false;
                }
                counts[t] += 1;
                true
            })
            && lanes.iter().zip(&counts).all(|(v, &n)| self.rows(v) == n);
        if !valid {
            for v in lanes {
                self.release(v);
            }
            return Err("sum needs 1 to 256 lanes covered exactly by the tags".into());
        }
        let tags = if let Some(tag) = counts.iter().position(|&n| n == rows) {
            TagsIn::Const { tag, rows }
        } else {
            counts.fill(0);
            let offs = tags
                .iter()
                .map(|&t| {
                    counts[t] += 1;
                    (counts[t] - 1) as i64
                })
                .collect();
            TagsIn::Column { tags: tags.into_iter().map(|t| t as u8).collect(), offs }
        };
        Ok(self.sum(tags, lanes))
    }

    /// An empty data column. Resolve opaque parameters before constructing data.
    pub fn empty_for(&mut self, shape: &Shape) -> V {
        assert!(shape.is_concrete(), "data requires a concrete shape, got {shape}");
        self.empty(shape)
    }
    pub fn logical_shape(&self, v: &V) -> Shape { self.shape(v) }

    pub fn default_row(&mut self, shape: &Shape) -> V {
        let empty = self.empty_for(shape);
        let row = self.gather_copy(&[&empty], &[0], &[usize::MAX]);
        self.release(empty);
        row
    }

    pub fn split_list(&mut self, v: V) -> (Partition, V) {
        self.flat(&v);
        let ends = self.ends(v.id());
        let part = match ends.width() {
            Some(k) => Bounds::Stride(k, self.rows(&v)),
            None => Bounds::Ends(ends.to_vec()),
        };
        (Partition(part), self.elems(v))
    }

    /// Consume the input by running the graph. Discard the heap
    /// on a shape error, as the evaluator can leave an unfinished frame.
    pub fn eval(&mut self, g: &Graph<NumOp>, v: V) -> Result<V, String> {
        crate::flat::eval::Eval::default().try_run(self, g, v).map_err(|e| e.0)
    }

    pub fn project(&mut self, need: &Demand, v: V) -> Result<V, String> {
        if !matches!(need, Demand::All | Demand::None) {
            if let Err(e) = need.projected_shape(&self.logical_shape(&v)) {
                self.release(v);
                return Err(e);
            }
        }
        Ok(self.project_checked(need, v))
    }

    fn project_checked(&mut self, need: &Demand, v: V) -> V {
        let rows = self.rows(&v);
        let out = match need {
            Demand::All => return v,
            Demand::None => self.unit(rows),
            Demand::Prod(needs) => {
                let mut kept = Vec::new();
                for (i, d) in needs.iter().enumerate() {
                    if *d != Demand::None {
                        let field = self.field_of(&v, i);
                        kept.push(self.project_checked(d, field));
                    }
                }
                if kept.is_empty() {
                    self.unit(rows)
                } else {
                    self.prod(kept)
                }
            }
            Demand::List(d) => {
                let id = self.elems_of(v.id());
                let elems = self.handle(id);
                let kept = self.project_checked(d, elems);
                self.list_like(v.id(), kept)
            }
            Demand::Sum(needs) => {
                self.flat(&v);
                let NodeKind::Sum { start, .. } = self.hdrs[v.id()].kind else { unreachable!() };
                let mut lanes = Vec::new();
                for (i, d) in needs.iter().enumerate() {
                    let lane = self.handle(self.kids[start + i]);
                    lanes.push(self.project_checked(d, lane));
                }
                self.sum_like(v.id(), lanes)
            }
        };
        self.release(v);
        out
    }
}

#[test]
fn partition_parents() {
    for bounds in [Bounds::Stride(1, 3), Bounds::Ends(vec![1, 2, 3]), Bounds::Stride(4, 0), Bounds::Ends(vec![])] {
        assert_eq!(Partition(bounds).parents(), None);
    }
    for bounds in [Bounds::Stride(0, 2), Bounds::Ends(vec![0, 0])] {
        assert_eq!(Partition(bounds).parents(), Some(vec![]));
    }
    assert_eq!(Partition(Bounds::Ends(vec![0, 2, 2, 3])).parents(), Some(vec![1, 1, 3]));
    let mut h = Heap::new();
    let elems = h.unit(4);
    let list = h.list_stride(2, 2, elems).unwrap();
    let (part, elems) = h.split_list(list);
    h.release(elems);
    assert!(matches!(part.0, Bounds::Stride(2, 2)));
    assert_eq!(part.parents(), Some(vec![0, 0, 1, 1]));
}
