//! Family 6: kernels that run a program body, given as a closure. `map` runs it once on a list's
//! whole element column, a `match` once per lane of a sum, and `fold` and `foldscan` once per
//! round: the round engine, [`Heap::fold_core`].

use crate::col::ColData;
use crate::heap::{Bounds, BoundsIn, Heap, NodeKind, Tags, TagsIn, V};

impl<'a> Heap<'a> {
    /// A list with `f` applied to its elements, consuming the list. `f` runs once, on the whole
    /// element column. A unique list is rewritten in place (its bounds stay where they are); a
    /// shared one gets a new header, with its row ends copied.
    pub fn map_elems(&mut self, v: V, f: impl FnOnce(&mut Self, V) -> V) -> V {
        self.flat(&v);
        let NodeKind::List { bounds, elems } = self.hdrs[v.0].kind else { panic!("map_elems of a non-list") };
        let rows = self.hdrs[v.0].rows;
        if self.hdrs[v.0].refs == 1 {
            // The list's slot hands its count to the elements' handle, and takes the result's.
            let out = f(self, V(elems));
            self.hdrs[v.0].kind = NodeKind::List { bounds, elems: out.0 };
            return v;
        }
        let bounds = match bounds {
            Bounds::Stride { k } => BoundsIn::Stride { k, rows },
            Bounds::Ends { col } => BoundsIn::Ends(ColData::i64(self.col(col).i64s().to_vec()).into()),
        };
        let e = self.handle(elems);
        let out = f(self, e);
        let w = self.list(bounds, out);
        self.release(v);
        w
    }

    /// A sum with `f` applied to the lanes in `arms` (lane `arms[i]` gets `f(i, lane)`); the
    /// tags and the other lanes are kept. A sum held alone is rewritten in place.
    pub fn map_lanes(&mut self, x: V, arms: &[usize], mut f: impl FnMut(&mut Self, usize, V) -> V) -> V {
        self.flat(&x);
        let NodeKind::Sum { tags, start, n } = self.hdrs[x.0].kind else { panic!("match on a non-sum") };
        let rows = self.hdrs[x.0].rows;
        if self.hdrs[x.0].refs == 1 {
            for (i, &k) in arms.iter().enumerate() {
                // The sum's slot hands its count to the lane's handle, and takes the result's.
                let out = f(self, i, V(self.kids[start + k]));
                self.kids[start + k] = out.0;
            }
            return x;
        }
        let tags_in = match tags {
            Tags::Const { tag } => TagsIn::Const { tag, rows },
            Tags::Column { tags, offs } => TagsIn::Column {
                tags: self.col(tags).get::<u8>().to_vec(),
                offs: self.col(offs).i64s().to_vec(),
            },
        };
        let mut lanes = Vec::with_capacity(n);
        for l in 0..n {
            let h = self.handle(self.kids[start + l]);
            lanes.push(match arms.iter().position(|&k| k == l) { Some(i) => f(self, i, h), None => h });
        }
        self.release(x);
        self.sum(tags_in, lanes)
    }

    // ---- the round engine ----------------------------------------------------------------------

    /// A left fold of each list row, vectorized across rows as corgi's `Fold` is: round `t` runs
    /// `body` once on `(state, element t)` for every row that has an element `t`. Rows run longest
    /// first, so the running rows are always a prefix; the rows that finish after a round are cut
    /// from its end. `seed` gives each row's starting state; a row with no elements keeps it.
    pub fn fold_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> V) -> V {
        self.fold_core(seed, list, false, body).0
    }

    /// The fold that also emits: the body maps `(state, element)` to `(state, output)`, and the
    /// result is each row's final state and the list of its outputs (corgi's `FoldScan`).
    pub fn fold_scan_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> V) -> V {
        let (state, outs) = self.fold_core(seed, list, true, body);
        let outs = outs.expect("a scan emits its outputs");
        self.prod([state, outs])
    }

    pub(crate) fn fold_core(&mut self, seed: V, list: V, emit: bool, mut body: impl FnMut(&mut Self, V) -> V) -> (V, Option<V>) {
        self.flat(&list);
        let NodeKind::List { bounds, elems } = self.hdrs[list.0].kind else { panic!("fold of a non-list") };
        let rows = self.hdrs[list.0].rows;
        let (mut starts, mut lens) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
        match bounds {
            Bounds::Stride { k } => for r in 0..rows { starts.push(r * k); lens.push(k); },
            Bounds::Ends { col } => {
                let mut lo = 0;
                for &e in self.col(col).i64s() { starts.push(lo); lens.push(e as usize - lo); lo = e as usize; }
            }
        }
        // Rank: longest first, ties in row order.
        let in_order = lens.windows(2).all(|w| w[0] >= w[1]);
        let order: Vec<usize> = if in_order { (0..rows).collect() } else {
            let mut o: Vec<usize> = (0..rows).collect();
            o.sort_by_key(|&r| std::cmp::Reverse(lens[r]));
            o
        };
        let lens: Vec<usize> = order.iter().map(|&r| lens[r]).collect();
        let mut running = lens.partition_point(|&l| l > 0);
        let list_ends: Vec<usize> = { let mut a = 0; lens_in_row_order(&order, &lens, rows).into_iter().map(|l| { a += l; a }).collect() };
        // No row has an element: every row keeps its seed. A scan's outputs are empty lists, of
        // the shape the body gives on zero rows.
        if running == 0 {
            let outs = emit.then(|| {
                let s0 = self.gather_copy(&[&seed], &[], &[]);
                let e0 = { let e = self.handle(elems); let g = self.gather_copy(&[&e], &[], &[]); self.release(e); g };
                let p = self.prod([s0, e0]);
                let out = body(self, p);
                let (s, r) = self.unpair(out);
                self.release(s);
                self.list_with(list_ends.clone(), r)
            });
            self.release(list);
            return (seed, outs);
        }
        let mut next: Vec<usize> = order[..running].iter().map(|&r| starts[r]).collect();
        let zeros = vec![0usize; running];
        let elems = self.handle(elems);
        // The running rows' states, by rank. The seed is kept if some row never runs.
        let all_run = in_order && running == rows;
        let (mut state, seed) = if all_run { (Some(seed), None) } else {
            let s = self.gather_copy(&[&seed], &zeros, &order[..running]);
            (Some(s), Some(seed))
        };
        let mut done: Vec<(usize, V)> = Vec::new();
        let mut chunks: Vec<V> = Vec::new();
        let mut t = 0;
        while running > 0 {
            let x = self.gather(&[&elems], &zeros[..running], &next);
            let pair = self.prod([state.take().expect("a running state"), x]);
            let mut after = body(self, pair);
            if emit {
                let (s, r) = self.unpair(after);
                chunks.push(r);
                after = s;
            }
            let alive = lens[..running].partition_point(|&l| l > t + 1);
            if alive == running {
                state = Some(after);
            } else {
                let tail = if alive == 0 { after } else {
                    let ranks: Vec<usize> = (alive..running).collect();
                    let tail = self.gather_copy(&[&after], &zeros[..ranks.len()], &ranks);
                    state = Some(self.prefix(after, alive));
                    tail
                };
                done.push((alive, tail));
                running = alive;
                next.truncate(alive);
            }
            for p in &mut next { *p += 1; }
            t += 1;
        }
        debug_assert!(state.is_none(), "every running row finished");
        self.release(elems);
        self.release(list);
        // Each row's final state, in row order: source 0 is the seed, source 1 + i is piece i.
        // A scan's outputs in list order: row r's t-th output is row rank(r) of round t's.
        let outs = emit.then(|| {
            let mut rank = vec![0; rows];
            for (q, &r) in order.iter().enumerate() { rank[r] = q; }
            let (mut tags, mut offs) = (Vec::new(), Vec::new());
            for r in 0..rows {
                let len = list_ends[r] - if r == 0 { 0 } else { list_ends[r - 1] };
                tags.extend(0..len);
                offs.extend(std::iter::repeat_n(rank[r], len));
            }
            let refs: Vec<&V> = chunks.iter().collect();
            let g = self.gather_copy(&refs, &tags, &offs);
            self.list_with(list_ends.clone(), g)
        });
        for c in chunks { self.release(c); }
        if all_run && done.len() == 1 {
            return (done.pop().unwrap().1, outs);
        }
        let (mut tags, mut offs): (Vec<usize>, Vec<usize>) = (vec![0; rows], (0..rows).collect());
        for (i, (first, piece)) in done.iter().enumerate() {
            for k in 0..self.hdrs[piece.0].rows {
                let r = order[first + k];
                tags[r] = 1 + i;
                offs[r] = k;
            }
        }
        // With no seed kept, no row reads source 0; the first piece holds its place.
        let mut srcs: Vec<&V> = vec![seed.as_ref().unwrap_or(&done[0].1)];
        srcs.extend(done.iter().map(|(_, p)| p));
        let out = self.gather(&srcs, &tags, &offs);
        if let Some(seed) = seed { self.release(seed); }
        for (_, p) in done { self.release(p); }
        (out, outs)
    }
}

/// Row lengths in row order, from the ranked lengths.
fn lens_in_row_order(order: &[usize], ranked: &[usize], rows: usize) -> Vec<usize> {
    let mut out = vec![0; rows];
    for (q, &r) in order.iter().enumerate() { out[r] = ranked[q]; }
    out
}
