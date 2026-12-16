//! Family 6: kernels that run a program body, given as a closure. `map` runs it once on a list's
//! whole element column, a `match` once per lane of a sum, and `fold` and `foldscan` once per
//! round: the round engine, `Heap::fold_core`.

use crate::flat::heap::path::Path;
use crate::flat::heap::{Heap, Lens, NodeKind, MISS, V};
use crate::flat::heap::TypeError;

impl<'a> Heap<'a> {
    /// The shape rule of an op with a body, on its operand; the body's own rules are checked
    /// when it runs (on zero rows too).
    pub(crate) fn check_body(&self, op: &crate::Op<crate::NumOp>, x: &V) -> Result<(), TypeError> {
        use crate::Op;
        let s = self.sh(x);
        match op {
            Op::MapList(_) => if s.elem().is_some() { Ok(()) } else { TypeError::expected("map", "a list", s) },
            Op::Fold(_) | Op::FoldScan(_) => if s.is_prod_of(2) && s.field(1).elem().is_some() { Ok(()) } else { TypeError::expected("fold", "(seed, list)", s) },
            Op::MapSum(arms) => {
                let Some(n) = s.lanes() else { return TypeError::expected("match", "a sum", s) };
                for (i, (k, _)) in arms.iter().enumerate() {
                    if *k >= n { return Err(TypeError(format!("match: no variant {k}"))); }
                    if arms[..i].iter().any(|(j, _)| j == k) { return Err(TypeError(format!("match: duplicate variant {k}"))); }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// A list with `f` applied to its elements, consuming the list. `f` runs once, on the whole
    /// element column. A unique list is rewritten in place (its bounds stay where they are); a
    /// shared one gets a new header, sharing its row ends.
    pub(crate) fn map_elems(&mut self, v: V, f: impl FnOnce(&mut Self, V) -> Result<V, TypeError>) -> Result<V, TypeError> {
        self.flat(&v);
        let NodeKind::List { ends, elems } = self.hdrs[v.0].kind else { panic!("map_elems of a non-list") };
        if self.hdrs[v.0].refs == 1 {
            // The list's slot hands its count to the elements' handle, and takes the result's.
            let out = f(self, V(elems))?;
            self.hdrs[v.0].kind = NodeKind::List { ends, elems: out.0 };
            return Ok(v);
        }
        let e = self.handle(elems);
        let out = f(self, e)?;
        let w = self.list_like(v.0, out);
        self.release(v);
        Ok(w)
    }

    /// A sum with `f` applied to the lanes in `arms` (each listed lane gets its body); the
    /// tags and the other lanes are kept. A sum held alone is rewritten in place; a shared one
    /// gets a new header, sharing its tags.
    pub(crate) fn map_lanes(&mut self, x: V, arms: &[(usize, crate::Graph<crate::NumOp>)],
        mut f: impl FnMut(&mut Self, &crate::Graph<crate::NumOp>, V) -> Result<V, TypeError>) -> Result<V, TypeError> {
        self.flat(&x);
        let NodeKind::Sum { start, n, .. } = self.hdrs[x.0].kind else { panic!("match on a non-sum") };
        if self.hdrs[x.0].refs == 1 {
            for (k, body) in arms {
                // The sum's slot hands its count to the lane's handle, and takes the result's.
                let out = f(self, body, V(self.kids[start + k]))?;
                self.kids[start + k] = out.0;
            }
            return Ok(x);
        }
        let mut lanes = Vec::with_capacity(n);
        for l in 0..n {
            let h = self.handle(self.kids[start + l]);
            lanes.push(match arms.iter().find(|(k, _)| *k == l) { Some((_, body)) => f(self, body, h)?, None => h });
        }
        let out = self.sum_like(x.0, lanes);
        self.release(x);
        Ok(out)
    }

    // ---- the round engine ----------------------------------------------------------------------

    /// A left fold of each list row, vectorized across rows as corgi's `Fold` is: round `t` runs
    /// `body` once on `(state, element t)` for every row that has an element `t`. Rows run longest
    /// first, so the running rows are always a prefix; the rows that finish after a round are cut
    /// from its end. `seed` gives each row's starting state; a row with no elements keeps it.
    pub(crate) fn fold_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> Result<V, TypeError>) -> Result<V, TypeError> {
        Ok(self.fold_core(seed, list, false, body)?.0)
    }

    /// The fold that also emits: the body maps `(state, element)` to `(state, output)`, and the
    /// result is each row's final state and the list of its outputs (corgi's `FoldScan`).
    pub(crate) fn fold_scan_rows(&mut self, seed: V, list: V, body: impl FnMut(&mut Self, V) -> Result<V, TypeError>) -> Result<V, TypeError> {
        let (state, outs) = self.fold_core(seed, list, true, body)?;
        let outs = outs.expect("a scan emits its outputs");
        Ok(self.prod([state, outs]))
    }

    fn fold_core(&mut self, seed: V, list: V, emit: bool, mut body: impl FnMut(&mut Self, V) -> Result<V, TypeError>) -> Result<(V, Option<V>), TypeError> {
        // The body must hand back the seed's type, and a scan's body a pair: checked on the first
        // round, or, when no row has an element, on a run of the body on zero rows (as corgi does,
        // so that typing on zero rows checks the body too).
        let who = if emit { "foldscan" } else { "fold" };
        let check = |h: &Self, seed: &V, after: &V| -> Result<(), TypeError> {
            let got = h.sh(after);
            let state = if emit { if got.is_prod_of(2) { got.field(0) } else { return TypeError::expected(&format!("{who} body"), "(state, output)", got) } } else { got };
            if state.same_type(h.sh(seed)) { Ok(()) } else { Err(TypeError(format!("{who} body: the state is {:?}, the body gives {state:?}", h.sh(seed)))) }
        };
        // The list read in place: a routed list through its positions, each row's elements a
        // range of the base list's (a miss, the empty row). Rows routed to one base row share its
        // elements, as `cap_list` makes them, and nothing is copied.
        let rows = self.hdrs[list.0].rows;
        let (elems, starts, row_lens) = {
            let (bl, bp) = self.through(list.0, &Path::top());
            let NodeKind::List { elems, .. } = self.hdrs[bl].kind else { panic!("fold of a non-list") };
            let be = self.ends(bl);
            let (mut starts, mut row_lens) = (Vec::with_capacity(rows), Vec::with_capacity(rows));
            for b in bp.map(&(0..rows).collect::<Vec<_>>()) {
                let (a, z) = if b == MISS { (0, 0) } else { (be.start(b), be.end(b)) };
                starts.push(a);
                row_lens.push(z - a);
            }
            (elems, starts, row_lens)
        };
        // The outputs of a scan take the list's row lengths, without resolving its route.
        let out_ends = |h: &mut Self, g: V| -> V {
            let mut acc = 0;
            let ends = row_lens.iter().map(|&l| { acc += l; acc }).collect();
            h.list_with(ends, g)
        };
        // Rank: longest first, ties in row order.
        let in_order = row_lens.windows(2).all(|w| w[0] >= w[1]);
        let order: Vec<usize> = if in_order { (0..rows).collect() } else {
            let mut o: Vec<usize> = (0..rows).collect();
            o.sort_by_key(|&r| std::cmp::Reverse(row_lens[r]));
            o
        };
        // Lengths by rank.
        let lens: Vec<usize> = order.iter().map(|&r| row_lens[r]).collect();
        let mut running = lens.partition_point(|&l| l > 0);
        // No row has an element: every row keeps its seed. A scan's outputs are empty lists, of
        // the shape the body gives on zero rows.
        if running == 0 {
            let s0 = self.gather_copy(&[&seed], &[], &[]);
            let e0 = { let e = self.handle(elems); let g = self.gather_copy(&[&e], &[], &[]); self.release(e); g };
            let p = self.prod([s0, e0]);
            let out = body(self, p)?;
            check(self, &seed, &out)?;
            let outs = if emit {
                let (s, r) = self.unpair(out);
                self.release(s);
                Some(out_ends(self, r))
            } else { self.release(out); None };
            self.release(list);
            return Ok((seed, outs));
        }
        // A zero-row copy of the seed, headers only, against which the first round's state is checked.
        let mut witness = Some(self.gather_copy(&[&seed], &[], &[]));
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
            let mut after = body(self, pair)?;
            if let Some(w) = witness.take() { check(self, &w, &after)?; self.release(w); }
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
                    // Rows `alive .. running`, as one run.
                    let tail = self.gather_spans(&[&after], &[0], &[alive], Lens::All(running - alive));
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
        // Each row's final state, in row order: source 0 is the seed, source 1 + i is piece i.
        // A scan's outputs in list order: row r's t-th output is row rank(r) of round t's.
        let outs = emit.then(|| {
            let mut rank = vec![0; rows];
            for (q, &r) in order.iter().enumerate() { rank[r] = q; }
            let (mut tags, mut offs) = (Vec::new(), Vec::new());
            for (r, &len) in row_lens.iter().enumerate() {
                tags.extend(0..len);
                offs.extend(std::iter::repeat_n(rank[r], len));
            }
            let refs: Vec<&V> = chunks.iter().collect();
            let g = self.gather_copy(&refs, &tags, &offs);
            out_ends(self, g)
        });
        self.release(list);
        for c in chunks { self.release(c); }
        if all_run && done.len() == 1 {
            return Ok((done.pop().unwrap().1, outs));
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
        Ok((out, outs))
    }
}
