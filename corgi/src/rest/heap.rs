//! The boundary with the working heap. No borrowed slot escapes into the image.
use super::format::{Record, MAGIC};
use super::*;
use crate::flat::{
    col::{block_buf, by_width, plan, with_offs, ColRef, IntRef, Kind, Off, OffsRef, BLOCK},
    heap::{BoundsIn, Heap, ListEnds, NodeKind, ColIn, SumOffs, NONE, V},
};

impl ValidatedValue<'_> {
    /// Borrow the retained wire bytes or reconstruct them from the validated lanes.
    pub fn encoded(&self) -> Result<Cow<'_, [u8]>> {
        if !self.image.is_empty() {
            return Ok(Cow::Borrowed(bytemuck::cast_slice(&self.image[..])));
        }
        let mut h = Heap::new();
        let v = self.import(&mut h);
        let words = write(&mut h, &v, LOCAL)?;
        Ok(Cow::Owned(bytemuck::cast_slice(&words).to_vec()))
    }

    /// Import into an existing arena. Reverse order makes every child available before its parent.
    pub fn import<'h>(&'h self, h: &mut Heap<'h>) -> V {
        self.root().import(h)
    }
}

impl<'h> Field<'h> {
    /// Whole frames already have local indices. For a proper subtree, copy
    /// only its headers in breadth-first order and rebase each child run.
    pub fn import(self, h: &mut Heap<'h>) -> V {
        if self.index == 0 { return self.value.import_nodes(h, &self.value.nodes, |i| i); }
        // The copied headers, and each one's index in the frame, which its bounds are kept by.
        let mut nodes = vec![self.value.nodes[self.index]];
        let mut from = vec![self.index];
        let mut i = 0;
        while i < nodes.len() {
            let next = nodes.len();
            let (first, count) = match &mut nodes[i].kind {
                Data::Leaf(..) => { i += 1; continue; }
                Data::List { child, .. } => (child, 1),
                Data::Prod { first, count } | Data::Sum { first, count, .. } => (first, *count),
            };
            let start = std::mem::replace(first, next);
            nodes.extend_from_slice(&self.value.nodes[start..start + count]);
            from.extend(start..start + count);
            i += 1;
        }
        self.value.import_nodes(h, &nodes, |i| from[i])
    }
}

impl ValidatedValue<'_> {
    // A literal can outlive its graph in the working heap. Copy the frame's
    // dense lanes and keep constants and constant controls compact.
    pub(crate) fn literal(&self, h: &mut Heap, rows: usize) -> V {
        // All positions are zero. A leaf route can read the frame directly,
        // whereas a compound route needs a base that survives the graph.
        if let Data::Leaf(lay, Storage::Dense(at)) = self.nodes[0].kind {
            let data = self.lane(at, lay, 1).view().repeat_first(rows);
            return h.routed_leaf(lay.kind(), data);
        }
        let one = import(h, &self.nodes, |i| i, |at, k, n, b| self.lane_in(at, k, n, b).view().prefix(n).into());
        let zeros = h.leaf(crate::flat::col::ColData::constant(0, rows));
        let out = h.route_to(&one, &zeros);
        h.release(one);
        h.release(zeros);
        out
    }

    fn import_nodes<'h>(&'h self, h: &mut Heap<'h>, nodes: &[Node], from: impl Fn(usize) -> usize) -> V {
        import(h, nodes, from, |at, k, n, b| self.lane_in(at, k, n, b).into())
    }
}

/// `from` gives the index in the frame of each of `nodes`, which may be a copied subtree.
/// `lane` makes a column from a range of the frame, its layout, its rows, and where its
/// integers' bounds come from.
fn import<'h>(h: &mut Heap<'h>, nodes: &[Node], from: impl Fn(usize) -> usize, lane: impl Fn(Range, Lay, usize, Bounds) -> ColIn<'h>) -> V {
    let mut handles: Vec<Option<V>> = (0..nodes.len()).map(|_| None).collect();
    for (i, node) in nodes.iter().enumerate().rev() {
        let rows = node.rows;
        let mut take = |child: usize| handles[child].take().unwrap();
        let v = match node.kind {
            Data::Leaf(k, Storage::Dense(at)) => h.leaf(lane(at, k, rows, Bounds::Leaf(from(i)))),
            Data::Prod { count: 0, .. } => h.unit(rows),
            Data::Prod { first, count } => h.prod((first..first + count).map(take)),
            Data::List { child, ends } => {
                let bounds = match ends {
                    Ends::Stride(k) => BoundsIn::Stride { k, rows },
                    // Row ends lie from zero to the number of elements.
                    Ends::Column(at, w) => BoundsIn::Ends(lane(at, Lay::Int(0, w), rows, Bounds::Known(0, nodes[child].rows as i64))),
                };
                h.list(bounds, take(child))
            }
            Data::Sum { first, count, tags } => {
                let (t, o) = match tags {
                    Tags::Constant(t) => {
                        (h.push_const(t as i64, rows), SumOffs::IOTA)
                    }
                    Tags::Columns(t, o) => (
                        h.push_col(lane(t, Lay::BYTES, rows, Bounds::Loose).into()),
                        // A lane offset lies below the sum's rows.
                        SumOffs::of(h.push_col(lane(o, lane_offsets(rows), rows, Bounds::Known(0, rows as i64)).into())),
                    ),
                };
                h.finish_sum(rows, t, o, (first..first + count).map(take), true)
            }
        };
        handles[i] = Some(v);
    }
    handles[0].take().unwrap()
}

/// Write one complete frame. Words hold the wire bytes in memory.
/// Routes may be resolved in place. The caller retains the root.
/// Input bytes bound the emitted frame. The loaded-byte limit only applies at load time.
pub fn write(h: &mut Heap, root: &V, limits: Limits) -> Result<Vec<u64>> {
    let mut temporary = Vec::new();
    let result = pack(h, root, limits, &mut temporary);
    for v in temporary {
        h.release(v);
    }
    result
}

fn pack(h: &mut Heap, root: &V, limits: Limits, temporary: &mut Vec<V>) -> Result<Vec<u64>> {
    let mut queue = vec![(root.id(), 0)];
    let mut records = Vec::new();
    let mut out = vec![MAGIC, h.rows(root) as u64];
    let mut budget = limits.rows;
    let mut payload = 0usize;
    let mut i = 0;
    while i < queue.len() {
        let (id, depth) = queue[i];
        if depth > limits.depth.min(128) || queue.len() > limits.nodes {
            return Err(LIMIT);
        }
        let rows = h.hdrs[id].rows;
        budget = budget.checked_sub(rows).ok_or(LIMIT)?;
        // Resolve at the frontier, so shared subtrees count against the
        // expanded size limit before descending through all their children.
        if matches!(h.hdrs[id].kind, NodeKind::Select { .. }) {
            let handle = h.handle(id);
            h.flat(&handle);
            h.release(handle);
        }
        let mut children = |n: usize| -> Result<()> {
            if n > 0 && depth >= limits.depth.min(128) {
                return Err(LIMIT);
            }
            if n > limits.nodes - queue.len() {
                return Err(LIMIT);
            }
            queue.try_reserve(n).map_err(|_| LIMIT)
        };
        let rec = match h.hdrs[id].kind {
            NodeKind::Opaque(_) => return Err(INVALID),
            NodeKind::Leaf { col, kind } => {
                if col == NONE {
                    if rows != 0 {
                        return Err(INVALID);
                    }
                    Record::Dense(if kind == Kind::F64 { Lay::Float } else { Lay::WORDS })
                } else {
                    let lane = h.col(col);
                    if lane.len() != rows {
                        return Err(INVALID);
                    }
                    match lane {
                        _ if lane.kind() != kind => return Err(INVALID),
                        ColRef::Int(r) => { let (base, w) = least_frame(r); Record::Dense(Lay::Int(base, w)) }
                        _ => Record::Dense(Lay::Float),
                    }
                }
            }
            NodeKind::Prod { start, n } => {
                children(n)?;
                for &child in &h.kids[start..start + n] {
                    if h.hdrs[child].rows != rows {
                        return Err(INVALID);
                    }
                    queue.push((child, depth + 1));
                }
                Record::Prod(n)
            }
            NodeKind::List { ends, elems } => {
                children(1)?;
                queue.push((elems, depth + 1));
                let total = h.hdrs[elems].rows;
                match ends {
                    ListEnds::Stride(k) => {
                        if rows.checked_mul(k) != Some(total) {
                            return Err(INVALID);
                        }
                        Record::Stride(k)
                    }
                    ListEnds::Col(c) => {
                        let c = h.col(c);
                        if c.len() != rows {
                            return Err(INVALID);
                        }
                        check_ends(c, total)?;
                        // Every row is empty, or the ends lie from zero to the last.
                        if total == 0 { Record::Stride(0) } else { Record::Ends(plan(0, total as i64).1) }
                    }
                }
            }
            NodeKind::Sum { start, n, in_order, tags, offs } => {
                if !(1..=256).contains(&n) || h.col(tags).len() != rows || offs.column().is_some_and(|c| h.col(c).len() != rows) {
                    return Err(INVALID);
                }
                children(n)?;
                let lanes = &h.kids[start..start + n];
                if in_order {
                    queue.extend(lanes.iter().map(|&c| (c, depth + 1)));
                } else {
                    let (ts, os) = h.tag_columns(id);
                    if ts.iter().zip(&os).any(|(&t, &o)| t >= n || o >= h.hdrs[lanes[t]].rows) {
                        return Err(INVALID);
                    }
                    let children = lanes.to_vec();
                    h.ordered_lanes(&children, &ts, &os, |_, v| {
                        queue.push((v.id(), depth + 1));
                        temporary.push(v);
                    });
                }
                match h.const_tag(id) {
                    Some(t) => Record::Constant(n, t),
                    None => Record::Tags(n),
                }
            }
            NodeKind::Select { .. } => unreachable!(),
        };
        rec.check(rows)?;
        rec.emit(&mut out);
        let words = match rec {
            Record::Dense(k) => k.bytes(rows).ok_or(OVERFLOW)?.div_ceil(8),
            Record::Tags(_) => rows.div_ceil(8),
            Record::Ends(w) => Lay::Int(0, w).bytes(rows).ok_or(OVERFLOW)?.div_ceil(8),
            _ => 0,
        };
        payload = payload.checked_add(words).ok_or(OVERFLOW)?;
        if out.len().checked_add(payload).ok_or(OVERFLOW)? > limits.input_bytes / 8 {
            return Err(LIMIT);
        }
        records.push(rec);
        i += 1;
    }
    for word in &mut out {
        *word = word.to_le();
    }
    out.try_reserve_exact(payload).map_err(|_| LIMIT)?;
    for (&(id, _), &rec) in queue.iter().zip(&records) {
        let rows = h.hdrs[id].rows;
        match (rec, h.hdrs[id].kind) {
            (Record::Ends(w), NodeKind::List { ends: ListEnds::Col(c), .. }) => reframe(&mut out, h.col(c).ints_ref(), 0, w),
            (Record::Tags(_), NodeKind::Sum { tags, .. }) => {
                let dst = bytes(&mut out, rows);
                match h.col(tags) {
                    ColRef::Int(r) if r.as_bytes().is_some() => dst.copy_from_slice(r.as_bytes().unwrap()),
                    c => crate::flat::col::with_ints!(c, |read| for (i, t) in dst.iter_mut().enumerate() {
                        *t = read(i).try_into().map_err(|_| INVALID)?;
                    }),
                }
            }
            _ => {}
        }
    }
    for ((id, _), rec) in queue.into_iter().zip(records) {
        if let NodeKind::Leaf { col, .. } = h.hdrs[id].kind {
            if col == NONE {
                continue;
            }
            match h.col(col) {
                // Offsets at the width recorded, little-endian, the last word padded with zeros.
                ColRef::Int(r) => {
                    let Record::Dense(Lay::Int(base, w)) = rec else { unreachable!() };
                    reframe(&mut out, r, base, w)
                }
                ColRef::F64(s) => wide(&mut out, bytemuck::cast_slice(s)),
            }
        }
    }
    Ok(out)
}

fn offsets(out: &mut Vec<u64>, offs: crate::flat::col::OffsRef) {
    // Words copy as words, with no zeroing pass first.
    if let crate::flat::col::OffsRef::U64(s) = offs { return wide(out, s); }
    let n = offs.bytes().len();
    let dst = bytes(out, n);
    if cfg!(target_endian = "little") {
        dst.copy_from_slice(offs.bytes());
    } else {
        let w = offs.width().bytes();
        for (d, i) in dst.chunks_exact_mut(w).zip(0..offs.len()) { d.copy_from_slice(&offs.at(i).to_le_bytes()[..w]); }
    }
}

fn bytes(out: &mut Vec<u64>, n: usize) -> &mut [u8] {
    let start = out.len();
    out.resize(start + n.div_ceil(8), 0);
    &mut bytemuck::cast_slice_mut(&mut out[start..])[..n]
}

/// Whether a list's row ends rise from zero to `total`. A negative end sets its sign bit. Between
/// nonnegative ends a decrease sets the sign bit of the wrapping difference. With neither, the
/// last end bounds every end.
fn check_ends(c: ColRef, total: usize) -> Result<()> {
    let mut prev = 0;
    let mut ends = 0;
    let mut lengths = 0;
    crate::flat::col::with_ints!(c, |read| for i in 0..c.len() {
        let end = read(i) as u64;
        ends |= end;
        lengths |= end.wrapping_sub(prev);
        prev = end;
    });
    if (ends | lengths) > i64::MAX as u64 || prev != total as u64 {
        return Err(INVALID);
    }
    Ok(())
}

/// The base and width to publish `r` at: narrower than it is held when its integers allow, as
/// after a gather of few of a column's rows, or of a column handed over as words. The pass for
/// their bounds stops at the first block to show that no narrower width holds them.
fn least_frame(r: IntRef) -> (i64, Width) {
    let held = (r.base, r.offs.width());
    let below = match held.1 {
        Width::W0 => return held,
        Width::W1 => Width::W0,
        Width::W2 => Width::W1,
        Width::W4 => Width::W2,
        Width::W8 => Width::W4,
    };
    if r.len() == 0 { return held; }
    let (mut lo, mut hi) = (u64::MAX, 0);
    let fits = with_offs!(r.offs, |s| s.chunks(BLOCK).all(|b| {
        let (l, h) = b.iter().fold((b[0], b[0]), |(l, h), &x| (l.min(x), h.max(x)));
        (lo, hi) = (lo.min(l.get()), hi.max(h.get()));
        hi - lo <= below.max()
    }));
    if fits { plan(r.base.wrapping_add(lo as i64), r.base.wrapping_add(hi as i64)) } else { held }
}

/// The integers of `r` as offsets of width `w` from `base`, which hold them, little-endian: a
/// copy where that is how they lie, and otherwise written a block at a time, each block zeroed
/// just before (it is then in cache). Offsets held as words are read where they lie, and others
/// are decoded into a buffer first, so that there is a loop for each width, not each pair.
fn reframe(out: &mut Vec<u64>, r: IntRef, base: i64, w: Width) {
    if (r.base, r.offs.width()) == (base, w) { return offsets(out, r.offs); }
    if w == Width::W0 { return; }
    let n = r.len();
    let mut buf = block_buf(n);
    for a in (0..n).step_by(BLOCK) {
        let k = (n - a).min(BLOCK);
        let (xs, from): (&[u64], i64) = if let OffsRef::U64(s) = r.offs { (&s[a..a + k], r.base) } else {
            ColRef::Int(r).decode(a, &mut buf[..k]);
            (bytemuck::cast_slice(&buf[..k]), 0)
        };
        let shift = from.wrapping_sub(base) as u64;
        // A block fills whole words, but for the last.
        let dst = bytes(out, k * w.bytes());
        by_width!(w, W => for (d, &x) in bytemuck::cast_slice_mut::<u8, W>(dst).iter_mut().zip(xs) { *d = W::new(x.wrapping_add(shift)); });
        if cfg!(target_endian = "big") { for d in dst.chunks_exact_mut(w.bytes()) { d.reverse(); } }
    }
}

fn wide(out: &mut Vec<u64>, words: &[u64]) {
    if cfg!(target_endian = "little") {
        out.extend_from_slice(words);
    } else {
        out.extend(words.iter().map(|x| x.to_le()));
    }
}
