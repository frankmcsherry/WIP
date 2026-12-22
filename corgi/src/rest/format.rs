//! Little-endian words. Magic and root count precede breadth-first records.
//! All explicit controls follow, then all dense leaves, both in node order.
//! Widths and parent counts determine extents. Each byte lane ends in zero padding.
use super::*;
use crate::flat::col::{by_width, Off};

pub(super) const MAGIC: u64 = u64::from_le_bytes(*b"CORGIAR2");

/// Wire descriptors. The same records drive sizing, emission and admission.
#[derive(Clone, Copy)]
pub(super) enum Record {
    Dense(Lay),
    Prod(usize),
    /// List row lengths, as bytes or words: read from older frames, no longer written.
    Lengths(bool),
    /// List row ends, as offsets of a width from zero.
    Ends(Width),
    Stride(usize),
    Tags(usize),
    Constant(usize, usize),
}

impl Record {
    pub(super) fn children(self) -> usize {
        match self {
            Self::Prod(n) | Self::Tags(n) | Self::Constant(n, _) => n,
            Self::Lengths(_) | Self::Ends(_) | Self::Stride(_) => 1,
            _ => 0,
        }
    }

    pub(super) fn emit(self, out: &mut Vec<u64>) {
        match self {
            Self::Dense(k) => out.extend([
                0,
                match k {
                    Lay::BYTES => 0,
                    Lay::WORDS => 1,
                    Lay::Float => 2,
                    // Other integers: offsets of `2^c` bytes from a base, `[0, 5 + c, base]` (one,
                    // two, four or eight bytes), and a constant, width zero
                    // with no payload, `[0, 9, base]`.
                    Lay::Int(base, w) => { out.extend([0, 5 + Lay::code(w), base as u64]); return; }
                },
            ]),
            Self::Prod(n) => out.extend([1, n as u64]),
            Self::Lengths(wide) => out.extend([2, wide as u64]),
            // Offsets of `2^c` bytes, as in a leaf's record, always from zero.
            Self::Ends(w) => out.extend([2, 5 + Lay::code(w)]),
            Self::Stride(k) => out.extend([2, 2, k as u64]),
            Self::Tags(n) => out.extend([3, n as u64, 0]),
            Self::Constant(n, t) => out.extend([3, n as u64, 1, t as u64]),
        }
    }

    pub(super) fn check(self, rows: usize) -> Result<()> {
        let n = i64::try_from(rows).map_err(|_| OVERFLOW)?;
        match self {
            Self::Stride(k) => {
                i64::try_from(k).map_err(|_| OVERFLOW)?.checked_mul(n).ok_or(OVERFLOW)?;
                Ok(())
            }
            Self::Constant(k, t) if t >= k => Err(INVALID),
            Self::Constant(k, _) | Self::Tags(k) if !(1..=256).contains(&k) => Err(INVALID),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn word(&mut self) -> Result<u64> {
        let (x, rest) = self.0.split_first_chunk::<8>().ok_or(INVALID)?;
        self.0 = rest;
        Ok(u64::from_le_bytes(*x))
    }

    fn count(&mut self) -> Result<usize> {
        self.word()?.try_into().map_err(|_| OVERFLOW)
    }

    fn record(&mut self) -> Result<Record> {
        use Record::*;
        Ok(match (self.word()?, self.count()?) {
            (0, 0) => Dense(Lay::BYTES),
            (0, 1) => Dense(Lay::WORDS),
            (0, 2) => Dense(Lay::Float),
            (0, c @ 5..=9) => {
                let w = match c { 5 => Width::W1, 6 => Width::W2, 7 => Width::W4, 8 => Width::W8, _ => Width::W0 };
                Dense(Lay::Int(self.word()? as i64, w))
            }
            (1, n) => Prod(n),
            (2, w @ 0..=1) => Lengths(w == 1),
            (2, 2) => Stride(self.count()?),
            (2, c @ 5..=8) => Ends([Width::W1, Width::W2, Width::W4, Width::W8][c - 5]),
            (3, n) => match self.word()? {
                0 => Tags(n),
                1 => Constant(n, self.count()?),
                _ => return Err(INVALID),
            },
            _ => return Err(INVALID),
        })
    }

    fn take(&mut self, n: usize, lay: Lay) -> Result<&'a [u8]> {
        let len = lay.bytes(n).ok_or(OVERFLOW)?;
        let padded = len.checked_add(7).ok_or(OVERFLOW)? & !7;
        let (lane, rest) = self.0.split_at_checked(padded).ok_or(INVALID)?;
        if lane[len..].iter().any(|&b| b != 0) {
            return Err(INVALID);
        }
        self.0 = rest;
        Ok(&lane[..len])
    }
}

fn words(bytes: &[u8]) -> impl ExactSizeIterator<Item = u64> + '_ {
    bytes.chunks_exact(8).map(|x| u64::from_le_bytes(x.try_into().unwrap()))
}

/// The last of a list's row ends, little-endian at width `w`, if none falls below the one before.
fn last_end(lane: &[u8], w: Width) -> Result<usize> {
    macro_rules! go {
        ($t:ty) => {{
            let (mut prev, mut fell) = (0, false);
            for x in lane.chunks_exact(size_of::<$t>()) {
                let end = <$t>::from_le_bytes(x.try_into().unwrap());
                fell |= end < prev;
                prev = end;
            }
            if fell { return Err(INVALID); }
            prev as u64
        }};
    }
    let end = match w {
        Width::W0 => 0,
        Width::W1 => go!(u8),
        Width::W2 => go!(u16),
        Width::W4 => go!(u32),
        Width::W8 => go!(u64),
    };
    i64::try_from(end).ok().and_then(|n| usize::try_from(n).ok()).ok_or(OVERFLOW)
}

struct Work {
    words: Vec<u64>,
    limit: usize,
    image_words: usize,
}

impl Work {
    fn reserve(&mut self, n: usize) -> Result<usize> {
        let start = self.words.len();
        if n > self.limit - start {
            return Err(LIMIT);
        }
        // Repeated small control lanes must not recopy the whole prefix per lane.
        if start + n > self.words.capacity() {
            let capacity = (start + n).max(self.words.capacity().saturating_mul(2).min(self.limit));
            self.words.try_reserve_exact(capacity - start).map_err(|_| LIMIT)?;
        }
        Ok(start)
    }

    fn dense(&mut self, input: &mut Cursor, rows: usize, lay: Lay) -> Result<Range> {
        let remaining = input.0.len() / 8;
        let lane = input.take(rows, lay)?;
        if self.image_words != 0 {
            return Ok(Range::Image(self.image_words - remaining));
        }
        let start = self.reserve(lane.len().div_ceil(8))?;
        // Words as little-endian: offsets narrower than a word are their bytes in order.
        self.words.resize(start + lane.len().div_ceil(8), 0);
        if cfg!(target_endian = "little") {
            bytemuck::cast_slice_mut(&mut self.words[start..])[..lane.len()].copy_from_slice(lane);
        } else {
            for (d, w) in self.words[start..].iter_mut().zip(words(lane)) { *d = w; }
        }
        Ok(Range::Work(start))
    }

    fn lengths(&mut self, xs: impl ExactSizeIterator<Item = u64>) -> Result<usize> {
        let start = self.words.len();
        self.words.resize(start + xs.len(), 0);
        let mut end = 0u64;
        let mut lengths = 0;
        let mut ends = 0;
        for (slot, len) in self.words[start..].iter_mut().zip(xs) {
            end = end.wrapping_add(len);
            lengths |= len;
            ends |= end;
            *slot = end;
        }
        // Two valid i64s sum without u64 wrap. The first invalid length or
        // prefix sets the high bit, even if a later sum wraps back to zero.
        if (lengths | ends) > i64::MAX as u64 {
            return Err(OVERFLOW);
        }
        end.try_into().map_err(|_| OVERFLOW)
    }
}

impl<'a> ValidatedValue<'a> {
    /// Borrow aligned, native input. Copy lanes for unaligned or foreign-endian input.
    pub fn load(bytes: &'a [u8], limits: Limits) -> Result<Self> {
        let image = if cfg!(target_endian = "little") { bytemuck::try_cast_slice(bytes).unwrap_or(&[]) } else { &[] };
        let (nodes, work) = Self::parse(bytes, image.len(), limits)?;
        Self { bounds: unknown(&nodes), nodes, image: Cow::Borrowed(image), work }.in_order()
    }

    /// Return a value independent of the input, copying only the lanes needed at run time.
    pub fn copy_from(bytes: &[u8], limits: Limits) -> Result<ValidatedValue<'static>> {
        let (nodes, work) = Self::parse(bytes, 0, limits)?;
        ValidatedValue { bounds: unknown(&nodes), nodes, image: Cow::Borrowed(&[]), work }.in_order()
    }

    /// Own a frame received at any alignment. Retain its bytes on little-endian hosts.
    pub fn from_bytes(bytes: &[u8], limits: Limits) -> Result<ValidatedValue<'static>> {
        if cfg!(target_endian = "big") {
            return Self::copy_from(bytes, limits);
        }
        // Validate and charge the retained frame before allocating its copy.
        let (nodes, work) = Self::parse(bytes, bytes.len() / 8, limits)?;
        let mut frame = Vec::new();
        frame.try_reserve_exact(bytes.len() / 8).map_err(|_| LIMIT)?;
        frame.extend(words(bytes));
        ValidatedValue { bounds: unknown(&nodes), nodes, image: Cow::Owned(frame), work }.in_order()
    }

    /// Take ownership of a frame without copying its leaves on little-endian hosts.
    pub fn from_words(frame: Vec<u64>, limits: Limits) -> Result<ValidatedValue<'static>> {
        Self::from_heap(frame, limits)?.in_order()
    }

    /// [`Self::from_words`] of a frame just written from a heap, whose columns' offsets order as
    /// their integers: they are not read to check it.
    pub(super) fn from_heap(frame: Vec<u64>, limits: Limits) -> Result<ValidatedValue<'static>> {
        if cfg!(target_endian = "big") {
            return Self::copy_from(bytemuck::cast_slice(&frame), limits);
        }
        let spare = (frame.capacity() - frame.len()) * 8;
        let mut limits = limits;
        limits.loaded_bytes = limits.loaded_bytes.checked_sub(spare).ok_or(LIMIT)?;
        let (nodes, work) = Self::parse(bytemuck::cast_slice(&frame), frame.len(), limits)?;
        Ok(ValidatedValue { bounds: unknown(&nodes), nodes, image: Cow::Owned(frame), work })
    }

    /// This value, if in every integer leaf offsets order as their integers: none carries one
    /// past `i64::MAX`. A leaf is read only where its base and width allow one that does, and
    /// its bounds are kept, so that importing it does not read it again.
    fn in_order(self) -> Result<Self> {
        for (i, node) in self.nodes.iter().enumerate() {
            let Data::Leaf(k @ Lay::Int(base, w), Storage::Dense(at)) = node.kind else { continue };
            let most = crate::flat::col::reach(base);
            if node.rows == 0 || w.max() <= most { continue; }
            let Lane::Int(r) = self.lane(at, k, node.rows) else { unreachable!() };
            let (lo, hi) = extremes(r);
            if hi > most { return Err(INVALID); }
            let _ = self.bounds[i].set((base.wrapping_add(lo as i64), base.wrapping_add(hi as i64)));
        }
        Ok(self)
    }

    fn parse(bytes: &[u8], image_words: usize, limits: Limits) -> Result<(Vec<Node>, Vec<u64>)> {
        if bytes.len() > limits.input_bytes {
            return Err(LIMIT);
        }
        let mut input = Cursor(bytes);
        if !bytes.len().is_multiple_of(8) || input.word()? != MAGIC {
            return Err(INVALID);
        }
        let root = input.count()?;
        let mut header = input;
        // Find the controls and exact allocation size before trusting any fan-out.
        let (mut count, mut next, mut level, mut depth) = (0usize, 1usize, 1usize, 0usize);
        while count < next {
            if next > limits.nodes || next - count > input.0.len() / 16 {
                return Err(LIMIT);
            }
            let rec = input.record()?;
            next = next.checked_add(rec.children()).ok_or(OVERFLOW)?;
            count += 1;
            if count == level && count < next {
                depth += 1;
                if depth > limits.depth.min(128) {
                    return Err(LIMIT);
                }
                level = next;
            }
        }
        let space = limits
            .loaded_bytes
            .checked_sub(image_words * 8)
            .and_then(|n| n.checked_sub(count.checked_mul(size_of::<Node>() + size_of::<std::sync::OnceLock<(i64, i64)>>())?))
            .ok_or(LIMIT)?;
        let mut work = Work { words: Vec::new(), limit: space / 8, image_words };
        let mut nodes = Vec::new();
        nodes.try_reserve_exact(count).map_err(|_| LIMIT)?;
        nodes.resize(count, Node { rows: 0, kind: Data::Prod { first: 0, count: 0 } });
        nodes[0].rows = root;
        let mut budget = limits.rows;
        let mut first = 1;
        let mut leaf_words = 0usize;
        for i in 0..count {
            let rows = nodes[i].rows;
            budget = budget.checked_sub(rows).ok_or(LIMIT)?;
            let rec = header.record()?;
            rec.check(rows)?;
            let children = &mut nodes[first..first + rec.children()];
            let kind = match rec {
                Record::Dense(k) => {
                    let n = k.bytes(rows).ok_or(OVERFLOW)?.div_ceil(8);
                    leaf_words = leaf_words.checked_add(n).ok_or(OVERFLOW)?;
                    // Assign the range once all controls have been consumed.
                    Data::Leaf(k, Storage::Dense(Range::Work(0)))
                }
                Record::Prod(count) => {
                    for c in children {
                        c.rows = rows;
                    }
                    Data::Prod { first, count }
                }
                Record::Stride(k) => {
                    children[0].rows = rows.checked_mul(k).ok_or(OVERFLOW)?;
                    Data::List { child: first, ends: Ends::Stride(k) }
                }
                Record::Lengths(wide) => {
                    let lane = input.take(rows, if wide { Lay::WORDS } else { Lay::BYTES })?;
                    let at = work.reserve(rows)?;
                    children[0].rows = if wide {
                        work.lengths(words(lane))?
                    } else {
                        work.lengths(lane.iter().copied().map(u64::from))?
                    };
                    Data::List { child: first, ends: Ends::Column(Range::Work(at), Width::W8) }
                }
                Record::Ends(w) => {
                    // Read where they lie: checked, with nothing derived.
                    let lay = Lay::Int(0, w);
                    children[0].rows = last_end({ input }.take(rows, lay)?, w)?;
                    Data::List { child: first, ends: Ends::Column(work.dense(&mut input, rows, lay)?, w) }
                }
                Record::Constant(count, t) => {
                    children[t].rows = rows;
                    Data::Sum { first, count, tags: Tags::Constant(t) }
                }
                Record::Tags(count) => {
                    let bytes = input.0.get(..rows).ok_or(INVALID)?;
                    // Reserve both lanes together to avoid growing once for the
                    // tag copy and immediately again for the derived offsets.
                    let copied = if image_words == 0 { rows.div_ceil(8) } else { 0 };
                    let lay = lane_offsets(rows);
                    let at = work.reserve(lay.words(rows).checked_add(copied).ok_or(OVERFLOW)?)? + copied;
                    let tags = work.dense(&mut input, rows, Lay::BYTES)?;
                    work.words.resize(at + lay.words(rows), 0);
                    let Lay::Int(_, w) = lay else { unreachable!() };
                    if rows > 0 {
                        by_width!(w, W => {
                            let offs: &mut [W] = bytemuck::cast_slice_mut(&mut work.words[at..]);
                            for (o, &t) in offs.iter_mut().zip(bytes) {
                                let child = children.get_mut(t as usize).ok_or(INVALID)?;
                                *o = W::new(child.rows as u64);
                                child.rows += 1;
                            }
                        });
                    }
                    Data::Sum { first, count, tags: Tags::Columns(tags, Range::Work(at)) }
                }
            };
            nodes[i].kind = kind;
            first += rec.children();
        }
        if leaf_words != input.0.len() / 8 {
            return Err(INVALID);
        }
        if image_words == 0 {
            // The final size is now known. Reserve exactly the remaining payload.
            if leaf_words > work.limit - work.words.len() {
                return Err(LIMIT);
            }
            work.words.try_reserve_exact(leaf_words).map_err(|_| LIMIT)?;
        }
        for node in &mut nodes {
            if let Data::Leaf(k, Storage::Dense(at)) = &mut node.kind {
                *at = work.dense(&mut input, node.rows, *k)?;
            }
        }
        if !input.0.is_empty() {
            return Err(INVALID);
        }
        Ok((nodes, work.words))
    }
}
