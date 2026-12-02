//! Values outside the arena. A [`Term`] is a value's reachable headers, renumbered from zero, and
//! its columns as `Arc`s: what a chunk would store. [`Heap::extract`] makes one and
//! [`Heap::import`] brings one back. Nothing else in the crate depends on this module.

use crate::col::Col;
use crate::heap::{Bounds, Header, Heap, NodeKind, Slot, Tags, NONE, V};
use std::collections::HashMap;
use std::sync::Arc;

/// A value outside any arena: its reachable headers, renumbered from zero, and its columns.
/// This is the storage form (what a chunk would keep); [`Heap::import`] brings it back in.
#[derive(Clone, Debug)]
pub struct Term {
    pub hdrs: Vec<Header>,
    pub kids: Vec<usize>,
    pub cols: Vec<Col>,
    pub root: usize,
}

/// What `extract` has already copied out: headers and columns, each by its arena index. A shared
/// header or column leaves once.
#[derive(Default)]
pub(crate) struct Memo {
    nodes: HashMap<usize, usize>,
    cols: HashMap<usize, usize>,
}

impl<'a> Heap<'a> {
    /// The value as a [`Term`], consuming the handle: its reachable headers renumbered, children
    /// before parents, and its columns as `Arc`s. A local column gets its `Arc` here, the only
    /// place one is made. Shared headers are copied once.
    pub fn extract(&mut self, v: V) -> Term {
        let mut term = Term { hdrs: Vec::new(), kids: Vec::new(), cols: Vec::new(), root: 0 };
        let mut memo = Memo::default();
        term.root = self.extract_node(v.0, &mut term, &mut memo);
        // A term's counts are its parent slots: children of products and sums, and list elements.
        for i in 0..term.kids.len() { let k = term.kids[i]; term.hdrs[k].refs += 1; }
        for i in 0..term.hdrs.len() {
            if let NodeKind::List { elems, .. } = term.hdrs[i].kind { term.hdrs[elems].refs += 1; }
        }
        self.release(v);
        term
    }

    pub(crate) fn extract_col(&mut self, c: usize, term: &mut Term, memo: &mut Memo) -> usize {
        if c == NONE { return NONE; }
        if let Some(&m) = memo.cols.get(&c) { return m; }
        let arc = match std::mem::replace(&mut self.cols[c], Slot::Dead) {
            Slot::Local(d) => Arc::new(d),
            Slot::Shared(a) => a,
            // A borrowed lane cannot outlive the arena: its elements are copied, once.
            Slot::Borrowed(l) => Arc::new(l.view().prefix(l.len())),
            Slot::Dead => panic!("extract of a released column"),
        };
        term.cols.push(arc.clone());
        self.cols[c] = Slot::Shared(arc);
        memo.cols.insert(c, term.cols.len() - 1);
        term.cols.len() - 1
    }

    pub(crate) fn extract_node(&mut self, n: usize, term: &mut Term, memo: &mut Memo) -> usize {
        if let Some(&m) = memo.nodes.get(&n) { return m; }
        // A term holds plain data: a route leaves as the rows it names.
        self.flat_node(n);
        let rows = self.hdrs[n].rows;
        let kind = match self.hdrs[n].kind {
            NodeKind::Select { .. } => unreachable!("resolved above"),
            NodeKind::Leaf { col, kind } => NodeKind::Leaf { col: self.extract_col(col, term, memo), kind },
            NodeKind::Prod { start, n: k } => {
                let mut tmp = Vec::new();
                for i in 0..k { let c = self.kids[start + i]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len();
                term.kids.extend_from_slice(&tmp);
                NodeKind::Prod { start: s, n: k }
            }
            NodeKind::List { bounds, elems } => {
                let bounds = match bounds { Bounds::Ends { col } => Bounds::Ends { col: self.extract_col(col, term, memo) }, b => b };
                let elems = self.extract_node(elems, term, memo);
                NodeKind::List { bounds, elems }
            }
            NodeKind::Sum { tags, start, n: k } => {
                let tags = match tags {
                    Tags::Column { tags, offs } => Tags::Column { tags: self.extract_col(tags, term, memo), offs: self.extract_col(offs, term, memo) },
                    t => t,
                };
                let mut tmp = Vec::new();
                for i in 0..k { let c = self.kids[start + i]; let m = self.extract_node(c, term, memo); tmp.push(m); }
                let s = term.kids.len();
                term.kids.extend_from_slice(&tmp);
                NodeKind::Sum { tags, start: s, n: k }
            }
        };
        term.hdrs.push(Header { rows, refs: 0, kind });
        let m = term.hdrs.len() - 1;
        memo.nodes.insert(n, m);
        m
    }

    /// Bring a term in by reference: its headers are appended (renumbered), its columns cloned
    /// as `Arc`s. No allocation in a warm arena beyond the `Arc` increments.
    pub fn import(&mut self, t: &Term) -> V {
        self.import_with(t, |c| c.clone())
    }

    /// Bring a term in by value: its columns move in, so a column the term held alone stays
    /// writable in place.
    pub fn import_owned(&mut self, t: Term) -> V {
        let ncols = t.cols.len();
        let mut cols = t.cols.into_iter();
        let t = Term { hdrs: t.hdrs, kids: t.kids, cols: Vec::new(), root: t.root };
        self.import_inner(&t, ncols, |_| cols.next().expect("a term's columns, in order"))
    }

    pub(crate) fn import_with(&mut self, t: &Term, col: impl Fn(&Col) -> Col) -> V {
        self.import_inner(t, t.cols.len(), |i| col(&t.cols[i]))
    }

    pub(crate) fn import_inner(&mut self, t: &Term, ncols: usize, mut col: impl FnMut(usize) -> Col) -> V {
        let (nbase, kbase, cbase) = (self.hdrs.len(), self.kids.len(), self.cols.len());
        for i in 0..ncols { let c = col(i); self.cols.push(Slot::Shared(c)); self.crefs.push(0); }
        let cmap = |c: usize| if c == NONE { NONE } else { c + cbase };
        self.kids.extend(t.kids.iter().map(|k| k + nbase));
        for h in &t.hdrs {
            let kind = match h.kind {
                NodeKind::Select { .. } => unreachable!("a term holds no routes"),
                NodeKind::Leaf { col, kind } => NodeKind::Leaf { col: cmap(col), kind },
                NodeKind::Prod { start, n } => NodeKind::Prod { start: start + kbase, n },
                NodeKind::List { bounds, elems } => NodeKind::List {
                    bounds: match bounds { Bounds::Ends { col } => Bounds::Ends { col: cmap(col) }, b => b },
                    elems: elems + nbase,
                },
                NodeKind::Sum { tags, start, n } => NodeKind::Sum {
                    tags: match tags { Tags::Column { tags, offs } => Tags::Column { tags: cmap(tags), offs: cmap(offs) }, t => t },
                    start: start + kbase,
                    n,
                },
            };
            // Each column counts the headers that hold it.
            match kind {
                NodeKind::Leaf { col, .. } | NodeKind::List { bounds: Bounds::Ends { col }, .. } => self.share_col(col),
                NodeKind::Sum { tags: Tags::Column { tags, offs }, .. } => { self.share_col(tags); self.share_col(offs); }
                _ => {}
            }
            // A term's counts are its parent slots; the handle returned adds one to the root.
            self.hdrs.push(Header { rows: h.rows, refs: h.refs, kind });
        }
        self.hdrs[t.root + nbase].refs += 1;
        V(t.root + nbase)
    }
}
