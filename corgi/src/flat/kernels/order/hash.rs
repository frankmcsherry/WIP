//! Hash rows by their logical contents across storage widths.

#[cfg(test)]
use crate::columns as col;
use crate::flat::col::{key, with_offs, ColRef, Off};
use crate::flat::heap::{Heap, NodeKind, NONE};
use super::foldhash;

impl<'a> Heap<'a> {
    pub(super) fn hash_node(&mut self, n: usize) -> Vec<u64> {
        self.flat_node(n);
        let rows = self.hdrs[n].rows;
        match self.hdrs[n].kind {
            NodeKind::Opaque(_) => { assert_eq!(rows, 0); Vec::new() }
            NodeKind::Leaf { .. } => self.hash_words(n).into_iter().map(mix64).collect(),
            NodeKind::Prod { n: 0, .. } => vec![UNIT; rows],
            NodeKind::Prod { start, n: k } => {
                let mut acc = vec![PROD; rows];
                for i in 0..k {
                    let c = self.kids[start + i];
                    for (a, x) in acc.iter_mut().zip(self.hash_node(c)) { *a = combine(*a, x); }
                }
                acc
            }
            NodeKind::Sum { start, n: k, .. } => {
                let lanes: Vec<Vec<u64>> = (0..k).map(|l| self.hash_node(self.kids[start + l])).collect();
                let (ts, os) = self.tag_columns(n);
                ts.iter().zip(&os).map(|(&t, &o)| combine(combine(SUM, t as u64), lanes[t][o])).collect()
            }
            NodeKind::List { elems, .. } => {
                self.flat_node(elems);
                if let NodeKind::Leaf { col, .. } = self.hdrs[elems].kind {
                    let ends = self.ends(n);
                    // Rows of bytes, and rows of words held as `i64`, are hashed where they are.
                    // Other integers are read as words, a row at a time, the width matched once.
                    let mut a = 0;
                    if let Some(ColRef::Int(r)) = (col != NONE).then(|| self.col(col)) {
                        if let Some(bytes) = r.as_bytes() {
                            return ends.iter().map(|z| { let h = foldhash::hash(&bytes[a..z], LIST); a = z; h }).collect();
                        }
                        let mut buf = Vec::new();
                        if let Some(xs) = r.as_i64s() {
                            return ends.iter().map(|z| { let h = hash_row(&xs[a..z], &mut buf); a = z; h }).collect();
                        }
                        let mut words = Vec::new();
                        return with_offs!(r.offs, |s| ends.iter().map(|z| {
                            words.clear();
                            words.extend(s[a..z].iter().map(|x| r.base.wrapping_add(x.get() as i64)));
                            a = z;
                            hash_row(&words, &mut buf)
                        }).collect());
                    }
                    // Floats (by their keys) and empty columns, as words.
                    let words = self.hash_words(elems);
                    let mut buf = Vec::new();
                    ends.iter().map(|z| {
                        let row = &words[a..z];
                        a = z;
                        let is_bytes = row.iter().all(|&x| x <= 255);
                        buf.clear();
                        if is_bytes { buf.extend(row.iter().map(|&x| x as u8)); } else { buf.extend(row.iter().flat_map(|&x| x.to_le_bytes())); }
                        foldhash::hash(&buf, if is_bytes { LIST } else { WORDS })
                    }).collect()
                } else {
                    let ch = self.hash_node(elems);
                    let ends = self.ends(n);
                    let mut a = 0;
                    ends.iter().map(|z| { let h = ch[a..z].iter().fold(combine(LIST, (z - a) as u64), |p, &x| combine(p, x)); a = z; h }).collect()
                }
            }
            NodeKind::Select { .. } => unreachable!("resolved above"),
        }
    }

    /// A leaf's elements as the words corgi hashes: integers as their bits, floats by their keys.
    fn hash_words(&self, n: usize) -> Vec<u64> {
        match self.hdrs[n].kind {
            NodeKind::Leaf { col, .. } if col == NONE => Vec::new(),
            NodeKind::Leaf { col, .. } => match self.col(col) {
                c @ ColRef::Int(_) => c.map_ints(|x| x as u64),
                ColRef::F64(s) => s.iter().map(|&x| key(x)).collect(),
            },
            k => panic!("a leaf expected, found {k:?}"),
        }
    }
}

// Distinct seeds separate structures with the same payload.
const PROD: u64 = 0x243f_6a88_85a3_08d3;
const SUM: u64 = 0x1319_8a2e_0370_7344;
const LIST: u64 = 0xa409_3822_299f_31d0;
const UNIT: u64 = 0x082e_fa98_ec4e_6c89;
const WORDS: u64 = 0x4528_21e6_38d0_1377;
const K: u64 = 0x9e37_79b9_7f4a_7c15;

/// The hash of a row of integers, as bytes when all fit and otherwise as words; `buf` is scratch.
#[inline]
fn hash_row(row: &[i64], buf: &mut Vec<u8>) -> u64 {
    if row.iter().all(|&x| (x as u64) <= 255) {
        buf.clear();
        buf.extend(row.iter().map(|&x| x as u8));
        foldhash::hash(buf, LIST)
    } else if cfg!(target_endian = "little") {
        // corgi hashes words as their little-endian bytes: the row
        // in place, on a little-endian machine.
        foldhash::hash(bytemuck::cast_slice(row), WORDS)
    } else {
        buf.clear();
        buf.extend(row.iter().flat_map(|&x| x.to_le_bytes()));
        foldhash::hash(buf, WORDS)
    }
}

fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn combine(acc: u64, x: u64) -> u64 { (acc ^ mix64(x)).wrapping_mul(K) }

/// Regression examples for this implementation. Refresh them if the hash changes.
#[test]
fn row_hash_examples() {
    fn hashes(v: col::Root) -> Vec<i64> {
        let mut h = Heap::new();
        let x = v.import(&mut h);
        let out = h.hash_rows(x);
        h.ints(&out).into_owned()
    }
    let list = |xs: col::Root| col::stride(xs.len(), 1, xs);
    assert_eq!(hashes(col::ints(vec![0, 1, 2])), [0, 6238072747940578789, -2606959012126976886]);
    assert_eq!(hashes(list(col::ints(vec![-1, 256]))), [-5193106994115025428]);
    for (bytes, expected) in [
        (vec![], 3531106307585754724),
        (b"a".to_vec(), -7312222324543573766),
        (b"abcdefgh".to_vec(), -6315088062626254325),
        ((0..=255).collect(), 4077148437932887628),
    ] {
        assert_eq!(hashes(list(col::bytes(bytes))), [expected]);
    }
}
