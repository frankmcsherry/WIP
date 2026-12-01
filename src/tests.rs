use crate::col::{ColData, Kind, Slab};
use crate::heap::{BoundsIn, Heap, Shape, TagsIn, V};
use std::sync::Arc;

fn ints(h: &mut Heap, xs: &[i64]) -> V { h.leaf(ColData::i64(xs.to_vec())) }

fn text(h: &mut Heap, rows: &[&str]) -> V {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for r in rows { bytes.extend_from_slice(r.as_bytes()); ends.push(bytes.len() as i64); }
    let b = h.leaf(ColData::u8(bytes));
    h.list(BoundsIn::Ends(ColData::i64(ends)), b)
}

/// rows of `(Int, Text, Sum[Unit, Int, (Int, Text)])`; `seed` varies the content.
fn sample(h: &mut Heap, seed: i64) -> V {
    let a = ints(h, &[seed, seed + 1, seed + 2, seed + 3, seed + 4]);
    let t = text(h, &["alpha", "", "be", "gamma-delta", "e"]);
    // lanes: row 0 -> lane 1 (offset 0), row 1 -> lane 0, row 2 -> lane 2 (0), row 3 -> lane 1 (1), row 4 -> lane 2 (1)
    let unit = h.unit(1);
    let l1 = ints(h, &[seed * 10, seed * 10 + 1]);
    let pi = ints(h, &[seed * 100, seed * 100 + 1]);
    let pt = text(h, &["x", "yz"]);
    let l2 = h.prod([pi, pt]);
    let s = h.sum(TagsIn::Column { tags: vec![1, 0, 2, 1, 2], offs: vec![0, 0, 0, 1, 1] }, [unit, l1, l2]);
    h.prod([a, t, s])
}

#[test]
fn gather_matches_picks_across_sources() {
    let mut h = Heap::new();
    let s0 = sample(&mut h, 1);
    let s1 = sample(&mut h, 7);
    let tags = [1u32, 0, 0, 1, 1, 0, 1, 0];
    let offs = [4usize, 0, 3, 1, 2, 2, 0, 4];
    let g = h.gather(&[&s0, &s1], &tags, &offs);
    assert_eq!(h.rows(&g), tags.len());
    for i in 0..tags.len() {
        let src = if tags[i] == 0 { &s0 } else { &s1 };
        assert_eq!(h.show_row(&g, i), h.show_row(src, offs[i]), "row {i}");
    }
    // Gather again from the gathered value (its sum now has a column of tags, its lists ends).
    let g2 = h.gather(&[&g], &[0, 0, 0], &[7, 3, 5]);
    for (i, &o) in [7usize, 3, 5].iter().enumerate() { assert_eq!(h.show_row(&g2, i), h.show_row(&g, o)); }
}

#[test]
fn gather_of_one_lane_keeps_constant_tags_and_strides() {
    let mut h = Heap::new();
    let e = ints(&mut h, &[1, 2, 3, 4, 5, 6]);
    let l = h.list(BoundsIn::Stride { k: 2, rows: 3 }, e);
    let g = h.gather(&[&l], &[0, 0], &[2, 0]);
    assert!(matches!(h.node(&g), crate::heap::Node::List { bounds: crate::heap::Bounds::Stride { k: 2 }, .. }));
    assert_eq!(h.show_row(&g, 0), "[5, 6]");
    assert_eq!(h.show_row(&g, 1), "[1, 2]");
}

#[test]
fn in_place_only_when_unique() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[1, 2, 3]);
    let (a, wrote) = h.add_scalar(a, 1);
    assert!(wrote, "a unique leaf is written in place");
    let b = h.share(&a);
    let (c, wrote) = h.add_scalar(a, 1);
    assert!(!wrote, "a shared leaf is copied");
    assert_eq!(h.leaf_i64s(&b), &[2, 3, 4]);
    assert_eq!(h.leaf_i64s(&c), &[3, 4, 5]);
    // Once the other handle is gone, `b` is unique again.
    h.release(c);
    let (_b, wrote) = h.add_scalar(b, 1);
    assert!(wrote);
}

#[test]
fn field_of_unique_product_stays_writable() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[1, 2]);
    let b = ints(&mut h, &[3, 4]);
    let p = h.prod([a, b]);
    let f = h.field(p, 0);
    let (_, wrote) = h.add_scalar(f, 1);
    assert!(wrote, "the product was consumed, so its field is unique");

    let a = ints(&mut h, &[1, 2]);
    let b = ints(&mut h, &[3, 4]);
    let p = h.prod([a, b]);
    let keep = h.share(&p);
    let f = h.field(p, 0);
    let (_, wrote) = h.add_scalar(f, 1);
    assert!(!wrote, "the product is still held, so its field is shared");
    assert_eq!(h.show_row(&keep, 0), "(1, 3)", "the held product did not change");
}

#[test]
fn extract_then_import_round_trips_and_keeps_uniqueness() {
    let mut h = Heap::new();
    let s = sample(&mut h, 3);
    let rows: Vec<String> = (0..5).map(|i| h.show_row(&s, i)).collect();
    let term = h.extract(s);
    h.reset();
    for c in &term.cols { assert_eq!(Arc::strong_count(c), 1, "after the arena lets go, the term holds its columns alone"); }

    // By reference: the term keeps its columns, so they are shared.
    let v = h.import(&term);
    for (i, r) in rows.iter().enumerate() { assert_eq!(&h.show_row(&v, i), r); }
    let f = h.field(v, 0);
    let (_, wrote) = h.add_scalar(f, 1);
    assert!(!wrote, "an imported-by-reference column is shared with the term");
    h.reset();

    // By value: the columns move in, and stay writable.
    let v = h.import_owned(term);
    let f = h.field(v, 0);
    let (f, wrote) = h.add_scalar(f, 1);
    assert!(wrote, "an imported-by-value column the term held alone is writable");
    assert_eq!(h.leaf_i64s(&f), &[4, 5, 6, 7, 8]);
}

#[test]
fn extract_copies_a_shared_header_once() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[1, 2]);
    let a2 = h.share(&a);
    let p = h.prod([a, a2]);
    let term = h.extract(p);
    assert_eq!(term.nodes.len(), 2, "one leaf and one product");
    assert_eq!(term.cols.len(), 1);
    let v = h.import(&term);
    assert_eq!(h.show_row(&v, 1), "(2, 2)");
}

#[test]
fn empty_values_have_zero_rows_and_gather() {
    let mut h = Heap::new();
    let text = Shape::List(Box::new(Shape::Byte));
    let shape = Shape::Sum(vec![Shape::Unit, Shape::Prod(vec![Shape::Int, text.clone()]), text]);
    let e = h.empty(&shape);
    assert_eq!(h.rows(&e), 0);
    assert_eq!(h.headers(), shape.headers());
    let g = h.gather(&[&e], &[], &[]);
    assert_eq!(h.rows(&g), 0);
}

#[test]
fn slab_lanes_hydrate_a_value_without_copying() {
    // One buffer of words: an Int column of 3, then Text row ends (3), then 11 bytes of text.
    let mut words = vec![0i64; 3 + 3 + 2];
    words[0..3].copy_from_slice(&[10, 20, 30]);
    words[3..6].copy_from_slice(&[5, 5, 11]);
    let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut words[6..8]);
    bytes[..11].copy_from_slice(b"helloworld!");
    let ptr = words.as_ptr();
    let mut cols = Slab::parcel(words, &[(Kind::I64, 0..3, 3), (Kind::I64, 3..6, 3), (Kind::U8, 6..8, 11)]).into_iter();
    let (ints_c, ends_c, bytes_c) = (cols.next().unwrap(), cols.next().unwrap(), cols.next().unwrap());
    assert_eq!(ints_c.i64s().as_ptr(), ptr, "the lane reads the input buffer itself");

    let mut h = Heap::new();
    let n = h.leaf_shared(ints_c);
    let b = h.leaf_shared(bytes_c);
    let ends = Arc::try_unwrap(ends_c).ok().expect("unique");
    let t = h.list(BoundsIn::Ends(ends), b);
    let v = h.prod([n, t]);
    assert_eq!(h.show_row(&v, 0), "(10, [b104, b101, b108, b108, b111])");
    assert_eq!(h.show_row(&v, 1), "(20, [])");
    assert_eq!(h.show_row(&v, 2), "(30, [b119, b111, b114, b108, b100, b33])");

    // A slab lane held alone is written in place: in the input buffer.
    let f = h.field(v, 0);
    let (f, wrote) = h.add_scalar(f, 1);
    assert!(wrote);
    assert_eq!(h.leaf_i64s(&f).as_ptr(), ptr);
    assert_eq!(h.leaf_i64s(&f), &[11, 21, 31]);
}

#[test]
#[should_panic(expected = "overlap")]
fn slab_lanes_must_not_overlap() {
    let _ = Slab::parcel(vec![0; 4], &[(Kind::I64, 0..3, 3), (Kind::I64, 2..4, 2)]);
}
