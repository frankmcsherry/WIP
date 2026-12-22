use crate::columns as col;
use crate::flat::col::{parcel_lane, ColData, Kind, Width};
use crate::flat::heap::{BoundsIn, Heap, TagsIn, V};
use crate::Shape;
use std::sync::Arc;

/// Test inputs: integers `a + b * i` for `i < len`, a constant when `b = 0`. Corgi holds a
/// constant at width zero, and any other such column written out: a step is not a storage.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Affine { pub a: i64, pub b: i64, pub len: usize }

impl Affine {
    pub fn constant(a: i64, len: usize) -> Self { Affine { a, b: 0, len } }
    pub fn iota(len: usize) -> Self { Affine { a: 0, b: 1, len } }
    pub fn at(&self, i: usize) -> i64 { self.a + self.b * i as i64 }
}

impl Heap<'_> {
    /// A leaf of the integers `f` names: a constant at width zero, else written out.
    pub(crate) fn affine_leaf(&mut self, f: Affine) -> V {
        if f.b == 0 { return self.leaf(ColData::constant(f.a, f.len)); }
        self.leaf(ColData::i64((0..f.len).map(|i| f.at(i)).collect()))
    }
}

/// `v + k` on an `i64` leaf, and whether it was written in place.
fn add_scalar(h: &mut Heap<'_>, v: V, k: i64) -> (V, bool) {
    let id = v.id();
    let out = h.map_ints(v, |x| x + k);
    let wrote = out.id() == id;
    (out, wrote)
}

fn ints(h: &mut Heap, xs: &[i64]) -> V { h.leaf(ColData::i64(xs.to_vec())) }

fn text(h: &mut Heap, rows: &[&str]) -> V {
    let mut ends = Vec::new();
    let mut bytes = Vec::new();
    for r in rows { bytes.extend_from_slice(r.as_bytes()); ends.push(bytes.len() as i64); }
    let b = h.leaf(ColData::u8(bytes));
    h.list(BoundsIn::Ends(ColData::i64(ends).into()), b)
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
    let tags = [1usize, 0, 0, 1, 1, 0, 1, 0];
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
fn gather_by_runs_matches_gather_by_rows() {
    use crate::flat::heap::Lens;
    let mut h = Heap::new();
    let s0 = sample(&mut h, 1);
    let s1 = sample(&mut h, 7);
    // A route over `s0`, read through by the runs.
    let r0 = h.gather(&[&s0], &[0, 0, 0, 0, 0], &[4, 3, 2, 1, 0]);
    for srcs in [[&s0, &s1], [&r0, &s1]] {
        // Runs of several lengths, empty ones among them, and runs of one row each.
        let (tags, starts, lens) = ([1usize, 0, 1, 0, 0], [0usize, 2, 4, 0, 5], [3usize, 3, 1, 0, 0]);
        let (rt, ro): (Vec<usize>, Vec<usize>) = (0..5).flat_map(|i| (starts[i]..starts[i] + lens[i]).map(move |o| (tags[i], o))).unzip();
        let want = h.gather_copy(&srcs, &rt, &ro);
        let got = h.gather_spans(&srcs, &tags, &starts, Lens::Each(&lens));
        assert_eq!(h.plain(&got), h.plain(&want));
        let got = h.gather_spans(&srcs, &rt, &ro, Lens::All(1));
        assert_eq!(h.plain(&got), h.plain(&want));
        // One length for every run.
        let (rt, ro): (Vec<usize>, Vec<usize>) = [(0usize, 0usize), (1, 3), (0, 1)].iter().flat_map(|&(t, a)| (a..a + 2).map(move |o| (t, o))).unzip();
        let want = h.gather_copy(&srcs, &rt, &ro);
        let got = h.gather_spans(&srcs, &[0, 1, 0], &[0, 3, 1], Lens::All(2));
        assert_eq!(h.plain(&got), h.plain(&want));
    }
}

#[test]
fn gather_of_one_lane_keeps_constant_tags_and_strides() {
    let mut h = Heap::new();
    let e = ints(&mut h, &[1, 2, 3, 4, 5, 6]);
    let l = h.list(BoundsIn::Stride { k: 2, rows: 3 }, e);
    let g = h.gather(&[&l], &[0, 0], &[2, 0]);
    h.flat(&g);
    assert!(matches!(h.ends(g.id()), crate::flat::heap::Ends::Stride { k: 2, .. }));
    assert_eq!(h.show_row(&g, 0), "[5, 6]");
    assert_eq!(h.show_row(&g, 1), "[1, 2]");
}

#[test]
fn a_gather_from_one_source_is_a_route_with_the_same_rows() {
    let rows = [4usize, 0, 3, 3];
    let mut h = Heap::new();
    let s = sample(&mut h, 2);
    let g = h.gather(&[&s], &[0; 4], &rows);
    assert!(h.peek(&g).is_some(), "a route, not a copy");
    for (i, &r) in rows.iter().enumerate() { assert_eq!(h.show_row(&g, i), h.show_row(&s, r)); }

    // The same rows as a copy.
    let mut c = Heap::without_routes();
    let s2 = sample(&mut c, 2);
    let g2 = c.gather(&[&s2], &[0; 4], &rows);
    assert!(c.peek(&g2).is_none());
    for i in 0..4 { assert_eq!(h.show_row(&g, i), c.show_row(&g2, i)); }
}

#[test]
fn fields_of_a_route_share_its_positions_and_leaves_are_copied() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[10, 20, 30]);
    let t = text(&mut h, &["x", "yy", "zzz"]);
    let u = text(&mut h, &["p", "", "q"]);
    let inner = h.prod([t, u]);
    let p = h.prod([a, inner]);
    let g = h.gather(&[&p], &[0; 2], &[2, 0]);
    let (_, positions) = h.peek(&g).unwrap();
    let g1 = h.share(&g);
    let f0 = h.field(g, 0);
    assert!(h.peek(&f0).is_none(), "a leaf field is copied");
    assert_eq!(&*h.ints(&f0), &[30, 10]);
    let f1 = h.field(g1, 1);
    let (_, pos1) = h.peek(&f1).expect("a product field stays a route");
    assert_eq!(pos1, positions, "the field's route shares the positions");
    assert_eq!(h.show_row(&f1, 0), "([122, 122, 122], [113])");
}

#[test]
fn a_route_of_a_route_composes_and_resolving_rewrites_in_place() {
    let mut h = Heap::new();
    let s = sample(&mut h, 3);
    let (base, _) = { let g = h.gather(&[&s], &[0; 3], &[4, 2, 0]); let b = h.peek(&g).unwrap(); h.release(g); b };
    let g = h.gather(&[&s], &[0; 3], &[4, 2, 0]);
    let gg = h.gather(&[&g], &[0; 2], &[2, 0]);
    assert_eq!(h.peek(&gg).unwrap().0, base, "no route over a route");
    assert_eq!(h.show_row(&gg, 0), h.show_row(&s, 0));
    assert_eq!(h.show_row(&gg, 1), h.show_row(&s, 4));
    let keep = h.share(&gg);
    let before = h.show_row(&gg, 1);
    h.flat(&gg);
    assert!(h.peek(&keep).is_none(), "every holder sees the resolved node");
    assert_eq!(h.show_row(&keep, 1), before);
}

#[test]
fn a_gather_miss_reads_as_the_default() {
    // Positions 9 and 99 name no row of a five-row value: they read as (0, [], lane 0's ()).
    for routes in [false, true] {
        let mut h = if routes { Heap::new() } else { Heap::without_routes() };
        let s = sample(&mut h, 1);
        let g = h.gather(&[&s], &[0; 4], &[9, 0, 99, 3]);
        h.flat(&g);
        assert_eq!(h.show_row(&g, 0), "(0, [], #0 ())");
        assert_eq!(h.show_row(&g, 1), h.show_row(&s, 0));
        assert_eq!(h.show_row(&g, 2), "(0, [], #0 ())");
        assert_eq!(h.show_row(&g, 3), h.show_row(&s, 3));
        // Through two sources, and through a route of a route.
        let s2 = sample(&mut h, 5);
        let g2 = h.gather(&[&s, &s2], &[1, 0], &[7, 2]);
        assert_eq!(h.show_row(&g2, 0), "(0, [], #0 ())");
        let r = h.gather(&[&s], &[0; 2], &[42, 1]);
        let rr = h.gather(&[&r], &[0; 3], &[1, 0, 5]);
        h.flat(&rr);
        assert_eq!(h.show_row(&rr, 1), "(0, [], #0 ())");
        assert_eq!(h.show_row(&rr, 2), "(0, [], #0 ())");
        assert_eq!(h.show_row(&rr, 0), h.show_row(&s, 1));
    }
}

#[test]
fn resolving_a_route_copies_leaf_fields_at_positions_of_any_storage() {
    use crate::flat::tests::Affine;
    // A product of leaves of every storage: `i64`s, bytes, floats, an affine column, a constant.
    fn fields(h: &mut Heap) -> V {
        let i = ints(h, &[10, 20, 30, 40]);
        let b = h.leaf(ColData::u8(vec![1, 2, 3, 4]));
        let f = h.leaf(ColData::f64(vec![1.5, -0.0, f64::NAN, 2.5]));
        let a = h.affine_leaf(Affine { a: 5, b: 3, len: 4 });
        let k = h.affine_leaf(Affine::constant(7, 4));
        h.prod([i, b, f, a, k])
    }
    // Positions as `i64`s with misses, as bytes, and affine.
    let cases: [(fn(&mut Heap) -> V, Vec<usize>); 3] = [
        (|h| ints(h, &[3, -1, 0, 9, 2]), vec![3, 99, 0, 99, 2]),
        (|h| h.leaf(ColData::u8(vec![3, 0, 2])), vec![3, 0, 2]),
        (|h| h.affine_leaf(Affine::iota(4)), vec![0, 1, 2, 3]),
    ];
    for (positions, offs) in cases {
        let mut h = Heap::new();
        let v = fields(&mut h);
        let p = positions(&mut h);
        let r = h.route_to(&v, &p);
        h.flat_all(&r);
        let mut c = Heap::without_routes();
        let w = fields(&mut c);
        let want = c.gather_copy(&[&w], &vec![0; offs.len()], &offs);
        assert_eq!(h.plain(&r), c.plain(&want), "positions {offs:?}");
    }
}

#[test]
fn floats_gather_from_a_borrowed_lane() {
    let mut words = vec![0i64; 3];
    bytemuck::cast_slice_mut::<i64, f64>(&mut words).copy_from_slice(&[1.5, -0.0, f64::NAN]);
    let mut h = Heap::new();
    let f = h.leaf(parcel_lane(&words, Kind::F64, 0, Width::W8, 3));
    let g = h.gather(&[&f], &[0; 4], &[2, 0, 1, 7]);
    assert_eq!(h.plain(&g), crate::flat::inspect::Plain::Floats(vec![f64::NAN.to_bits(), 1.5f64.to_bits(), (-0.0f64).to_bits(), 0.0f64.to_bits()]));
}

/// The column holding a list's row ends.
fn ends_col(h: &Heap, v: &V) -> usize {
    match h.header(v).kind {
        crate::flat::heap::NodeKind::List { ends: crate::flat::heap::ListEnds::Col(c), .. } => c,
        k => panic!("a list with row ends expected, found {k:?}"),
    }
}

/// `[(1, 10), (2, 20), (3, 30)]` and `[(4, 40)]`, as a list of pairs.
fn pairs(h: &mut Heap) -> V {
    let a = ints(h, &[1, 2, 3, 4]);
    let b = ints(h, &[10, 20, 30, 40]);
    let p = h.prod([a, b]);
    h.list(BoundsIn::Ends(ColData::i64(vec![3, 4]).into()), p)
}

#[test]
fn transpose_shares_row_ends_and_a_prefix_of_one_leaves_the_other() {
    let mut h = Heap::new();
    let l = pairs(&mut h);
    let t = h.transpose(l);
    let (a, b) = h.unpair(t);
    assert_eq!(ends_col(&h, &a), ends_col(&h, &b), "both lists hold one row-ends column");
    // `a` is held alone, but its row ends are not: shortening it copies them.
    let a = h.prefix(a, 1);
    assert_ne!(ends_col(&h, &a), ends_col(&h, &b));
    assert_eq!(h.show_row(&a, 0), "[1, 2, 3]");
    assert_eq!(h.show_row(&b, 1), "[40]", "the other list keeps both rows");
}

#[test]
fn gather_range_reads_through_a_route_without_resolving_it() {
    let mut h = Heap::new();
    // Rows [10, 11, 12] and [20, 21]; a route picks row 1, row 0, row 1.
    let e = ints(&mut h, &[10, 11, 12, 20, 21]);
    let l = h.list(BoundsIn::Ends(ColData::i64(vec![3, 5]).into()), e);
    let r = h.gather(&[&l], &[0, 0, 0], &[1, 0, 1]);
    assert!(h.peek(&r).is_some(), "a gather of a list from one source is a route");
    let keep = h.share(&r);
    let lo = ints(&mut h, &[1, 0, -1]);
    let hi = ints(&mut h, &[2, 2, 1]);
    let range = h.prod([lo, hi]);
    let x = h.prod([range, r]);
    let g = h.apply_move(&crate::flat::kernels::moves::MoveOp::GatherRange, x);
    assert!(h.peek(&keep).is_some(), "the route was read through, not resolved");
    assert_eq!(h.show_row(&g, 0), "[21]");
    assert_eq!(h.show_row(&g, 1), "[10, 11]");
    assert_eq!(h.show_row(&g, 2), "[0, 20]", "position -1 is a miss and reads as zero");
}

#[test]
fn weave_inverts_unweave() {
    use crate::flat::kernels::shape::ShapeOp;
    let mut h = Heap::new();
    // Rows [#1 7, #0 1, #0 2] and [#1 8]: lane 0 holds 1, 2; lane 1 holds 8, 7 (out of element order).
    let a = ints(&mut h, &[1, 2]);
    let b = ints(&mut h, &[8, 7]);
    let s = h.sum(TagsIn::Column { tags: vec![1, 0, 0, 1], offs: vec![1, 0, 1, 0] }, [a, b]);
    let l = h.list(BoundsIn::Ends(ColData::i64(vec![3, 4]).into()), s);
    let before = (h.show_row(&l, 0), h.show_row(&l, 1));
    let u = h.apply_shape(&ShapeOp::Unweave, l);
    assert_eq!(h.show_row(&u, 0), "([1, 0, 0], [1, 2], [7])");
    assert_eq!(h.show_row(&u, 1), "([1], [], [8])");
    let w = h.apply_shape(&ShapeOp::Weave, u);
    assert_eq!((h.show_row(&w, 0), h.show_row(&w, 1)), before);
}

#[test]
fn an_empty_list_constant_keeps_its_element_shape() {
    use crate::flat::inspect::Plain;
    let mut h = Heap::new();
    let bytes = h.u8(vec![]);
    let text = h.list_stride(0, 0, bytes).unwrap();
    let list = h.list_stride(0, 1, text).unwrap();
    let literal = crate::publish(&mut h, list).unwrap();
    let mut b = crate::Builder::<crate::NumOp>::default();
    let input = b.input();
    let x = b.add(crate::Op::Lit(literal), vec![input]);
    let anchor = h.unit(1);
    let c = h.eval(&b.finish(x), anchor).unwrap();
    assert_eq!(h.sh(&c).elem().unwrap().elem().unwrap().leaf(), Some(Kind::Int));
    assert_eq!(h.plain(&c), Plain::List(vec![0], Box::new(Plain::List(vec![], Box::new(Plain::Ints(vec![]))))));
}

#[test]
fn in_place_only_when_unique() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[1, 2, 3]);
    let (a, wrote) = add_scalar(&mut h, a, 1);
    assert!(wrote, "a unique leaf is written in place");
    let b = h.share(&a);
    let (c, wrote) = add_scalar(&mut h, a, 1);
    assert!(!wrote, "a shared leaf is copied");
    assert_eq!(&*h.ints(&b), &[2, 3, 4]);
    assert_eq!(&*h.ints(&c), &[3, 4, 5]);
    // Once the other handle is gone, `b` is unique again.
    h.release(c);
    let (_b, wrote) = add_scalar(&mut h, b, 1);
    assert!(wrote);
}

#[test]
fn field_of_unique_product_stays_writable() {
    let mut h = Heap::new();
    let a = ints(&mut h, &[1, 2]);
    let b = ints(&mut h, &[3, 4]);
    let p = h.prod([a, b]);
    let f = h.field(p, 0);
    let (_, wrote) = add_scalar(&mut h, f, 1);
    assert!(wrote, "the product was consumed, so its field is unique");

    let a = ints(&mut h, &[1, 2]);
    let b = ints(&mut h, &[3, 4]);
    let p = h.prod([a, b]);
    let keep = h.share(&p);
    let f = h.field(p, 0);
    let (_, wrote) = add_scalar(&mut h, f, 1);
    assert!(!wrote, "the product is still held, so its field is shared");
    assert_eq!(h.show_row(&keep, 0), "(1, 3)", "the held product did not change");
}

#[test]
fn an_arc_column_is_writable_only_when_held_alone() {
    let mut h = Heap::new();
    let col = Arc::new(ColData::i64(vec![1, 2]));
    let shared = h.leaf(col.clone());
    let (_, wrote) = add_scalar(&mut h, shared, 1);
    assert!(!wrote);
    h.reset();
    let unique = h.leaf(col);
    assert_eq!(&*h.ints(&unique), &[1, 2]);
    let (result, wrote) = add_scalar(&mut h, unique, 1);
    assert!(wrote);
    assert_eq!(&*h.ints(&result), &[2, 3]);
}

#[test]
fn empty_values_have_zero_rows_and_gather() {
    let mut h = Heap::new();
    let text = Shape::List(Box::new(Shape::Int));
    let shape = Shape::Sum(vec![Shape::Unit, Shape::Prod(vec![Shape::Int, text.clone()]), text]);
    let e = h.empty(&shape);
    assert_eq!(h.rows(&e), 0);
    assert_eq!(h.headers(), 8);
    assert_eq!(h.shape(&e), shape);
    assert_eq!(h.sh(&e).lane(2).elem().unwrap().leaf(), Some(Kind::Int));
    let g = h.gather(&[&e], &[], &[]);
    assert_eq!(h.rows(&g), 0);
}

#[test]
fn lanes_hydrate_a_value_without_copying() {
    // One buffer of words: an Int column of 3, then Text row ends (3), then 11 bytes of text.
    let mut words = vec![0i64; 3 + 3 + 2];
    words[0..3].copy_from_slice(&[10, 20, 30]);
    words[3..6].copy_from_slice(&[5, 5, 11]);
    let bytes: &mut [u8] = bytemuck::cast_slice_mut(&mut words[6..8]);
    bytes[..11].copy_from_slice(b"helloworld!");
    let ptr = words.as_ptr();
    let ints_l = parcel_lane(&words[..3], Kind::Int, 0, Width::W8, 3);
    let ends_l = parcel_lane(&words[3..6], Kind::Int, 0, Width::W8, 3);
    let bytes_l = parcel_lane(&words[6..], Kind::Int, 0, Width::W1, 11);
    let mut h = Heap::new();
    let n = h.leaf(ints_l);
    let b = h.leaf(bytes_l);
    let t = h.list(BoundsIn::Ends(ends_l.into()), b);
    let v = h.prod([n, t]);
    let x = h.share(&v);
    let f = h.field(x, 0);
    assert_eq!(h.ints(&f).as_ptr(), ptr, "the leaf reads the input buffer itself");
    h.release(f);
    assert_eq!(h.show_row(&v, 0), "(10, [104, 101, 108, 108, 111])");
    assert_eq!(h.show_row(&v, 1), "(20, [])");
    assert_eq!(h.show_row(&v, 2), "(30, [119, 111, 114, 108, 100, 33])");
}

#[test]
fn a_borrowed_lane_is_never_written() {
    let words = vec![1i64, 2, 3, 4];
    {
        // Lanes are read-only, and may share words.
        let a = parcel_lane(&words[..2], Kind::Int, 0, Width::W8, 2);
        let b = parcel_lane(&words[1..], Kind::Int, 0, Width::W8, 3);
        let mut h = Heap::new();
        let a = h.leaf(a);
        let b = h.leaf(b);
        let (a, wrote) = add_scalar(&mut h, a, 10);
        assert!(!wrote, "a lane held alone is still not written: the result is a new column");
        assert_eq!(&*h.ints(&a), &[11, 12]);
        assert_eq!(&*h.ints(&b), &[2, 3, 4]);
        h.release(a);
        h.release(b);
    }
    assert_eq!(words, vec![1, 2, 3, 4]);
}

mod eval_tests {
    use crate::flat::col::ColData;
    use crate::{Builder, Graph, Op, NumOp, ArithOp, BinOp, BitOp, CmpOp};
    use crate::flat::heap::{BoundsIn, Heap, V};
    use crate::flat::inspect::Plain;
    use crate::{HostOp, Red, Scalar};

    /// A host kernel for the tests: its declared shapes and its function on columns.
    struct K { name: &'static str, input: crate::Shape, output: crate::Shape, f: fn(&mut Heap<'_>, crate::Handle) -> crate::Handle }
    impl crate::HostKernel for K {
        fn name(&self) -> &str { self.name }
        fn input(&self) -> &crate::Shape { &self.input }
        fn output(&self) -> &crate::Shape { &self.output }
        fn eval(&self, h: &mut Heap<'_>, x: crate::Handle) -> crate::Handle { (self.f)(h, x) }
    }

    /// Host kernels for the tests: a float function, an integer one, and one over a pair.
    fn sqrt() -> K {
        K { name: "f64:sqrt", input: crate::Shape::Float, output: crate::Shape::Float, f: |h, x| {
            let out = h.floats(&x).iter().map(|v| v.sqrt()).collect();
            h.release(x);
            h.f64(out)
        } }
    }
    fn bit_length() -> K {
        K { name: "bit_length", input: crate::Shape::Int, output: crate::Shape::Int, f: |h, x| {
            let out = h.ints(&x).iter().map(|&v| 64 - (v as u64).leading_zeros() as i64).collect();
            h.release(x);
            h.i64(out)
        } }
    }
    fn pow() -> K {
        let f = crate::Shape::Float;
        K { name: "f64:pow", input: crate::Shape::Prod(vec![f.clone(), f.clone()]), output: f, f: |h, x| {
            let (a, b) = h.unpair(x);
            let out = h.floats(&a).iter().zip(h.floats(&b)).map(|(a,b)| a.powf(*b)).collect();
            h.release(a);
            h.release(b);
            h.f64(out)
        } }
    }

    /// A program calls host kernels on whole columns, through a route, and on no rows.
    #[test]
    fn call_runs_host_kernels() {
        use std::sync::Arc;
        let one = |k: Arc<dyn crate::HostKernel>| { let mut b = Builder::<NumOp>::default(); let i = b.input(); let c = b.add(NumOp::Host(HostOp(k)), vec![i]); b.finish(c) };
        let mut h = Heap::new();
        let x = h.leaf(ColData::f64(vec![4.0, 9.0, 2.25]));
        let out = h.eval(&one(Arc::new(sqrt())), x).unwrap();
        assert_eq!(h.floats(&out), &[2.0, 3.0, 1.5]);
        let x = h.leaf(ColData::i64(vec![0, 1, 255, 256]));
        let out = h.eval(&one(Arc::new(bit_length())), x).unwrap();
        assert_eq!(&*h.ints(&out), &[0, 1, 8, 9]);
        // A pair, gathered (so a route), its rows reordered.
        let (a, b) = (h.leaf(ColData::f64(vec![2.0, 3.0])), h.leaf(ColData::f64(vec![3.0, 2.0])));
        let pair = h.prod([a, b]);
        let routed = h.gather(&[&pair], &[0, 0, 0], &[1, 0, 1]);
        h.release(pair);
        let out = h.eval(&one(Arc::new(pow())), routed).unwrap();
        assert_eq!(h.floats(&out), &[9.0, 8.0, 9.0]);
        let x = h.leaf(ColData::f64(Vec::new()));
        let out = h.eval(&one(Arc::new(sqrt())), x).unwrap();
        assert_eq!(h.rows(&out), 0);
        // A routed list inside a pair: the kernel reads its row ends as a plain list.
        let e = h.leaf(ColData::u8(b"abcdef".to_vec()));
        let words = h.list(BoundsIn::Ends(ColData::i64(vec![2, 3, 6]).into()), e);
        let routed = h.gather(&[&words], &[0, 0], &[2, 0]);
        h.release(words);
        let k = h.leaf(ColData::i64(vec![1, 2]));
        let x = h.prod([routed, k]);
        let out = h.eval(&one(Arc::new(lens())), x).unwrap();
        assert_eq!(&*h.ints(&out), &[3, 2]);
    }

    /// Each row's length of the list in the pair's first field.
    fn lens() -> K {
        let i = crate::Shape::Int;
        K { name: "lens", input: crate::Shape::Prod(vec![crate::Shape::List(Box::new(i.clone())), i.clone()]), output: i, f: |h, x| {
            let (list, other) = h.unpair(x);
            let (part, elems) = h.split_list(list);
            h.release(other);
            h.release(elems);
            let mut start = 0;
            h.i64(part.ends().map(|end| (end - std::mem::replace(&mut start, end)) as i64).collect())
        } }
    }

    /// A call is typed from the kernel's declared shapes: a wrong input is a shape error, and zero
    /// rows give the declared output without calling the kernel.
    #[test]
    fn call_is_typed_from_declared_shapes() {
        use crate::Shape;
        use std::sync::Arc;
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let c = b.add(NumOp::Host(HostOp(Arc::new(K { name: "never", input: crate::Shape::Int, output: crate::Shape::Float, f: |_, _| panic!("called") }))), vec![i]);
        let p = b.finish(c);
        assert_eq!(crate::shape_of(&p, &Shape::Int).unwrap(), Shape::Float);
        assert!(crate::shape_of(&p, &Shape::Float).is_err());
    }

    #[test]
    fn graph_calls_the_supplied_kernel() {
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let x = b.add(NumOp::Host(HostOp(std::sync::Arc::new(bit_length()))), vec![i]);
        let mut h = Heap::new();
        let input = h.i64(vec![1, 7, 8]);
        let out = h.eval(&b.finish(x), input).unwrap();
        assert_eq!(&*h.ints(&out), &[1, 3, 4]);
    }

    /// Import borrows native columns and reads like an independent frame copy.
    #[test]
    fn import_borrows_and_reads_as_the_copy() {
        use crate::columns as col;
        let text = |rows: &[&str]| {
            let (mut ends, mut bytes) = (Vec::new(), Vec::new());
            for r in rows { bytes.extend_from_slice(r.as_bytes()); ends.push(bytes.len()); }
            col::list(ends, col::bytes(bytes))
        };
        let values = vec![
            col::ints(vec![3, -1, 7]),
            col::floats(vec![1.5, -0.0, f64::NAN]),
            text(&["ab", "", "abc"]),
            col::prod(vec![col::ints(vec![1, 2]), text(&["x", "yz"])]),
            col::stride(2, 3, col::ints(vec![1, 2, 3, 4, 5, 6])),
            col::sum(vec![1, 0, 1], vec![col::ints(vec![9]), text(&["p", "q"])]),
            col::sum(vec![0, 0], vec![col::ints(vec![4, 5]), col::ints(Vec::new())]),
        ];
        for v in &values {
            let copy = crate::ValidatedValue::copy_from(&v.encoded().unwrap(), col::LIMITS).unwrap();
            let (mut a, mut b) = (Heap::new(), Heap::new());
            let x = v.import(&mut a);
            let y = copy.import(&mut b);
            assert_eq!(a.plain(&x), b.plain(&y), "{v:?}");
        }
        // The leaf is the corgi column itself (values that need words, which borrow as `i64`).
        let v = col::ints(vec![5, 6, 1 << 40]);
        let std::borrow::Cow::Borrowed(xs) = v.root().ints() else { panic!("expected a borrowed lane") };
        let ptr = xs.as_ptr();
        let mut h = Heap::new();
        let x = v.import(&mut h);
        assert_eq!(h.ints(&x).as_ptr(), ptr);
    }

    /// Row ends stored as bytes, as `Heap::list` accepts them, sort and group like any others.
    #[test]
    fn byte_row_ends_sort_and_group() {
        let mut h = Heap::new();
        let e = h.leaf(ColData::i64(vec![3, 1, 2, 2, 2, 2]));
        let v = h.list(BoundsIn::Ends(ColData::u8(vec![2, 4, 6]).into()), e);
        let (perm, _) = h.sort_rows(&v, crate::flat::heap::Ends::wide(&[3]));
        assert_eq!(perm, vec![1, 2, 0]);
        let s = h.gather(&[&v], &[0, 0, 0], &perm);
        assert_eq!(h.group_bounds(&s), vec![2, 3]);
    }

    /// A row a route misses shows as its type's default.
    #[test]
    fn show_row_reads_a_miss_as_default() {
        let mut h = Heap::new();
        let v = list(&mut h, &[&[1, 2], &[3]]);
        let at = h.leaf(ColData::i64(vec![-1, 1]));
        let r = h.route_to(&v, &at);
        assert_eq!(h.show_row(&r, 0), "[]");
        assert_eq!(h.show_row(&r, 1), "[3]");
    }

    fn list(h: &mut Heap, rows: &[&[i64]]) -> V {
        let (mut ends, mut xs) = (Vec::new(), Vec::new());
        for r in rows { xs.extend_from_slice(r); ends.push(xs.len() as i64); }
        let e = h.leaf(ColData::i64(xs));
        h.list(BoundsIn::Ends(ColData::i64(ends).into()), e)
    }

    /// A route's positions take the width the base's rows need, with room for the miss: one byte
    /// for a base of three rows, however many rows the route has.
    #[test]
    fn route_positions_are_narrow() {
        let mut h = Heap::new();
        let base = list(&mut h, &[&[1, 2, 3], &[], &[10, 20]]);
        let at: Vec<usize> = (0..10_000).map(|i| if i % 7 == 0 { usize::MAX } else { i % 3 }).collect();
        let routed = h.gather_rows(&base, &at);
        let crate::flat::heap::NodeKind::Select { positions, .. } = h.header(&routed).kind else { panic!("the list is a route") };
        let crate::flat::col::ColRef::Int(r) = h.positions(positions) else { panic!("positions are a column") };
        assert_eq!((r.base, r.offs.width()), (0, crate::flat::col::Width::W1));
        assert_eq!(r.len(), 10_000);
        h.release(routed);
        h.release(base);
    }

    /// `input map (x -> ((x, 3) mul, 1) add)`
    fn map_affine() -> Graph<NumOp> {
        let mut body = Builder::<NumOp>::default();
        let x = body.input();
        let m = body.add(ArithOp::BinImm(BinOp::Mul, Scalar::Int(3)), vec![x]);
        let a = body.add(ArithOp::BinImm(BinOp::Add, Scalar::Int(1)), vec![m]);
        let body = body.finish(a);
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let o = b.add(Op::MapList(Box::new(body)), vec![i]);
        b.finish(o)
    }

    #[test]
    fn map_writes_a_unique_list_in_place() {
        let mut h = Heap::new();
        let v = list(&mut h, &[&[1, 2], &[], &[3]]);
        // The elements' offsets, where they are (`ints` would read narrow offsets as a copy).
        let offs = |h: &Heap, e: &V| match h.int_col(e) { crate::flat::col::ColRef::Int(r) => r.offs.as_ptr(), _ => panic!("a frame") };
        let before = { let s = h.share(&v); let e = h.elems(s); let p = offs(&h, &e); h.release(e); p };
        let out = h.eval(&map_affine(), v).unwrap();
        assert_eq!(h.plain(&out), Plain::List(vec![2, 2, 3], Box::new(Plain::Ints(vec![4, 7, 10]))));
        let e = h.elems(out);
        assert_eq!(offs(&h, &e), before, "the elements were written where they were");
    }

    #[test]
    fn map_leaves_a_shared_list_alone() {
        let mut h = Heap::new();
        let v = list(&mut h, &[&[1, 2], &[], &[3]]);
        let keep = h.share(&v);
        let out = h.eval(&map_affine(), v).unwrap();
        assert_eq!(h.plain(&out), Plain::List(vec![2, 2, 3], Box::new(Plain::Ints(vec![4, 7, 10]))));
        assert_eq!(h.plain(&keep), Plain::List(vec![2, 2, 3], Box::new(Plain::Ints(vec![1, 2, 3]))));
    }

    #[test]
    fn a_pair_read_twice() {
        // let (a, b) = input in ((a, b) add, (a, b) mul)
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let x = b.add(Op::Field(0), vec![i]);
        let y = b.add(Op::Field(1), vec![i]);
        let p = b.tuple(vec![x, y]);
        let s = b.add(ArithOp::Bin(BinOp::Add), vec![p]);
        let q = b.tuple(vec![x, y]);
        let m = b.add(ArithOp::Bin(BinOp::Mul), vec![q]);
        let o = b.tuple(vec![s, m]);
        let prog = b.finish(o);
        let mut h = Heap::new();
        let a = h.leaf(ColData::i64(vec![1, 2, 3]));
        let c = h.leaf(ColData::i64(vec![10, 20, 30]));
        let v = h.prod([a, c]);
        let out = h.eval(&prog, v).unwrap();
        assert_eq!(h.plain(&out), Plain::Tuple(vec![Plain::Ints(vec![11, 22, 33]), Plain::Ints(vec![10, 40, 90])]));
    }

    #[test]
    fn fold_add_and_len() {
        // (input fold_add, input len)
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let f = b.add(ArithOp::Reduce(Red::Add), vec![i]);
        let l = b.add(Op::Len, vec![i]);
        let o = b.tuple(vec![f, l]);
        let prog = b.finish(o);
        let mut h = Heap::new();
        let v = list(&mut h, &[&[1, 2], &[], &[3, 4, 5]]);
        let out = h.eval(&prog, v).unwrap();
        assert_eq!(h.plain(&out), Plain::Tuple(vec![Plain::Ints(vec![3, 0, 12]), Plain::Ints(vec![2, 0, 3])]));
    }

    /// `let (s, xs) = input in (s, xs) fold ((acc, x) -> (acc, x) add)`
    fn fold_sum() -> Graph<NumOp> {
        let mut body = Builder::<NumOp>::default();
        let p = body.input();
        let o = body.add(ArithOp::Bin(BinOp::Add), vec![p]);
        let body = body.finish(o);
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let o = b.add(Op::Fold(Box::new(body)), vec![i]);
        b.finish(o)
    }

    /// `(s, xs) fold ((acc, x) -> ((acc.0, x) add, (acc.1, 1) add))`: a sum and a count.
    fn fold_sum_count() -> Graph<NumOp> {
        let mut body = Builder::<NumOp>::default();
        let p = body.input();
        let acc = body.add(Op::Field(0), vec![p]);
        let x = body.add(Op::Field(1), vec![p]);
        let a0 = body.add(Op::Field(0), vec![acc]);
        let a1 = body.add(Op::Field(1), vec![acc]);
        let t = body.tuple(vec![a0, x]);
        let s = body.add(ArithOp::Bin(BinOp::Add), vec![t]);
        let c = body.add(ArithOp::BinImm(BinOp::Add, Scalar::Int(1)), vec![a1]);
        let o = body.tuple(vec![s, c]);
        let body = body.finish(o);
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let o = b.add(Op::Fold(Box::new(body)), vec![i]);
        b.finish(o)
    }

    /// For each time in a list of distinct two-lane times, how many others are below it in the
    /// partial order (zero for a minimal time), with memory linear in the list:
    /// `(x, x) cap_list map ((ts, t) -> ((t, 0), ts) fold (((t, c), u) -> (t, c + (u <= t and u != t))))`.
    /// Each time gets the whole list by `cap_list`, a route to one shared row, which the fold reads
    /// in place. `LATTICE_N` sets the list's length, for measuring.
    #[test]
    fn times_below_each_time_in_linear_memory() {
        use crate::Pred;
        let body2 = {
            let mut b = Builder::<NumOp>::default();
            let p = b.input();
            let (s, u) = (b.add(Op::Field(0), vec![p]), b.add(Op::Field(1), vec![p]));
            let (t, c) = (b.add(Op::Field(0), vec![s]), b.add(Op::Field(1), vec![s]));
            let (ta, tb, ua, ub) = (b.add(Op::Field(0), vec![t]), b.add(Op::Field(1), vec![t]), b.add(Op::Field(0), vec![u]), b.add(Op::Field(1), vec![u]));
            let (pa, pb, pn) = (b.tuple(vec![ua, ta]), b.tuple(vec![ub, tb]), b.tuple(vec![u, t]));
            let (la, lb, ne) = (b.add(CmpOp::Rel(Pred::Le), vec![pa]), b.add(CmpOp::Rel(Pred::Le), vec![pb]), b.add(CmpOp::Rel(Pred::Ne), vec![pn]));
            let ab = b.tuple(vec![la, lb]);
            let m1 = b.add(ArithOp::Bits(BitOp::And), vec![ab]);
            let m1n = b.tuple(vec![m1, ne]);
            let m = b.add(ArithOp::Bits(BitOp::And), vec![m1n]);
            let cm = b.tuple(vec![c, m]);
            let c2 = b.add(ArithOp::Bin(BinOp::Add), vec![cm]);
            let o = b.tuple(vec![t, c2]);
            b.finish(o)
        };
        let body1 = {
            let mut b = Builder::<NumOp>::default();
            let e = b.input();
            let (ts, t) = (b.add(Op::Field(0), vec![e]), b.add(Op::Field(1), vec![e]));
            let a = b.add(Op::Field(0), vec![t]);
            let z = b.add(ArithOp::BinImm(BinOp::Mul, Scalar::Int(0)), vec![a]);
            let seed = b.tuple(vec![t, z]);
            let fi = b.tuple(vec![seed, ts]);
            let r = b.add(Op::Fold(Box::new(body2)), vec![fi]);
            let o = b.add(Op::Field(1), vec![r]);
            b.finish(o)
        };
        let prog = {
            let mut b = Builder::<NumOp>::default();
            let i = b.input();
            let p = b.tuple(vec![i, i]);
            let c = b.add(Op::CapList, vec![p]);
            let o = b.add(Op::MapList(Box::new(body1)), vec![c]);
            b.finish(o)
        };
        let n: usize = std::env::var("LATTICE_N").ok().and_then(|s| s.parse().ok()).unwrap_or(300);
        // Distinct times: a grid walk with some incomparable pairs.
        let mut r = 0x2545_f491_4f6c_dd1du64;
        let mut seen = std::collections::HashSet::new();
        let mut times = Vec::new();
        while times.len() < n {
            r ^= r << 13; r ^= r >> 7; r ^= r << 17;
            let t = ((r % 1000) as i64, ((r >> 20) % 1000) as i64);
            if seen.insert(t) { times.push(t); }
        }
        let mut h = Heap::new();
        let a = h.leaf(ColData::i64(times.iter().map(|t| t.0).collect()));
        let bl = h.leaf(ColData::i64(times.iter().map(|t| t.1).collect()));
        let e = h.prod([a, bl]);
        let x = h.list(BoundsIn::Ends(ColData::i64(vec![n as i64]).into()), e);
        let out = h.eval(&prog, x).unwrap();
        let Plain::List(_, counts) = h.plain(&out) else { panic!("a list expected") };
        if n <= 2000 {
            let expect: Vec<i64> = times.iter().map(|t| times.iter().filter(|u| u.0 <= t.0 && u.1 <= t.1 && *u != t).count() as i64).collect();
            assert_eq!(*counts, Plain::Ints(expect));
        }
    }

    /// A fold and a scan over a routed list (rows that share base rows, and misses) read the base
    /// list in place: the route is still a route afterwards, as `cap_list` leaves it for a list
    /// shared by every row.
    #[test]
    fn fold_reads_a_routed_list_in_place() {
        // `(s, xs) foldscan ((acc, x) -> ((acc, x) add, (acc, x) add))`: running sums.
        let scan = {
            let mut body = Builder::<NumOp>::default();
            let p = body.input();
            let s = body.add(ArithOp::Bin(BinOp::Add), vec![p]);
            let o = body.tuple(vec![s, s]);
            let body = body.finish(o);
            let mut b = Builder::<NumOp>::default();
            let i = b.input();
            let o = b.add(Op::FoldScan(Box::new(body)), vec![i]);
            b.finish(o)
        };
        for prog in [fold_sum(), scan] {
            let mut h = Heap::new();
            let base = list(&mut h, &[&[1, 2, 3], &[], &[10, 20]]);
            // Rows: base rows 0, 2, a miss, 0, 1, 2.
            let routed = h.gather_rows(&base, &[0, 2, usize::MAX, 0, 1, 2]);
            assert!(matches!(h.header(&routed).kind, crate::flat::heap::NodeKind::Select { .. }), "the list is a route");
            let held = h.share(&routed);
            let seed = h.leaf(ColData::i64(vec![100, 200, 300, 400, 500, 600]));
            let v = h.prod([seed, routed]);
            let out = h.eval(&prog, v).unwrap();
            assert!(matches!(h.header(&held).kind, crate::flat::heap::NodeKind::Select { .. }), "the fold resolved the route");
            match h.plain(&out) {
                Plain::Ints(s) => assert_eq!(s, vec![106, 230, 300, 406, 500, 630]),
                Plain::Tuple(f) => {
                    assert_eq!(f[0], Plain::Ints(vec![106, 230, 300, 406, 500, 630]));
                    assert_eq!(f[1], Plain::List(vec![3, 5, 5, 8, 8, 10], Box::new(Plain::Ints(vec![101, 103, 106, 210, 230, 401, 403, 406, 610, 630]))));
                }
                p => panic!("unexpected {p:?}"),
            }
        }
    }

    #[test]
    fn fold_rows_of_different_lengths() {
        let mut h = Heap::new();
        let seed = h.leaf(ColData::i64(vec![10, 20, 30, 40]));
        let xs = list(&mut h, &[&[1, 2], &[], &[3, 4, 5], &[7]]);
        let v = h.prod([seed, xs]);
        let out = h.eval(&fold_sum(), v).unwrap();
        assert_eq!(h.plain(&out), Plain::Ints(vec![13, 20, 42, 47]));
    }

    #[test]
    fn fold_with_a_pair_state() {
        let mut h = Heap::new();
        let s0 = h.leaf(ColData::i64(vec![0, 0, 0]));
        let s1 = h.leaf(ColData::i64(vec![100, 200, 300]));
        let seed = h.prod([s0, s1]);
        let xs = list(&mut h, &[&[5], &[1, 2, 3, 4], &[]]);
        let v = h.prod([seed, xs]);
        let out = h.eval(&fold_sum_count(), v).unwrap();
        assert_eq!(h.plain(&out), Plain::Tuple(vec![Plain::Ints(vec![5, 10, 0]), Plain::Ints(vec![101, 204, 300])]));
    }

    #[test]
    fn fold_rows_all_one_length() {
        let mut h = Heap::new();
        let seed = h.leaf(ColData::i64(vec![1, 2]));
        let xs = list(&mut h, &[&[1, 1], &[2, 2]]);
        let v = h.prod([seed, xs]);
        let out = h.eval(&fold_sum(), v).unwrap();
        assert_eq!(h.plain(&out), Plain::Ints(vec![3, 6]));
    }

    #[test]
    fn a_map_body_inside_a_longer_program() {
        // (input map (x -> (x, x) mul), input len): the body reads its input twice, and runs
        // while the outer program still has steps left to count.
        let mut body = Builder::<NumOp>::default();
        let x = body.input();
        let p = body.tuple(vec![x, x]);
        let m = body.add(ArithOp::Bin(BinOp::Mul), vec![p]);
        let body = body.finish(m);
        let mut b = Builder::<NumOp>::default();
        let i = b.input();
        let sq = b.add(Op::MapList(Box::new(body)), vec![i]);
        let l = b.add(Op::Len, vec![i]);
        let o = b.tuple(vec![sq, l]);
        let prog = b.finish(o);
        let mut h = Heap::new();
        let v = list(&mut h, &[&[1, 2], &[3]]);
        let out = h.eval(&prog, v).unwrap();
        assert_eq!(h.plain(&out), Plain::Tuple(vec![
            Plain::List(vec![2, 3], Box::new(Plain::Ints(vec![1, 4, 9]))),
            Plain::Ints(vec![2, 1]),
        ]));
    }
}

/// A gather reads an affine leaf at its storage, so a column it shares stays affine: a sum's
/// constant tags, read as a leaf (as `unweave` does), keep the sum's one-lane fast path.
#[test]
fn gather_leaves_shared_affine_columns_alone() {
    let mut h = Heap::new();
    let lane = h.leaf(crate::flat::col::ColData::i64(vec![7, 8, 9]));
    let s = h.sum(TagsIn::Const { tag: 0, rows: 3 }, [lane]);
    let crate::flat::heap::NodeKind::Sum { tags, .. } = h.header(&s).kind else { panic!() };
    let t = h.leaf_on(tags);
    let other = h.leaf(crate::flat::col::ColData::i64(vec![5]));
    // Two sources, so the constant fast path does not apply and the tag leaf is read in place.
    let g = h.gather(&[&t, &other], &[0, 1, 0], &[2, 0, 1]);
    assert_eq!(&*h.ints(&g), &[0, 5, 0]);
    assert_eq!(h.const_tag(s.id()), Some(0), "the sum's tags stay affine");
}

/// Random values of random shapes for the sort: leaves at each storage, products, sums, lists of
/// leaves and lists of anything, empty rows and repeats included.
mod sort_random {
    use crate::flat::col::ColData;
    use crate::flat::heap::{Ends, Heap, TagsIn, V};

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
        fn below(&mut self, k: u64) -> u64 { self.next() % k }
    }

    #[derive(Clone, Debug)]
    enum Sh { Int, Byte, Float, Const, Prod(Vec<Sh>), Sum(Vec<Sh>), List(Box<Sh>) }

    fn shape(r: &mut Rng, depth: u32) -> Sh {
        let leaf = |r: &mut Rng| match r.below(4) { 0 => Sh::Int, 1 => Sh::Byte, 2 => Sh::Float, _ => Sh::Const };
        if depth == 0 { return leaf(r); }
        match r.below(6) {
            0 | 1 => leaf(r),
            2 => Sh::Prod((0..r.below(4)).map(|_| shape(r, depth - 1)).collect()),
            3 => Sh::Sum((0..2 + r.below(2)).map(|_| shape(r, depth - 1)).collect()),
            _ => Sh::List(Box::new(shape(r, depth - 1))),
        }
    }

    fn value(h: &mut Heap, r: &mut Rng, sh: &Sh, n: usize) -> V {
        match sh {
            Sh::Int => h.leaf(ColData::i64((0..n).map(|_| r.below(5) as i64 - 2).collect())),
            Sh::Byte => h.leaf(ColData::u8((0..n).map(|_| r.below(4) as u8).collect())),
            Sh::Float => h.leaf(ColData::f64((0..n).map(|_| [-0.5, 0.0, 1.5, f64::INFINITY][r.below(4) as usize]).collect())),
            Sh::Const => h.leaf(ColData::i64(vec![7; n])),
            Sh::Prod(fs) if fs.is_empty() => h.unit(n),
            Sh::Prod(fs) => { let vs: Vec<V> = fs.iter().map(|f| value(h, r, f, n)).collect(); h.prod(vs) }
            Sh::Sum(ls) => {
                let tags: Vec<u8> = (0..n).map(|_| r.below(ls.len() as u64) as u8).collect();
                let mut count = vec![0i64; ls.len()];
                let offs: Vec<i64> = tags.iter().map(|&t| { count[t as usize] += 1; count[t as usize] - 1 }).collect();
                let lanes: Vec<V> = ls.iter().zip(&count).map(|(l, &c)| value(h, r, l, c as usize)).collect();
                h.sum(TagsIn::Column { tags, offs }, lanes)
            }
            Sh::List(e) => {
                let mut ends = Vec::with_capacity(n);
                let mut total = 0;
                for _ in 0..n { total += if r.below(8) == 0 { r.below(20) } else { r.below(4) } as usize; ends.push(total); }
                let elems = value(h, r, e, total);
                h.list_with(ends, elems)
            }
        }
    }

    /// Find against `signs`: each needle's bounds in a sorted haystack are the counts of rows
    /// below it and at or below it, for leaves (searched directly) and anything else (in lockstep).
    #[test]
    fn find_agrees_with_structural_comparison() {
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        for case in 0..200 {
            let sh = shape(&mut r, 2);
            let (n, k) = (1 + r.below(30) as usize, 1 + r.below(10) as usize);
            let mut h = Heap::new();
            let hay = value(&mut h, &mut r, &sh, n);
            let (perm, _) = h.sort_rows(&hay, Ends::wide(&[n as i64]));
            let sorted = h.gather(&[&hay], &vec![0; n], &perm);
            let picks: Vec<usize> = (0..k).map(|_| r.below(n as u64) as usize).collect();
            let fresh = value(&mut h, &mut r, &sh, k);
            // Needles: some rows of the haystack, some fresh rows.
            let needles = h.gather(&[&hay, &fresh], &(0..k).map(|i| i % 2).collect::<Vec<_>>(), &(0..k).map(|i| if i % 2 == 0 { picks[i] } else { i }).collect::<Vec<_>>());
            let expect: Vec<(i64, i64)> = (0..k).map(|i| {
                let s = h.signs(needles.id(), sorted.id(), &vec![i; n], &(0..n).collect::<Vec<_>>());
                (s.iter().filter(|&&x| x > 0).count() as i64, s.iter().filter(|&&x| x >= 0).count() as i64)
            }).collect();
            let (nl, hl) = (h.list_with(vec![k], needles), h.list_with(vec![n], sorted));
            let x = h.prod([nl, hl]);
            let out = h.find(x);
            let crate::flat::inspect::Plain::List(_, pair) = h.plain(&out) else { panic!() };
            let crate::flat::inspect::Plain::Tuple(fields) = *pair else { panic!() };
            let (crate::flat::inspect::Plain::Ints(lo), crate::flat::inspect::Plain::Ints(hi)) = (&fields[0], &fields[1]) else { panic!() };
            let got: Vec<(i64, i64)> = lo.iter().copied().zip(hi.iter().copied()).collect();
            assert_eq!(got, expect, "case {case} {sh:?}");
        }
    }

    /// The survey against a merge by `signs`, one pair at a time: the same maximal runs, for
    /// sides of different sizes, some rows shared and some not.
    #[test]
    fn survey_agrees_with_structural_comparison() {
        use crate::Run;
        let mut r = Rng(0x1234_5678_9abc_def1);
        for case in 0..400 {
            let sh = shape(&mut r, 3);
            let (n, m) = (r.below(40) as usize, r.below(40) as usize);
            let mut h = Heap::new();
            let sorted = |h: &mut Heap, v: V, n: usize| { let (perm, _) = h.sort_rows(&v, Ends::wide(&[n as i64])); h.gather(&[&v], &vec![0; n], &perm) };
            let x = value(&mut h, &mut r, &sh, n);
            let fresh = value(&mut h, &mut r, &sh, m);
            // The second side: some rows of the first, some fresh.
            let y = h.gather(&[&x, &fresh], &(0..m).map(|i| if n > 0 && i % 2 == 0 { 0 } else { 1 }).collect::<Vec<_>>(), &(0..m).map(|i| if n > 0 && i % 2 == 0 { r.below(n as u64) as usize } else { i }).collect::<Vec<_>>());
            let (a, b) = (sorted(&mut h, x, n), sorted(&mut h, y, m));
            let cmp = |h: &mut Heap, p: &V, i: usize, q: &V, j: usize| h.signs(p.id(), q.id(), &[i], &[j])[0];
            let (mut i, mut j, mut expect) = (0, 0, Vec::new());
            while i < n || j < m {
                if j == m { expect.push(Run::A(i, n)); break; }
                if i == n { expect.push(Run::B(j, m)); break; }
                let s = cmp(&mut h, &a, i, &b, j);
                let (si, sj) = (i, j);
                if s < 0 { while i < n && cmp(&mut h, &a, i, &b, j) < 0 { i += 1; } expect.push(Run::A(si, i)); }
                else if s > 0 { while j < m && cmp(&mut h, &a, i, &b, j) > 0 { j += 1; } expect.push(Run::B(sj, j)); }
                else {
                    while i < n && cmp(&mut h, &a, i, &a, si) == 0 { i += 1; }
                    while j < m && cmp(&mut h, &b, j, &a, si) == 0 { j += 1; }
                    expect.push(Run::Both(si, i, sj, j));
                }
            }
            assert_eq!(h.survey(&a, &b), expect, "case {case} {sh:?} ({n} against {m})");
        }
    }

    fn model(h: &Heap, v: &V) -> Vec<review::Val> {
        (0..h.rows(v)).map(|r| review::val(h, v.0, r)).collect()
    }

    fn compare_at(x: &[review::Val], i: usize, y: &[review::Val], j: usize) -> std::cmp::Ordering {
        x[i].cmp(&y[j])
    }

    /// A two-pointer walk over plain Rust rows, finding each class by scanning.
    fn naive_groups(a: &[review::Val], b: &[review::Val]) -> Vec<crate::Run> {
        use crate::Run;
        use std::cmp::Ordering;
        let (na, nb) = (a.len(), b.len());
        let (mut i, mut j) = (0, 0);
        let mut out = Vec::new();
        while i < na && j < nb {
            match compare_at(a, i, b, j) {
                Ordering::Less => {
                    let s = i;
                    while i < na && compare_at(a, i, b, j) == Ordering::Less {
                        i += 1;
                    }
                    out.push(Run::A(s, i));
                }
                Ordering::Greater => {
                    let s = j;
                    while j < nb && compare_at(b, j, a, i) == Ordering::Less {
                        j += 1;
                    }
                    out.push(Run::B(s, j));
                }
                Ordering::Equal => {
                    let (si, sj) = (i, j);
                    while i < na && compare_at(a, i, b, sj) == Ordering::Equal {
                        i += 1;
                    }
                    while j < nb && compare_at(b, j, a, si) == Ordering::Equal {
                        j += 1;
                    }
                    out.push(Run::Both(si, i, sj, j));
                }
            }
        }
        if i < na {
            out.push(Run::A(i, na));
        }
        if j < nb {
            out.push(Run::B(j, nb));
        }
        out
    }

    /// Compare the survey with a scan of plain Rust rows. Gathering both sides in run
    /// order should give the sorted concatenation, including duplicates.
    fn check_survey_gather(h: &mut Heap, a: &V, b: &V, what: &str) {
        use crate::Run;
        let (mut expected, right) = (model(h, a), model(h, b));
        let runs = h.survey(a, b);
        assert_eq!(runs, naive_groups(&expected, &right), "{what}");
        let common = runs.iter().filter_map(|r| match *r {
            Run::Both(i, j, k, l) => Some(((i, j), (k, l))),
            _ => None,
        });
        assert!(h.survey_items(a, b).intersection().eq(common), "{what}");
        // The same runs as counts.
        let (l, r) = h.survey_counts(a, b);
        let (mut i, mut j) = (0, 0);
        let spans: Vec<_> = l.iter().zip(&r).map(|(&x, &y)| {
            let (x, y) = (x as usize, y as usize);
            (i, j) = (i + x, j + y);
            if y == 0 { Run::A(i - x, i) } else if x == 0 { Run::B(j - y, j) } else { Run::Both(i - x, i, j - y, j) }
        }).collect();
        assert_eq!(spans, runs, "{what}");
        expected.extend(right);
        expected.sort();

        let mut tags = Vec::new();
        let mut rows = Vec::new();
        let mut take = |side, lo, hi| {
            tags.extend(std::iter::repeat_n(side, hi - lo));
            rows.extend(lo..hi);
        };
        for run in runs {
            match run {
                Run::A(i, j) => take(0, i, j),
                Run::B(i, j) => take(1, i, j),
                Run::Both(i, j, k, l) => { take(0, i, j); take(1, k, l); }
            }
        }
        let got = h.gather(&[a, b], &tags, &rows);
        assert_eq!(model(h, &got), expected, "{what}");
    }

    /// Classes of every ratio of sizes, neither side's at row zero, in one survey: runs long and
    /// short, needles that miss on either end, and words repeated past any block.
    #[test]
    fn survey_across_ratios() {
        let mut r = Rng(0x5e1ec7);
        for sizes in [vec![1usize, 3, 9], vec![1, 70, 300], vec![2, 1100, 5000], vec![40, 9000]] {
            for spread in [1u64, 4, 60, 5000] {
                let mut side = |flip: bool| {
                    let (mut class, mut word) = (vec![], vec![]);
                    let mut c = 0;
                    for (i, &n) in sizes.iter().enumerate() { for &m in &sizes[i..] { for swap in [false, true] {
                        let k = if swap != flip { n } else { m };
                        let mut ws: Vec<i64> = (0..k).map(|_| (r.next() % (spread * m as u64)) as i64).collect();
                        ws.sort_unstable();
                        class.extend(vec![c; k]);
                        word.extend(ws);
                        c += 1;
                    } } }
                    (class, word)
                };
                let ((ca, wa), (cb, wb)) = (side(false), side(true));
                let mut h = Heap::new();
                let mut pair = |c: Vec<i64>, w: Vec<i64>| { let (c, w) = (h.i64(c), h.i64(w)); h.prod(vec![c, w]) };
                let (a, b) = (pair(ca, wa), pair(cb, wb));
                check_survey_gather(&mut h, &a, &b, &format!("{sizes:?} spread {spread}"));
                h.release(a);
                h.release(b);
            }
        }
    }

    #[test]
    fn survey_and_gather_with_duplicates() {
        let mut rng = Rng(0xabcd_67ab_cdef_0123);
        for case in 0..400 {
            let sh = shape(&mut rng, 4);
            let mut h = Heap::new();
            let mut side = |h: &mut Heap| {
                let n = rng.below(75) as usize;
                let v = value(h, &mut rng, &sh, n);
                let (perm, _) = h.sort_rows(&v, Ends::wide(&[n as i64]));
                h.gather_rows(&v, &perm)
            };
            let (x, y) = (side(&mut h), side(&mut h));
            check_survey_gather(&mut h, &x, &y, &format!("case {case} {sh:?}"));
        }
    }

    /// Lists of leaves at each storage: empty, short and long rows, many of them prefixes of one
    /// random row, some with another element after, from a few values so that rows tie.
    /// With `wide`, byte elements are held as `i64`, at the same values.
    fn lists(h: &mut Heap, r: &mut Rng, e: &Sh, n: usize, wide: bool) -> V {
        let base: Vec<u64> = (0..300).map(|_| r.below(3)).collect();
        let (mut ends, mut elems) = (Vec::with_capacity(n), Vec::new());
        for _ in 0..n {
            match r.below(4) {
                0 => {}
                1 => { let k = r.below(4); elems.extend((0..k).map(|_| r.below(3))); }
                _ => {
                    elems.extend_from_slice(&base[..r.below(301) as usize]);
                    if r.below(2) == 0 { elems.push(r.below(3)); }
                }
            }
            ends.push(elems.len());
        }
        let leaf = match e {
            Sh::Int => ColData::i64(elems.iter().map(|&x| x as i64 - 1).collect()),
            Sh::Byte if wide => ColData::i64(elems.iter().map(|&x| x as i64).collect()),
            Sh::Byte => ColData::u8(elems.iter().map(|&x| x as u8).collect()),
            _ => ColData::f64(elems.iter().map(|&x| [-0.5, 0.0, 1.5][x as usize]).collect()),
        };
        let leaf = h.leaf(leaf);
        h.list_with(ends, leaf)
    }

    /// Survey and gather rows holding lists of leaves, which compare a row's elements
    /// as one slice: alone, beside an integer on either side, and two lists; read through routes
    /// and flat; and with bytes on one side against the same values as `i64` on the other.
    #[test]
    fn survey_and_gather_lists_of_leaves() {
        let mut r = Rng(0x5eed_1157_0f1e_af00);
        for case in 0..400 {
            let e = [Sh::Int, Sh::Byte, Sh::Float][case % 3].clone();
            let mixed = matches!(e, Sh::Byte) && (case / 48) % 2 == 1;
            let mut h = Heap::new();
            let n = r.below(160) as usize;
            let small = |h: &mut Heap, r: &mut Rng, n| h.leaf(ColData::i64((0..n).map(|_| r.below(3) as i64).collect()));
            let pool = |h: &mut Heap, r: &mut Rng, wide| match (case / 3) % 4 {
                0 => lists(h, r, &e, n, wide),
                1 => { let (l, i) = (lists(h, r, &e, n, wide), small(h, r, n)); h.prod([l, i]) }
                2 => { let (i, l) = (small(h, r, n), lists(h, r, &e, n, wide)); h.prod([i, l]) }
                _ => { let (l, m) = (lists(h, r, &e, n, wide), lists(h, r, &e, n, wide)); h.prod([l, m]) }
            };
            // Mixed, the second side's pool is the first's with its bytes held as `i64`.
            let seed = r.0;
            let pools = [pool(&mut h, &mut r, false), pool(&mut h, &mut Rng(seed), mixed)];
            // Sample the pools with replacement so the inputs can contain ties.
            let mut side = |h: &mut Heap, pool: &V| {
                let k = if n == 0 { 0 } else { r.below(n as u64 + 1) as usize };
                let picks: Vec<usize> = (0..k).map(|_| r.below(n as u64) as usize).collect();
                let v = h.gather_rows(pool, &picks);
                let (perm, _) = h.sort_rows(&v, Ends::wide(&[k as i64]));
                let sorted = h.gather_rows(&v, &perm);
                if case % 2 == 0 { h.flat_all(&sorted); }
                sorted
            };
            let (x, y) = (side(&mut h, &pools[0]), side(&mut h, &pools[1]));
            check_survey_gather(&mut h, &x, &y, &format!("case {case} {e:?} mixed {mixed}"));
        }
    }

    /// Pool `shape` of `n` rows from small domains, so that rows tie on prefixes and repeat
    /// (from DDIR's merge tests): integer pairs; strings with shared prefixes; floats with -0.0,
    /// NaN and infinities; sums of an integer and of a product holding a list; lists of products
    /// holding strings; and a unit beside bytes. Each with an integer last.
    fn survey_pool(h: &mut Heap, r: &mut Rng, shape: usize, n: usize) -> V {
        fn ints(h: &mut Heap, r: &mut Rng, n: usize, k: u64) -> V { h.leaf(ColData::i64((0..n).map(|_| r.below(k) as i64 - 1).collect())) }
        fn list(h: &mut Heap, r: &mut Rng, n: usize, max: u64, elems: &mut dyn FnMut(&mut Heap, &mut Rng, usize) -> V) -> V {
            let mut total = 0;
            let ends: Vec<usize> = (0..n).map(|_| { total += r.below(max + 1) as usize; total }).collect();
            let e = elems(h, r, total);
            h.list_with(ends, e)
        }
        fn bytes(h: &mut Heap, r: &mut Rng, k: usize) -> V { h.leaf(ColData::u8((0..k).map(|_| b'a' + r.below(2) as u8).collect())) }
        let first = match shape {
            0 => ints(h, r, n, 4),
            1 => list(h, r, n, 4, &mut bytes),
            2 => {
                let picks = [0.0, -0.0, 1.5, -2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
                h.leaf(ColData::f64((0..n).map(|_| picks[r.below(picks.len() as u64) as usize]).collect()))
            }
            3 => {
                let tags: Vec<u8> = (0..n).map(|_| r.below(2) as u8).collect();
                let mut count = [0i64; 2];
                let offs: Vec<i64> = tags.iter().map(|&t| { count[t as usize] += 1; count[t as usize] - 1 }).collect();
                let lane0 = h.leaf(ColData::i64((0..count[0]).map(|_| r.below(3) as i64).collect()));
                let (x, l) = (ints(h, r, count[1] as usize, 2), list(h, r, count[1] as usize, 3, &mut |h, r, k| ints(h, r, k, 3)));
                let lane1 = h.prod([x, l]);
                h.sum(TagsIn::Column { tags, offs }, [lane0, lane1])
            }
            4 => list(h, r, n, 3, &mut |h, r, k| { let (x, l) = (ints(h, r, k, 2), list(h, r, k, 2, &mut bytes)); h.prod([x, l]) }),
            _ => { let (u, b) = (h.unit(n), h.leaf(ColData::u8((0..n).map(|_| r.below(3) as u8).collect()))); h.prod([u, b]) }
        };
        let last = ints(h, r, n, 3);
        h.prod([first, last])
    }

    #[test]
    fn survey_and_gather_on_ddir_shapes() {
        let mut r = Rng(0x5eed_1234_dd1e_0001);
        for shape in 0..6 {
            for trial in 0..60 {
                let mut h = Heap::new();
                let p = 1 + r.below(40) as usize;
                let pool = survey_pool(&mut h, &mut r, shape, p);
                let mut side = |h: &mut Heap| {
                    let k = r.below(50) as usize;
                    let picks: Vec<usize> = (0..k).map(|_| r.below(p as u64) as usize).collect();
                    let v = h.gather_rows(&pool, &picks);
                    let (perm, starts) = h.sort_rows(&v, Ends::wide(&[k as i64]));
                    let unique: Vec<_> = perm.iter().zip(starts).filter_map(|(&i, s)| s.then_some(i)).collect();
                    h.gather_copy(&[&v], &vec![0; unique.len()], &unique)
                };
                let (a, b) = (side(&mut h), side(&mut h));
                check_survey_gather(&mut h, &a, &b, &format!("shape {shape} trial {trial}"));
            }
        }
    }

    /// Longer inputs exercise galloping, batches of ties and a shared first field.
    /// The last field mixes bytes and wide integers in two trials out of three.
    #[test]
    fn survey_and_gather_on_long_inputs() {
        let mut r = Rng(0x1de5_ce47_0000_0002);
        let picks = [0.0, -0.0, 1.5, f64::NAN, f64::NEG_INFINITY];
        for trial in 0..24 {
            let n = 200 + r.below(2000) as usize;
            let k = 1 + r.below(64);
            let mut h = Heap::new();
            let side = |h: &mut Heap, r: &mut Rng, first: Option<Vec<i64>>, wide: bool| {
                let first = first.unwrap_or_else(|| (0..n).map(|_| r.below(k) as i64).collect());
                let (mut ends, mut bytes) = (Vec::new(), Vec::new());
                let (mut fends, mut floats, mut pends, mut pints) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
                for _ in 0..n {
                    for _ in 0..r.below(3) { bytes.push(b'a' + r.below(2) as u8); }
                    ends.push(bytes.len());
                    if r.below(2) == 0 { floats.push(picks[r.below(picks.len() as u64) as usize]); }
                    fends.push(floats.len());
                    if r.below(2) == 0 { pints.push(r.below(2) as i64); }
                    pends.push(pints.len());
                }
                let f0 = h.leaf(ColData::i64(first.clone()));
                let e = h.leaf(ColData::u8(bytes));
                let f1 = h.list_with(ends, e);
                let f2 = h.leaf(ColData::f64((0..n).map(|_| picks[r.below(picks.len() as u64) as usize]).collect()));
                let e = h.leaf(ColData::f64(floats));
                let f3 = h.list_with(fends, e);
                let (u, x) = (h.unit(pints.len()), h.leaf(ColData::i64(pints)));
                let e = h.prod([u, x]);
                let f4 = h.list_with(pends, e);
                let last: Vec<u8> = (0..n).map(|_| r.below(200) as u8).collect();
                let f5 = h.leaf(if wide { ColData::i64(last.iter().map(|&x| x as i64).collect()) } else { ColData::u8(last) });
                let v = h.prod([f0, f1, f2, f3, f4, f5]);
                let (perm, starts) = h.sort_rows(&v, Ends::wide(&[n as i64]));
                let unique: Vec<_> = perm.iter().zip(starts).filter_map(|(&i, s)| s.then_some(i)).collect();
                let rows = h.gather_copy(&[&v], &vec![0; unique.len()], &unique);
                (rows, first)
            };
            let (a, first) = side(&mut h, &mut r, None, trial % 3 != 1);
            // Every fourth trial the two sides share their first column as a multiset.
            let (b, _) = side(&mut h, &mut r, (trial % 4 == 0).then_some(first), trial % 3 != 2);
            check_survey_gather(&mut h, &a, &b, &format!("trial {trial}"));
        }
    }

    /// Survey and gather read every storage for leaves and row ends, and the two sides
    /// may store a field differently: affine against `i64`s, bytes against `i64`s, rows of two
    /// elements (a stride) against row ends, and floats with -0.0 (ported from DDIR's
    /// `corgi-merge-tests.rs`).
    #[test]
    fn survey_and_gather_across_storages() {
        use crate::flat::tests::Affine;
        use crate::flat::heap::BoundsIn;
        let n = 300;
        let mut h = Heap::new();
        let a = {
            let f0 = h.affine_leaf(Affine { a: 0, b: 2, len: n });
            let f1 = h.leaf(ColData::u8((0..n).map(|i| (i % 3) as u8).collect()));
            let e = h.leaf(ColData::u8((0..2 * n).map(|i| (i % 5) as u8).collect()));
            let f2 = h.list(BoundsIn::Stride { k: 2, rows: n }, e);
            let f3 = h.leaf(ColData::f64((0..n).map(|i| if i % 2 == 0 { -0.0 } else { 0.0 }).collect()));
            h.prod([f0, f1, f2, f3])
        };
        let b = {
            let f0 = h.leaf(ColData::i64((0..n as i64).collect()));
            let f1 = h.leaf(ColData::i64((0..n).map(|i| (i % 3) as i64).collect()));
            let ends: Vec<usize> = (0..n).map(|i| 2 * i + 2 - (i % 7 == 0) as usize).collect();
            let e = h.leaf(ColData::i64((0..*ends.last().unwrap()).map(|i| (i % 5) as i64).collect()));
            let f2 = h.list_with(ends, e);
            let f3 = h.leaf(ColData::f64((0..n).map(|i| if i % 4 == 0 { -0.0 } else { 0.0 }).collect()));
            h.prod([f0, f1, f2, f3])
        };
        check_survey_gather(&mut h, &a, &b, "every storage");
    }

    /// Lists of leaves compare a block of pairs at a time: numbers of pairs about the block's
    /// size, by ragged and even rows, with missed rows, against the comparison of plain rows.
    #[test]
    fn list_compare_across_blocks_of_pairs() {
        let mut r = Rng(0x51ab_1e5e_77aa_0913);
        let rows = 97;
        let lens: Vec<usize> = (0..rows).map(|_| r.below(4) as usize).collect();
        let ends: Vec<usize> = lens.iter().scan(0, |z, n| { *z += n; Some(*z) }).collect();
        let xs: Vec<i64> = (0..*ends.last().unwrap()).map(|_| r.below(3) as i64).collect();
        let ys: Vec<i64> = (0..2 * rows).map(|_| r.below(3) as i64).collect();
        let mut h = Heap::new();
        let ex = h.leaf(ColData::u8(xs.iter().map(|&x| x as u8).collect()));
        let ragged = h.list_with(ends.clone(), ex);
        let ey = h.leaf(ColData::i64(ys.clone()));
        let even = h.list(crate::flat::heap::BoundsIn::Stride { k: 2, rows }, ey);
        // Rows from `rows` on are missed, and read as the empty list.
        let left = |i: usize| if i < rows { &xs[ends[i] - lens[i]..ends[i]] } else { &[] };
        let right = |j: usize| if j < rows { &ys[2 * j..2 * j + 2] } else { &[] };
        for n in [0, 1, 1023, 1024, 1025, 3000] {
            let ia: Vec<usize> = (0..n).map(|_| r.below(rows as u64 + 5) as usize).collect();
            let ib: Vec<usize> = (0..n).map(|_| r.below(rows as u64 + 5) as usize).collect();
            let order: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| left(i).cmp(right(j)) as i8).collect();
            assert_eq!(h.signs(ragged.id(), even.id(), &ia, &ib), order, "{n} pairs");
            let differ: Vec<i8> = order.iter().map(|&o| (o != 0) as i8).collect();
            assert_eq!(h.equal_idx(&ragged, &even, &ia, &ib), differ, "{n} pairs");
        }
    }

    /// The sort against `signs`, the flat engine's structural comparison: each segment in order,
    /// runs starting exactly where neighbours differ, equal rows in their input order, and the
    /// ranks ordered as the rows.
    #[test]
    fn sort_agrees_with_structural_comparison() {
        let mut r = Rng(0x2545_f491_4f6c_dd1d);
        for case in 0..400 {
            let sh = shape(&mut r, 3);
            let n = 1 + r.below(60) as usize;
            let mut h = Heap::new();
            let v = value(&mut h, &mut r, &sh, n);
            check_sort(&mut h, &mut r, &v, n, case, &sh);
        }
    }

    /// The sort of lists whose rows share long prefixes, so that rows stay tied over many element
    /// positions: the rows are prefixes of one random row of elements, some with one element of
    /// another row after, and some repeated. The elements below a list of non-leaves (sums, lists,
    /// units) are then sorted many times over, each time at a few of their rows.
    #[test]
    fn sort_agrees_on_long_shared_prefixes() {
        let mut r = Rng(0x7f4a_7c15_9e37_79b9);
        for case in 0..300 {
            let sh = shape(&mut r, 2);
            let n = 1 + r.below(30) as usize;
            let long = 1 + r.below(40) as usize;
            let mut h = Heap::new();
            let elems = value(&mut h, &mut r, &sh, long + n);
            let (mut ends, mut picks) = (Vec::with_capacity(n), Vec::new());
            for _ in 0..n {
                let len = if r.below(4) == 0 { long } else { long - r.below(4).min(long as u64 - 1) as usize };
                picks.extend(0..len);
                if r.below(2) == 0 { picks.push(long + r.below(n as u64) as usize); }
                ends.push(picks.len());
            }
            let rows = h.gather(&[&elems], &vec![0; picks.len()], &picks);
            h.release(elems);
            let v = h.list_with(ends, rows);
            let sh = Sh::List(Box::new(sh));
            check_sort(&mut h, &mut r, &v, n, case, &sh);
        }
    }

    /// Sort `v`, `n` rows, within random segments, against `signs`.
    fn check_sort(h: &mut Heap, r: &mut Rng, v: &V, n: usize, case: usize, sh: &Sh) {
        let mut ends: Vec<i64> = (1..n).filter(|_| r.below(8) == 0).map(|i| i as i64).collect();
        ends.push(n as i64);
        let (perm, starts) = h.sort_rows(v, Ends::wide(&ends));
        let mut sorted = perm.clone();
        sorted.sort();
        assert_eq!(sorted, (0..n).collect::<Vec<_>>(), "case {case} {sh:?}: a permutation");
        let (prev, cur): (Vec<usize>, Vec<usize>) = (1..n).map(|q| (perm[q - 1], perm[q])).unzip();
        let signs = h.signs(v.id(), v.id(), &prev, &cur);
        let seg_of = |row: usize| ends.partition_point(|&e| e as usize <= row);
        for (q, &row) in perm.iter().enumerate() { assert_eq!(seg_of(row), seg_of(q), "case {case}: rows stay in their segment"); }
        for q in 1..n {
            let boundary = seg_of(q) != seg_of(q - 1);
            if !boundary {
                assert!(signs[q - 1] <= 0, "case {case} {sh:?}: positions {} and {q} out of order", q - 1);
                if signs[q - 1] == 0 { assert!(perm[q - 1] < perm[q], "case {case} {sh:?}: not stable"); }
            }
            assert_eq!(starts[q], boundary || signs[q - 1] != 0, "case {case} {sh:?}: run start at {q}");
        }
        // The rows the sort emits are the rows at the sorted positions.
        let (perm2, _, sorted) = h.sort_within(v.id(), &Ends::wide(&ends), true);
        assert_eq!(perm2, perm, "case {case}: the same order with and without emitting");
        let sorted = sorted.unwrap();
        let gathered = h.gather_copy(&[v], &vec![0; n], &perm);
        assert_eq!(h.plain(&sorted), h.plain(&gathered), "case {case} {sh:?}: emitted rows");
        // Read dense ranks from the public sort's run starts over a single segment.
        let (order, starts) = h.sort_rows(v, Ends::wide(&[n as i64]));
        let mut ranks = vec![0; n];
        let mut rank = 0;
        for (i, start) in order.into_iter().zip(starts) {
            rank += usize::from(start);
            ranks[i] = rank;
        }
        let all: Vec<usize> = (0..n).collect();
        for (i, j) in all.iter().flat_map(|&i| all.iter().map(move |&j| (i, j))) {
            let s = h.signs(v.id(), v.id(), &[i], &[j])[0];
            assert_eq!(ranks[i].cmp(&ranks[j]) as i8, s.signum(), "case {case} {sh:?}: ranks of rows {i} and {j}");
        }
    }

    /// Positions into `n` rows, some of them misses (past the end, or `usize::MAX`).
    fn picks(r: &mut Rng, k: usize, n: usize) -> Vec<usize> {
        (0..k).map(|_| match r.below(6) { 0 => n + r.below(3) as usize, 1 => usize::MAX, _ => r.below(n.max(1) as u64) as usize }).collect()
    }

    /// `signs` through a route of a route, with misses in both and at pairs that include misses,
    /// agrees with `signs` on copies of the same rows, where a miss is held as the type's default;
    /// and the route, resolved, holds the copies' rows.
    #[test]
    fn signs_through_routes_and_misses_agrees_with_copies() {
        let mut r = Rng(0x5851_f42d_4c95_7f2d);
        for case in 0..400 {
            let sh = shape(&mut r, 3);
            let n = 1 + r.below(30) as usize;
            let mut h = Heap::new();
            let v = value(&mut h, &mut r, &sh, n);
            let (k1, k2) = (1 + r.below(30) as usize, 1 + r.below(30) as usize);
            let (p1, p2) = (picks(&mut r, k1, n), picks(&mut r, k2, k1));
            let r1 = h.gather(&[&v], &vec![0; k1], &p1);
            let r2 = h.gather(&[&r1], &vec![0; k2], &p2);
            if let Some((base, _)) = h.peek(&r2) { assert_eq!(base, v.id(), "case {case} {sh:?}: routes compose"); }
            let c1 = h.gather_copy(&[&v], &vec![0; k1], &p1);
            let c2 = h.gather_copy(&[&c1], &vec![0; k2], &p2);
            let m = 1 + r.below(40) as usize;
            let (ia, ib) = (picks(&mut r, m, k2), picks(&mut r, m, k2));
            let expect = h.signs(c2.id(), c2.id(), &ia, &ib);
            assert_eq!(h.signs(r2.id(), r2.id(), &ia, &ib), expect, "case {case} {sh:?}: signs through routes");
            assert_eq!(h.signs(r2.id(), c2.id(), &ia, &ib), expect, "case {case} {sh:?}: a route against a copy");
            assert!(h.signs(r2.id(), c2.id(), &ia, &ia).iter().all(|&s| s == 0), "case {case} {sh:?}: a row equals its copy");
            // Resolved (the inspector does not read through a route with misses), the same rows.
            h.flat(&r2);
            assert_eq!(h.plain(&r2), h.plain(&c2), "case {case} {sh:?}: a route of a route");
        }
    }

    /// An integer leaf at a random storage (`i64`, `u8`, row numbers, a constant, or affine with
    /// any slope), and its values.
    fn any_ints(h: &mut Heap, r: &mut Rng, n: usize) -> (V, Vec<i64>) {
        use crate::flat::tests::Affine;
        let xs: Vec<i64> = match r.below(5) {
            0 => (0..n).map(|_| r.below(5) as i64 - 2).collect(),
            1 => (0..n).map(|_| r.below(4) as i64).collect(),
            2 => (0..n as i64).collect(),
            3 => vec![r.below(3) as i64; n],
            _ => { let (a, b) = (r.below(5) as i64 - 2, r.below(3) as i64 - 1); (0..n as i64).map(|i| a + b * i).collect() }
        };
        let v = match r.below(5) {
            _ if xs.iter().all(|&x| (0..256).contains(&x)) && r.below(2) == 0 => h.leaf(ColData::u8(xs.iter().map(|&x| x as u8).collect())),
            _ if n > 1 && xs.windows(2).all(|w| w[1] - w[0] == xs[1] - xs[0]) => h.affine_leaf(Affine { a: xs[0], b: xs[1] - xs[0], len: n }),
            _ => h.leaf(ColData::i64(xs.clone())),
        };
        (v, xs)
    }

    /// Leaves at any storage, and lists of them, compare and gather as their values do, read at
    /// their storage: against the same values held as `i64`, with misses reading as zero (or an
    /// empty row).
    #[test]
    fn leaves_at_any_storage_compare_and_gather_as_their_values() {
        let mut r = Rng(0x0bad_cafe_1234_5677);
        for case in 0..400 {
            let n = 1 + r.below(20) as usize;
            let mut h = Heap::new();
            let (a, xa) = any_ints(&mut h, &mut r, n);
            let (b, xb) = any_ints(&mut h, &mut r, n);
            let (da, db) = (h.leaf(ColData::i64(xa.clone())), h.leaf(ColData::i64(xb.clone())));
            let m = 1 + r.below(30) as usize;
            let (ia, ib) = (picks(&mut r, m, n), picks(&mut r, m, n));
            let at = |x: &[i64], i: usize| x.get(i).copied().unwrap_or(0);
            let expect: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| at(&xa, i).cmp(&at(&xb, j)) as i8).collect();
            assert_eq!(h.signs(a.id(), b.id(), &ia, &ib), expect, "case {case}: leaves");
            // Gathers from one and two sources, with misses.
            let tags: Vec<usize> = (0..m).map(|_| r.below(2) as usize).collect();
            let offs = picks(&mut r, m, n);
            for (srcs, dense) in [(vec![&a], vec![&da]), (vec![&a, &b], vec![&da, &db])] {
                let tags: Vec<usize> = tags.iter().map(|&t| t % srcs.len()).collect();
                let g = h.gather_copy(&srcs, &tags, &offs);
                let e = h.gather_copy(&dense, &tags, &offs);
                assert_eq!(h.plain(&g), h.plain(&e), "case {case}: gather of leaves");
            }
            // Lists of them, rows of any length: compared as slices, and gathered as spans.
            let mut ends = Vec::new();
            let mut z = 0;
            while z < n { z = (z + r.below(4) as usize).min(n); ends.push(z); }
            let rows = ends.len();
            let lists: Vec<V> = [&a, &b, &da, &db].iter().map(|e| { let e = h.handle(e.id()); h.list_with(ends.clone(), e) }).collect();
            let (ia, ib) = (picks(&mut r, m, rows), picks(&mut r, m, rows));
            let expect = h.signs(lists[2].id(), lists[3].id(), &ia, &ib);
            assert_eq!(h.signs(lists[0].id(), lists[1].id(), &ia, &ib), expect, "case {case}: lists of leaves");
            let offs: Vec<usize> = (0..m).map(|_| r.below(rows as u64) as usize).collect();
            for miss in [false, true] {
                let mut offs = offs.clone();
                if miss { offs[0] = usize::MAX; }
                let g = h.gather_copy(&[&lists[0], &lists[1]], &tags, &offs);
                let e = h.gather_copy(&[&lists[2], &lists[3]], &tags, &offs);
                assert_eq!(h.plain(&g), h.plain(&e), "case {case}: gather of lists (miss {miss})");
            }
        }
    }

    /// Lists of floats compare by the floats' keys, a row that is a prefix of another first.
    #[test]
    fn lists_of_floats_compare_lexicographically() {
        use crate::flat::col::key;
        let mut r = Rng(0x7777_1234_abcd_0001);
        for case in 0..200 {
            let n = 1 + r.below(10) as usize;
            let rows: Vec<Vec<f64>> = (0..n).map(|_| (0..r.below(5)).map(|_| [-0.5, 0.0, 1.5][r.below(3) as usize]).collect()).collect();
            let mut h = Heap::new();
            let ends: Vec<usize> = rows.iter().scan(0, |z, x| { *z += x.len(); Some(*z) }).collect();
            let e = h.leaf(ColData::f64(rows.concat()));
            let v = h.list_with(ends, e);
            let (ia, ib) = (picks(&mut r, 12, n), picks(&mut r, 12, n));
            let row = |i: usize| rows.get(i).map_or(Vec::new(), |x| x.iter().map(|&f| key(f)).collect::<Vec<_>>());
            let expect: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| row(i).cmp(&row(j)) as i8).collect();
            assert_eq!(h.signs(v.id(), v.id(), &ia, &ib), expect, "case {case}");
        }
    }

    /// Lists of non-leaves compare position by position: rows with long shared prefixes,
    /// differing at any position or only in length, against `Vec`'s order.
    #[test]
    fn lists_of_pairs_with_long_shared_prefixes() {
        let mut r = Rng(0x3141_5926_5358_9793);
        for case in 0..200 {
            let base: Vec<(i64, i64)> = (0..40).map(|_| (r.below(3) as i64, r.below(3) as i64)).collect();
            let n = 1 + r.below(12) as usize;
            let rows: Vec<Vec<(i64, i64)>> = (0..n).map(|_| {
                let mut x = base[..r.below(41) as usize].to_vec();
                if !x.is_empty() && r.below(2) == 0 { let k = r.below(x.len() as u64) as usize; x[k].1 = 5; }
                x
            }).collect();
            let mut h = Heap::new();
            let ends: Vec<usize> = rows.iter().scan(0, |z, x| { *z += x.len(); Some(*z) }).collect();
            let all = rows.concat();
            let p = h.leaf(ColData::i64(all.iter().map(|x| x.0).collect()));
            let q = h.leaf(ColData::i64(all.iter().map(|x| x.1).collect()));
            let e = h.prod([p, q]);
            let v = h.list_with(ends, e);
            let (ia, ib) = (picks(&mut r, 20, n), picks(&mut r, 20, n));
            let row = |i: usize| rows.get(i).cloned().unwrap_or_default();
            let expect: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| row(i).cmp(&row(j)) as i8).collect();
            assert_eq!(h.signs(v.id(), v.id(), &ia, &ib), expect, "case {case}");
        }
    }
    /// Signs, group bounds, gather and hash against a plain Rust model of each row, over values
    /// with routes at every level, leaves at every storage, and misses (from the December 3
    /// review).
    mod review {
        use super::{picks, Rng, Sh};
        use crate::flat::col::{key, ColData, ColRef};
    use crate::flat::tests::Affine;
        use crate::flat::heap::{Ends, Heap, NodeKind, TagsIn, MISS, NONE, V};
        use crate::Run;
        use crate::Red;

        /// A row as plain Rust, ordered structurally by the derived `Ord`.
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub(super) enum Val { I(i64), F(u64), T(Vec<Val>), S(usize, Box<Val>), L(Vec<Val>) }

        /// Row `r` of node `n`, read independently of the kernels; a row past the node is the default.
        pub(super) fn val(h: &Heap, n: usize, r: usize) -> Val {
            let rows = h.hdrs[n].rows;
            match h.hdrs[n].kind {
                NodeKind::Opaque(_) => unreachable!("no concrete opaque values"),
                NodeKind::Select { base, positions } => {
                    let p = h.positions(positions);
                    let q = if r < p.len() { p.int(r) } else { -1 };
                    val(h, base, if q < 0 { MISS } else { q as usize })
                }
                NodeKind::Leaf { col, kind } => {
                    if col == NONE || r >= rows {
                        return if kind == crate::flat::col::Kind::F64 { Val::F(key(0.0)) } else { Val::I(0) };
                    }
                    match h.col(col) {
                        ColRef::F64(s) => Val::F(key(s[r])),
                        c => Val::I(c.int(r)),
                    }
                }
                NodeKind::Prod { start, n: k } => Val::T((0..k).map(|i| val(h, h.kids[start + i], if r < rows { r } else { MISS })).collect()),
                NodeKind::List { elems, .. } => {
                    if r >= rows { return Val::L(Vec::new()); }
                    let e = h.ends(n);
                    Val::L((e.start(r)..e.end(r)).map(|i| val(h, elems, i)).collect())
                }
                NodeKind::Sum { tags, offs, start, .. } => {
                    if r >= rows { return Val::S(0, Box::new(val(h, h.kids[start], MISS))); }
                    let (t, o) = (h.col(tags).int(r) as usize, offs.column().map_or(r, |c| h.col(c).int(r) as usize));
                    Val::S(t, Box::new(val(h, h.kids[start + t], o)))
                }
            }
        }

        /// An integer leaf at a random storage: `i64`, `u8`, constant, or affine.
        fn int_leaf(h: &mut Heap, r: &mut Rng, n: usize) -> V {
            match r.below(4) {
                0 => h.leaf(ColData::i64((0..n).map(|_| r.below(5) as i64 - 2).collect())),
                1 => h.leaf(ColData::u8((0..n).map(|_| r.below(4) as u8).collect())),
                2 => h.affine_leaf(Affine::constant(r.below(3) as i64, n)),
                _ => h.affine_leaf(Affine { a: r.below(5) as i64 - 2, b: r.below(3) as i64 - 1, len: n }),
            }
        }

        /// A route over `v` (with misses), sometimes a route of a route, holding `n` rows. Leaves are copied.
        fn routed(h: &mut Heap, r: &mut Rng, v: V, n: usize) -> V {
            let k = n + 3;
            // A base of `k` rows: `v` with three misses spliced in, so that the route's rows are `v`'s rows.
            let mut p: Vec<usize> = (0..n).collect();
            for _ in 0..3 { let at = r.below(p.len() as u64 + 1) as usize; p.insert(at, if r.below(2) == 0 { MISS } else { n + 5 }); }
            let g = h.gather(&[&v], &vec![0; k], &p);
            h.release(v);
            // Back to `n` rows by picking `v`'s rows out of `g`, some through one more route.
            let back: Vec<usize> = (0..k).filter(|&i| p[i] < n).collect();
            let out = h.gather(&[&g], &vec![0; n], &back);
            h.release(g);
            out
        }

        /// A random value of shape `sh`, `n` rows, with leaves at random storages and routes at random levels.
        fn value(h: &mut Heap, r: &mut Rng, sh: &Sh, n: usize) -> V {
            let v = match sh {
                Sh::Int | Sh::Byte | Sh::Const => int_leaf(h, r, n),
                Sh::Float => h.leaf(ColData::f64((0..n).map(|_| [-0.5, 0.0, 1.5, f64::INFINITY][r.below(4) as usize]).collect())),
                Sh::Prod(fs) if fs.is_empty() => h.unit(n),
                Sh::Prod(fs) => { let vs: Vec<V> = fs.iter().map(|f| value(h, r, f, n)).collect(); h.prod(vs) }
                Sh::Sum(ls) => {
                    let tags: Vec<u8> = (0..n).map(|_| r.below(ls.len() as u64) as u8).collect();
                    let mut count = vec![0i64; ls.len()];
                    let offs: Vec<i64> = tags.iter().map(|&t| { count[t as usize] += 1; count[t as usize] - 1 }).collect();
                    let lanes: Vec<V> = ls.iter().zip(&count).map(|(l, &c)| value(h, r, l, c as usize)).collect();
                    h.sum(TagsIn::Column { tags, offs }, lanes)
                }
                Sh::List(e) => {
                    let mut ends = Vec::with_capacity(n);
                    let mut total = 0;
                    for _ in 0..n { total += if r.below(8) == 0 { r.below(12) } else { r.below(4) } as usize; ends.push(total); }
                    let elems = value(h, r, e, total);
                    h.list_with(ends, elems)
                }
            };
            let leaf = matches!(h.hdrs[v.id()].kind, NodeKind::Leaf { .. });
            if !leaf && r.below(3) == 0 { routed(h, r, v, n) } else { v }
        }

        fn shape(r: &mut Rng, depth: u32) -> Sh { super::shape(r, depth) }

        /// `signs` and `group_bounds` against the model, routes and storages everywhere, misses in the pairs.
        #[test]
        fn review_signs_and_group_bounds_agree_with_model() {
            let mut r = Rng(0xdead_beef_0123_4567);
            for case in 0..20000 {
                let sh = shape(&mut r, 4);
                let n = 1 + r.below(25) as usize;
                let mut h = Heap::new();
                let v = value(&mut h, &mut r, &sh, n);
                let w = value(&mut h, &mut r, &sh, n);
                let m = 1 + r.below(40) as usize;
                let (ia, ib) = (picks(&mut r, m, n), picks(&mut r, m, n));
                let expect: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| val(&h, v.id(), i).cmp(&val(&h, w.id(), j)) as i8).collect();
                assert_eq!(h.signs(v.id(), w.id(), &ia, &ib), expect, "case {case} {sh:?}: signs");
                assert_eq!(h.equal_idx(&v, &w, &ia, &ib), expect.iter().map(|&s| i8::from(s != 0)).collect::<Vec<_>>(), "case {case}: equality");
                let mut bounds: Vec<usize> = (1..n).filter(|&i| val(&h, v.id(), i - 1) != val(&h, v.id(), i)).collect();
                bounds.push(n);
                assert_eq!(h.group_bounds(&v), bounds, "case {case} {sh:?}: group_bounds");
            }
        }

        /// Sums of 1, 2, 16 and 64 lanes, most of them empty at the larger counts, routed or not:
        /// `signs` at random pairs, misses among them, and group bounds through a route that misses,
        /// which compares explicit pairs, against the model.
        #[test]
        fn sums_of_many_lanes_compare_and_differ_as_the_model() {
            let mut r = Rng(0x5eed_1a9e_5000_0001);
            for case in 0..4000 {
                let lanes = [1, 2, 16, 64][case % 4];
                let sh = Sh::Sum((0..lanes).map(|_| if r.below(4) == 0 { shape(&mut r, 2) } else { Sh::Int }).collect());
                let n = 1 + r.below(120) as usize;
                let mut h = Heap::new();
                let v = value(&mut h, &mut r, &sh, n);
                let w = value(&mut h, &mut r, &sh, n);
                let m = 1 + r.below(200) as usize;
                let (ia, ib) = (picks(&mut r, m, n), picks(&mut r, m, n));
                let expect: Vec<i8> = ia.iter().zip(&ib).map(|(&i, &j)| val(&h, v.id(), i).cmp(&val(&h, w.id(), j)) as i8).collect();
                assert_eq!(h.signs(v.id(), w.id(), &ia, &ib), expect, "case {case}, {lanes} lanes: signs");
                // A route over `v` at the picks, misses included: group bounds reads it as explicit pairs.
                let g = h.gather(&[&v], &vec![0; m], &ia);
                let mut bounds: Vec<usize> = (1..m).filter(|&i| val(&h, g.id(), i - 1) != val(&h, g.id(), i)).collect();
                bounds.push(m);
                assert_eq!(h.group_bounds(&g), bounds, "case {case}, {lanes} lanes: group bounds through a route");
            }
        }

        /// Gather from one to three sources (routes, storages, misses) against the model, as a copy and
        /// as a route; and hash: equal rows hash equal, whatever their storage or routes.
        #[test]
        fn review_gather_and_hash_agree_with_model() {
            let mut r = Rng(0x0123_4567_89ab_cdef);
            for case in 0..20000 {
                let sh = shape(&mut r, 4);
                let ns: Vec<usize> = (0..1 + r.below(3)).map(|_| r.below(12) as usize).collect();
                let mut h = Heap::new();
                let srcs: Vec<V> = ns.iter().map(|&n| value(&mut h, &mut r, &sh, n)).collect();
                let k = r.below(30) as usize;
                let tags: Vec<usize> = (0..k).map(|_| r.below(srcs.len() as u64) as usize).collect();
                let offs: Vec<usize> = tags.iter().map(|&t| picks(&mut r, 1, ns[t])[0]).collect();
                let refs: Vec<&V> = srcs.iter().collect();
                let expect: Vec<Val> = (0..k).map(|i| val(&h, srcs[tags[i]].id(), offs[i])).collect();
                let g = h.gather_copy(&refs, &tags, &offs);
                let got: Vec<Val> = (0..k).map(|i| val(&h, g.id(), i)).collect();
                assert_eq!(got, expect, "case {case} {sh:?}: gather_copy from {} sources", srcs.len());
                let g2 = h.gather(&refs, &tags, &offs);
                let got2: Vec<Val> = (0..k).map(|i| val(&h, g2.id(), i)).collect();
                assert_eq!(got2, expect, "case {case} {sh:?}: gather from {} sources", srcs.len());
                // Hash: the gathered route, its copy, and the sources' rows all agree with equality.
                let g2s = h.share(&g2);
                let hr = h.hash_rows(g2s);
                let hc = { let gs = h.share(&g); h.hash_rows(gs) };
                let (hr, hc) = (h.ints(&hr).to_vec(), h.ints(&hc).to_vec());
                assert_eq!(hr, hc, "case {case} {sh:?}: hash of a route and of its copy");
                for i in 0..k { for j in 0..k {
                    if expect[i] == expect[j] { assert_eq!(hc[i], hc[j], "case {case} {sh:?}: equal rows {i} {j} hash differently"); }
                } }
                for s in &srcs {
                    let n = h.rows(s);
                    let s2 = h.share(s);
                    let hs = h.hash_rows(s2);
                    let hs = h.ints(&hs).to_vec();
                    for i in 0..k { for (q, &hq) in hs.iter().enumerate().take(n) {
                        if val(&h, s.id(), q) == expect[i] { assert_eq!(hq, hc[i], "case {case} {sh:?}: a source row and its gathered copy hash differently"); }
                    } }
                }
            }
        }

        /// Row ends: `rows` rows over `n` elements, some of them empty.
        fn cuts(r: &mut Rng, n: usize, rows: usize) -> Vec<usize> {
            let mut e: Vec<usize> = (1..rows).map(|_| r.below(n as u64 + 1) as usize).collect();
            e.sort_unstable();
            e.push(n);
            e
        }

        /// The rows of `v` at `ps` (a miss reads as the default), sorted, as a route or a copy,
        /// sometimes through one more route; `ps` is left in the sorted order.
        fn sorted_rows(h: &mut Heap, r: &mut Rng, v: &V, ps: &mut [usize]) -> V {
            ps.sort_by_key(|&p| val(h, v.id(), p));
            let k = ps.len();
            let g = if r.below(2) == 0 { h.gather(&[v], &vec![0; k], ps) } else { h.gather_copy(&[v], &vec![0; k], ps) };
            if r.below(3) == 0 { routed(h, r, g, k) } else { g }
        }

        /// A list of `v`'s rows at `ps` over the row ends `ends`, each row sorted when `sort` is
        /// set, sometimes read through a route; and its rows in the model.
        fn list_of(h: &mut Heap, r: &mut Rng, v: &V, ps: &mut [usize], ends: &[usize], sort: bool) -> (V, Vec<Vec<Val>>) {
            let mut a = 0;
            let mut rows = Vec::with_capacity(ends.len());
            for &z in ends {
                if sort { ps[a..z].sort_by_key(|&p| val(h, v.id(), p)); }
                rows.push(ps[a..z].iter().map(|&p| val(h, v.id(), p)).collect());
                a = z;
            }
            let k = ps.len();
            let el = if r.below(2) == 0 { h.gather(&[v], &vec![0; k], ps) } else { h.gather_copy(&[v], &vec![0; k], ps) };
            let l = h.list_with(ends.to_vec(), el);
            (if r.below(3) == 0 { routed(h, r, l, ends.len()) } else { l }, rows)
        }

        /// The maximal runs of two sorted sequences, as survey reports them.
        fn runs_of(a: &[Val], b: &[Val]) -> Vec<Run> {
            let (mut i, mut j, mut out) = (0, 0, Vec::new());
            while i < a.len() || j < b.len() {
                let (si, sj) = (i, j);
                if j == b.len() || (i < a.len() && a[i] < b[j]) {
                    while i < a.len() && (j == b.len() || a[i] < b[j]) { i += 1; }
                    out.push(Run::A(si, i));
                } else if i == a.len() || b[j] < a[i] {
                    while j < b.len() && (i == a.len() || b[j] < a[i]) { j += 1; }
                    out.push(Run::B(sj, j));
                } else {
                    let x = a[i].clone();
                    while i < a.len() && a[i] == x { i += 1; }
                    while j < b.len() && b[j] == x { j += 1; }
                    out.push(Run::Both(si, i, sj, j));
                }
            }
            out
        }

        /// Sort within segments, sort_limit, survey, find and scatter against the model, over
        /// values with routes and misses at every level and leaves at every storage (from the
        /// December 5 review). `REVIEW_CASES` sets the number of cases.
        #[test]
        fn review_order_kernels_agree_with_model() {
            let mut r = Rng(0x0dde_7e57_5eed_2026);
            let cases: usize = std::env::var("REVIEW_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(12000);
            for case in 0..cases {
                let sh = shape(&mut r, 3);
                let n = 1 + r.below(25) as usize;
                let mut h = Heap::new();
                let v = value(&mut h, &mut r, &sh, n);
                let rows: Vec<Val> = (0..n).map(|i| val(&h, v.id(), i)).collect();
                let ctx = format!("case {case} {sh:?} n {n}");

                // Sort within segments: the stable order of each segment, and where its runs start.
                let segs = 1 + r.below(3) as usize;
                let ends = cuts(&mut r, n, segs);
                let ends_i: Vec<i64> = ends.iter().map(|&z| z as i64).collect();
                let (perm, starts) = h.sort_rows(&v, Ends::wide(&ends_i));
                let (mut ep, mut es, mut a) = (Vec::new(), Vec::new(), 0);
                for &z in &ends {
                    let mut s: Vec<usize> = (a..z).collect();
                    s.sort_by(|&i, &j| rows[i].cmp(&rows[j]));
                    for q in 0..s.len() { es.push(q == 0 || rows[s[q]] != rows[s[q - 1]]); }
                    ep.extend(s);
                    a = z;
                }
                assert_eq!(perm, ep, "{ctx}: sort_rows over {ends:?}, the permutation");
                assert_eq!(starts, es, "{ctx}: sort_rows over {ends:?}, the run starts");

                // Sort limit: each row's first k elements in order.
                let k = r.below(5) as usize;
                let lr = 1 + r.below(4) as usize;
                let mut ps = { let k = r.below(20) as usize; picks(&mut r, k, n) };
                let le = cuts(&mut r, ps.len(), lr);
                let (x, model) = list_of(&mut h, &mut r, &v, &mut ps, &le, false);
                let out = h.sort_limit(x, k);
                for (i, m) in model.iter().enumerate() {
                    let mut m = m.clone();
                    m.sort();
                    m.truncate(k);
                    assert_eq!(val(&h, out.id(), i), Val::L(m), "{ctx}: sort_limit {k}, row {i}");
                }
                h.release(out);

                // Survey: two sorted selections of the rows.
                let (mut pa, mut pb) = ({ let k = r.below(20) as usize; picks(&mut r, k, n) }, { let k = r.below(20) as usize; picks(&mut r, k, n) });
                let sa = sorted_rows(&mut h, &mut r, &v, &mut pa);
                let sb = sorted_rows(&mut h, &mut r, &v, &mut pb);
                let (ma, mb): (Vec<Val>, Vec<Val>) = (pa.iter().map(|&p| val(&h, v.id(), p)).collect(), pb.iter().map(|&p| val(&h, v.id(), p)).collect());
                assert_eq!(h.survey(&sa, &sb), runs_of(&ma, &mb), "{ctx}: survey of {ma:?} and {mb:?}");
                h.release(sa);
                h.release(sb);

                // Find: each needle's equal range in its row of a sorted haystack.
                let fr = 1 + r.below(4) as usize;
                let mut ph = { let k = r.below(20) as usize; picks(&mut r, k, n) };
                let he = cuts(&mut r, ph.len(), fr);
                let (hay, hm) = list_of(&mut h, &mut r, &v, &mut ph, &he, true);
                let mut pn = { let k = r.below(12) as usize; picks(&mut r, k, n) };
                let ne = cuts(&mut r, pn.len(), fr);
                let (nds, nm) = list_of(&mut h, &mut r, &v, &mut pn, &ne, false);
                let x = h.prod([nds, hay]);
                let out = h.find(x);
                for i in 0..fr {
                    let exp = nm[i].iter().map(|x| {
                        let lo = hm[i].iter().filter(|y| *y < x).count() as i64;
                        let hi = hm[i].iter().filter(|y| *y <= x).count() as i64;
                        Val::T(vec![Val::I(lo), Val::I(hi)])
                    }).collect();
                    assert_eq!(val(&h, out.id(), i), Val::L(exp), "{ctx}: find, row {i}: needles {:?} in {:?}", nm[i], hm[i]);
                }
                h.release(out);

                // Scatter: each row's distinct keys in the order they first occur, with their totals.
                let sr = 1 + r.below(4) as usize;
                let mut pk = { let k = r.below(20) as usize; picks(&mut r, k, n) };
                let se = cuts(&mut r, pk.len(), sr);
                let (keys, km) = list_of(&mut h, &mut r, &v, &mut pk, &se, false);
                let m = pk.len();
                let fields = 1 + r.below(2) as usize;
                let vals: Vec<Vec<i64>> = (0..fields).map(|_| (0..m).map(|_| r.below(9) as i64 - 4).collect()).collect();
                let leaves: Vec<V> = vals.iter().map(|c| h.leaf(ColData::i64(c.clone()))).collect();
                let vv = if fields == 1 { leaves.into_iter().next().unwrap() } else { h.prod(leaves) };
                let vl = h.list_with(se.clone(), vv);
                let (red, f): (Red, fn(i64, i64) -> i64) = match r.below(3) {
                    0 => (Red::Add, |a, b| a + b),
                    1 => (Red::Min, |a, b| a.min(b)),
                    _ => (Red::Max, |a, b| a.max(b)),
                };
                let x = h.prod([keys, vl]);
                let out = h.scatter(x, red);
                let mut a = 0;
                for (i, row) in km.iter().enumerate() {
                    let mut groups: Vec<(Val, Vec<i64>)> = Vec::new();
                    for (q, key) in row.iter().enumerate() {
                        let e: Vec<i64> = vals.iter().map(|c| c[a + q]).collect();
                        match groups.iter_mut().find(|g| g.0 == *key) {
                            Some(g) => for (t, x) in g.1.iter_mut().zip(&e) { *t = f(*t, *x); },
                            None => groups.push((key.clone(), e)),
                        }
                    }
                    a += row.len();
                    let exp = groups.into_iter().map(|(key, t)| {
                        let total = if fields == 1 { Val::I(t[0]) } else { Val::T(t.into_iter().map(Val::I).collect()) };
                        Val::T(vec![key, total])
                    }).collect();
                    assert_eq!(val(&h, out.id(), i), Val::L(exp), "{ctx}: scatter {red:?}, row {i}: keys {row:?}");
                }
                h.release(out);
            }
        }

        #[test]
        fn review_generator_makes_routes_and_storages() {
            let mut r = Rng(0xdead_beef_0123_4567);
            let (mut routes, mut consts, mut bytes, mut sums, mut lists) = (0, 0, 0, 0, 0);
            for _ in 0..1500 {
                let sh = shape(&mut r, 4);
                let n = 1 + r.below(25) as usize;
                let mut h = Heap::new();
                let _v = value(&mut h, &mut r, &sh, n);
                for x in &h.hdrs {
                    match x.kind {
                        NodeKind::Select { .. } => routes += 1,
                        NodeKind::Sum { .. } => sums += 1,
                        NodeKind::List { .. } => lists += 1,
                        NodeKind::Leaf { col, .. } if col != NONE => match h.cols[col] { crate::flat::heap::Slot::Dead => {}, _ => match h.col(col) { c if c.constant().is_some() => consts += 1, ColRef::Int(r) if r.as_bytes().is_some() => bytes += 1, _ => {} } },
                        _ => {}
                    }
                }
            }
            eprintln!("routes {routes} constants {consts} bytes {bytes} sums {sums} lists {lists}");
            for (what, count) in [("routes", routes), ("constant leaves", consts), ("byte leaves", bytes), ("sums", sums), ("lists", lists)] {
                assert!(count > 0, "the generator made no {what}");
            }
        }
    }
}

/// Find of floats orders them by their keys, as sort does: -0.0 before 0.0, and NaNs at the ends;
/// each needle's range against a plain model, over rows of one long and many short haystacks.
#[test]
fn find_floats_by_their_keys() {
    use crate::flat::col::key;
    use crate::flat::heap::NodeKind;
    let vals = [f64::NEG_INFINITY, -1.5, -0.0, 0.0, 0.5, 2.0, f64::INFINITY, f64::NAN, -f64::NAN];
    let mut r = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || { r ^= r << 13; r ^= r >> 7; r ^= r << 17; r };
    for (rows, hay_len, needles) in [(1usize, 200usize, 37usize), (40, 5, 3), (7, 0, 2), (3, 30, 0)] {
        let mut h = Heap::new();
        let (mut hv, mut he, mut nv, mut ne) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for _ in 0..rows {
            let mut row: Vec<f64> = (0..hay_len).map(|_| vals[next() as usize % vals.len()]).collect();
            row.sort_by_key(|&x| key(x));
            hv.extend(row);
            he.push(hv.len());
            nv.extend((0..needles).map(|_| vals[next() as usize % vals.len()]));
            ne.push(nv.len());
        }
        let (want_lo, want_hi): (Vec<i64>, Vec<i64>) = {
            let (mut lo, mut hi, mut a, mut s) = (Vec::new(), Vec::new(), 0, 0);
            for (&z, &e) in ne.iter().zip(&he) {
                let row = &hv[s..e];
                for &x in &nv[a..z] {
                    lo.push(row.partition_point(|&y| key(y) < key(x)) as i64);
                    hi.push(row.partition_point(|&y| key(y) <= key(x)) as i64);
                }
                (a, s) = (z, e);
            }
            (lo, hi)
        };
        let (n, y) = (h.leaf(ColData::f64(nv)), h.leaf(ColData::f64(hv)));
        let (nl, yl) = (h.list_with(ne, n), h.list_with(he, y));
        let p = h.prod([nl, yl]);
        let out = h.find(p);
        let NodeKind::List { elems, .. } = h.hdrs[out.id()].kind else { panic!() };
        let (lo, hi) = h.unpair(V(elems));
        assert_eq!((&*h.ints(&lo), &*h.ints(&hi)), (&want_lo[..], &want_hi[..]), "rows {rows}, haystack {hay_len}, needles {needles}");
    }
}

/// Find of integers whose needles are in order and dense, which merges them into the haystack, and
/// the same needles shuffled, which searches: each needle's range against a plain model, with
/// repeated needles, misses before, between and after the haystack's keys, runs in the haystack,
/// and rows of several sizes, among them rows that search and rows that merge in one call. A row
/// that covers its haystack has unique keys and a needle at or beside nearly every key, some
/// repeated, which merges; the others draw needles from fewer keys, which searches.
#[test]
fn find_merges_sorted_dense_needles() {
    use crate::flat::heap::NodeKind;
    let mut r = 0x2545_f491_4f6c_dd1du64;
    let mut next = || { r ^= r << 13; r ^= r >> 7; r ^= r << 17; r };
    // (haystack length, needles, whether the needles cover the haystack) per row.
    let rows = [(500usize, 300usize, false), (32, 16, false), (5000, 15, false), (0, 20, false), (2000, 17, false), (100_000, 300, false),
        (40_000, 38_000, false), (40_000, 0, true), (70_000, 0, true), (33_000, 0, true), (64, 0, true)];
    for shuffle in [false, true] {
        let mut h = Heap::new();
        let (mut hv, mut he, mut nv, mut ne) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for &(hay_len, needles, cover) in &rows {
            // Keys spaced by three, with runs unless the needles cover them; needles from the keys,
            // one below and one above.
            let mut row: Vec<i64> = match cover {
                false => (0..hay_len).map(|_| 3 * (next() % (hay_len as u64 / 2 + 1)) as i64).collect(),
                true => (0..hay_len as i64).map(|i| 3 * i).collect(),
            };
            row.sort();
            hv.extend(&row);
            he.push(hv.len());
            let mut xs: Vec<i64> = match cover {
                false => (0..needles).map(|_| 3 * (next() % (hay_len as u64 / 2 + 3)) as i64 + [0, 0, 1, -1][next() as usize % 4] - 3).collect(),
                true => row.iter().flat_map(|&y| std::iter::repeat_n(y + [0, 0, 1, -1][next() as usize % 4], 1 + (next() % 10 == 0) as usize)).collect(),
            };
            xs.sort();
            if shuffle { for i in (1..xs.len()).rev() { xs.swap(i, next() as usize % (i + 1)); } }
            nv.extend(xs);
            ne.push(nv.len());
        }
        let (want_lo, want_hi): (Vec<i64>, Vec<i64>) = {
            let (mut lo, mut hi, mut a, mut s) = (Vec::new(), Vec::new(), 0, 0);
            for (&z, &e) in ne.iter().zip(&he) {
                let row = &hv[s..e];
                for &x in &nv[a..z] {
                    lo.push(row.partition_point(|&y| y < x) as i64);
                    hi.push(row.partition_point(|&y| y <= x) as i64);
                }
                (a, s) = (z, e);
            }
            (lo, hi)
        };
        let (n, y) = (h.leaf(ColData::i64(nv)), h.leaf(ColData::i64(hv)));
        let (nl, yl) = (h.list_with(ne, n), h.list_with(he, y));
        let p = h.prod([nl, yl]);
        let out = h.find(p);
        let NodeKind::List { elems, .. } = h.hdrs[out.id()].kind else { panic!() };
        let (lo, hi) = h.unpair(V(elems));
        assert_eq!((&*h.ints(&lo), &*h.ints(&hi)), (&want_lo[..], &want_hi[..]), "shuffled {shuffle}");
    }
}

/// Every scan of a list of one integer repeated, held alone (so written in place where it may be)
/// and shared, against the prefix folds of its rows.
#[test]
fn scan_of_a_constant() {
    use crate::flat::heap::NodeKind;
    use crate::Red;
    let ends = [0usize, 3, 3, 4, 9];
    for k in [0i64, 1, 7, -3, 300, i64::MIN, i64::MAX] {
        for (r, id, f) in [
            (Red::Min, i64::MAX, (|p, q| p.min(q)) as fn(i64, i64) -> i64),
            (Red::Max, i64::MIN, |p, q| p.max(q)),
            (Red::Add, 0, |p, q| p.wrapping_add(q)),
            (Red::Mul, 1, |p, q| p.wrapping_mul(q)),
        ] {
            let mut expected = Vec::new();
            let mut a = 0;
            for z in ends { let mut acc = id; for _ in a..z { acc = f(acc, k); expected.push(acc); } a = z; }
            for shared in [false, true] {
                let mut h = Heap::new();
                let e = h.leaf(ColData::constant(k, 9));
                let x = h.list_with(ends.to_vec(), e);
                let held = shared.then(|| h.handle(x.id()));
                let y = h.scan(x, r);
                let NodeKind::List { elems, .. } = h.hdrs[y.id()].kind else { panic!() };
                assert_eq!(&*h.ints(&V(elems)), &expected, "{k} {r:?} shared {shared}");
                if let Some(x) = held { h.release(x); }
            }
        }
    }
}

/// Scan writes over a list's elements when the list and its elements are held alone, and leaves a
/// list held elsewhere as it was; empty rows, floats and `all` (bytes) too.
#[test]
fn scan_writes_in_place_only_into_an_unshared_list() {
    use crate::flat::heap::NodeKind;
    use crate::Red;
    let list = |h: &mut Heap| { let e = h.leaf(ColData::i64(vec![1, 2, 3, 4, 5, 6])); h.list_with(vec![2, 2, 5, 6], e) };
    let mut h = Heap::new();
    let x = list(&mut h);
    let out = h.scan(x, Red::Add);
    assert_eq!(h.plain(&out), { let mut g = Heap::new(); let e = g.leaf(ColData::i64(vec![1, 3, 3, 7, 12, 6])); let w = g.list_with(vec![2, 2, 5, 6], e); g.plain(&w) });
    let x = list(&mut h);
    let keep = h.handle(x.id());
    let before = h.plain(&keep);
    let out = h.scan(x, Red::Max);
    assert_eq!(h.plain(&keep), before, "a shared list is untouched");
    let NodeKind::List { elems, .. } = h.hdrs[out.id()].kind else { panic!() };
    assert_eq!(&*h.ints(&V(elems)), &[1, 2, 3, 4, 5, 6]);
    let e = h.leaf(ColData::f64(vec![1.5, -2.0, 0.5]));
    let x = h.list_with(vec![3], e);
    let out = h.scan(x, Red::Min);
    let NodeKind::List { elems, .. } = h.hdrs[out.id()].kind else { panic!() };
    assert_eq!(h.floats(&V(elems)), &[1.5, -2.0, -2.0]);
    let e = h.leaf(ColData::i64(vec![1, 0, 1]));
    let x = h.list_with(vec![3], e);
    let out = h.scan(x, Red::All);
    let NodeKind::List { elems, .. } = h.hdrs[out.id()].kind else { panic!() };
    assert_eq!(&*h.ints(&V(elems)), &[1, 0, 0]);
}

/// Select blends into a side held only by the select, and leaves a side held elsewhere as it was.
#[test]
fn select_writes_in_place_only_into_an_unshared_side() {
    let blend = |h: &mut Heap, share_then: bool, share_other: bool| {
        let mask = h.leaf(ColData::u8(vec![1, 0, 1, 0]));
        let then = h.leaf(ColData::i64(vec![10, 11, 12, 13]));
        let other = h.leaf(ColData::i64(vec![20, 21, 22, 23]));
        let keep_t = share_then.then(|| h.handle(then.id()));
        let keep_o = share_other.then(|| h.handle(other.id()));
        let out = h.select(mask, then, other);
        assert_eq!(&*h.ints(&out), &[10, 21, 12, 23]);
        if let Some(t) = keep_t { assert_eq!(&*h.ints(&t), &[10, 11, 12, 13], "a shared then is untouched"); }
        if let Some(o) = keep_o { assert_eq!(&*h.ints(&o), &[20, 21, 22, 23], "a shared other is untouched"); }
    };
    let mut h = Heap::new();
    for (t, o) in [(false, false), (true, false), (false, true), (true, true)] { blend(&mut h, t, o); }
    // A side that is affine (row numbers) is read, not written.
    let mask = h.leaf(ColData::u8(vec![1, 0, 1]));
    let then = h.leaf(ColData::i64(vec![7, 7, 7]));
    let rows = h.affine_leaf(Affine::iota(3));
    let out = h.select(mask, then, rows);
    assert_eq!(&*h.ints(&out), &[7, 1, 7]);
    // Bytes against words, and a constant against words: written into the words.
    let mask = h.leaf(ColData::u8(vec![1, 0]));
    let (bytes, words) = (h.leaf(ColData::u8(vec![1, 2])), h.leaf(ColData::i64(vec![300, 400])));
    let out = h.select(mask, bytes, words);
    assert_eq!(&*h.ints(&out), &[1, 400]);
    let mask = h.leaf(ColData::u8(vec![1, 0]));
    let (k, words) = (h.affine_leaf(Affine::constant(5, 2)), h.leaf(ColData::i64(vec![300, 400])));
    let out = h.select(mask, k, words);
    assert_eq!(&*h.ints(&out), &[5, 400]);
    // Bytes blend as bytes.
    let mask = h.leaf(ColData::u8(vec![0, 1]));
    let (a, b) = (h.leaf(ColData::u8(vec![1, 2])), h.leaf(ColData::u8(vec![3, 4])));
    let out = h.select(mask, a, b);
    assert_eq!(&*h.ints(&out), &[3, 2]);
}

/// Survey and find (from the December 3 review): targeted cases and a random test over routes with misses.
mod review_survey {
    use crate::flat::col::{ColData, Kind};
    use crate::flat::tests::Affine;
    use crate::flat::heap::{BoundsIn, Heap, TagsIn, V};
    use crate::Run;

    fn ints(h: &mut Heap, xs: &[i64]) -> V { h.leaf(ColData::i64(xs.to_vec())) }

    /// A sum of one constant tag (1) read through a route with a miss: the miss is lane 0 at its
    /// default, below every row of lane 1.
    #[test]
    fn const_tag_sum_through_a_miss() {
        let mut h = Heap::new();
        let (l0, l1) = (ints(&mut h, &[]), ints(&mut h, &[0]));
        let y = h.sum(TagsIn::Const { tag: 1, rows: 1 }, [l0, l1]);
        assert_eq!(h.const_tag(y.id()), Some(1));
        // x = [miss, y[0]], sorted: (0, 0) < (1, 0).
        let x = h.gather(&[&y], &[0, 0], &[usize::MAX, 0]);
        assert!(h.peek(&x).is_some());
        let s = h.signs(x.id(), x.id(), &[0], &[1]);
        assert_eq!(s, vec![-1], "signs: the miss is below");
        assert_eq!(h.survey(&x, &y), vec![Run::A(0, 1), Run::Both(1, 2, 0, 1)]);
    }

    /// A route over a product of no rows (its leaf has no column): every row a miss, which reads
    /// as zero, against a row holding 3.
    #[test]
    fn no_column_leaf_through_a_miss() {
        let mut h = Heap::new();
        let e = h.empty_leaf(Kind::Int);
        let u = h.unit(0);
        let base = h.prod([e, u]);
        let x = h.gather(&[&base], &[0], &[0]);
        let (three, u1) = (ints(&mut h, &[3]), h.unit(1));
        let y = h.prod([three, u1]);
        assert_eq!(h.signs(x.id(), y.id(), &[0], &[0]), vec![-1], "signs: zero below three");
        assert_eq!(h.survey(&x, &y), vec![Run::A(0, 1), Run::B(0, 1)]);
    }

    /// The same through a sum whose lane 0 holds no rows (a no-column leaf, as gather makes it):
    /// a miss is lane 0 at zero, below lane 0 at 5.
    #[test]
    fn empty_lane_zero_through_a_miss() {
        let mut h = Heap::new();
        let (l0, l1) = (h.empty_leaf(Kind::Int), ints(&mut h, &[9]));
        let base = h.sum(TagsIn::Column { tags: vec![1], offs: vec![0] }, [l0, l1]);
        let x = h.gather(&[&base], &[0], &[usize::MAX]);
        let (m0, m1) = (ints(&mut h, &[5]), ints(&mut h, &[]));
        let y = h.sum(TagsIn::Column { tags: vec![0], offs: vec![0] }, [m0, m1]);
        assert_eq!(h.signs(x.id(), y.id(), &[0], &[0]), vec![-1], "signs: zero below five");
        assert_eq!(h.survey(&x, &y), vec![Run::A(0, 1), Run::B(0, 1)]);
    }

    /// A route stored with a position past its base's rows (`route_to` does not normalise them
    /// to -1, as gather does), over a product of an affine leaf: the row should read as zero.
    #[test]
    fn route_to_past_the_end_over_affine() {
        let mut h = Heap::new();
        let a = h.affine_leaf(Affine::iota(3));
        let u = h.unit(3);
        let base = h.prod([a, u]);
        let pos = ints(&mut h, &[7]);
        let x = h.route_to(&base, &pos);
        let (z, u1) = (ints(&mut h, &[0]), h.unit(1));
        let y = h.prod([z, u1]);
        assert_eq!(h.survey(&x, &y), vec![Run::Both(0, 1, 0, 1)]);
    }

    // ---- random: routes with misses, constant tags, strides, affine and no-column leaves ----

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
        fn below(&mut self, k: u64) -> u64 { self.next() % k }
    }

    #[derive(Clone, Debug)]
    enum Sh { Int, Byte, Float, Affine, Prod(Vec<Sh>), Sum(Vec<Sh>), List(Box<Sh>) }

    fn shape(r: &mut Rng, depth: u32) -> Sh {
        let leaf = |r: &mut Rng| match r.below(4) { 0 => Sh::Int, 1 => Sh::Byte, 2 => Sh::Float, _ => Sh::Affine };
        if depth == 0 { return leaf(r); }
        match r.below(6) {
            0 | 1 => leaf(r),
            2 => Sh::Prod((0..r.below(4)).map(|_| shape(r, depth - 1)).collect()),
            3 => Sh::Sum((0..2 + r.below(2)).map(|_| shape(r, depth - 1)).collect()),
            _ => Sh::List(Box::new(shape(r, depth - 1))),
        }
    }

    fn value(h: &mut Heap, r: &mut Rng, sh: &Sh, n: usize) -> V {
        match sh {
            Sh::Int | Sh::Byte | Sh::Float | Sh::Affine if n == 0 && std::env::var("REVIEW_NONONE").is_err() && r.below(2) == 0 => {
                let k = match sh { Sh::Float => Kind::F64, _ => Kind::Int };
                h.empty_leaf(k)
            }
            Sh::Int => h.leaf(ColData::i64((0..n).map(|_| r.below(5) as i64 - 2).collect())),
            Sh::Byte => h.leaf(ColData::u8((0..n).map(|_| r.below(4) as u8).collect())),
            Sh::Float => h.leaf(ColData::f64((0..n).map(|_| [-0.5, 0.0, 1.5, f64::INFINITY][r.below(4) as usize]).collect())),
            Sh::Affine => h.affine_leaf(Affine { a: r.below(5) as i64 - 2, b: r.below(3) as i64 - 1, len: n }),
            Sh::Prod(fs) if fs.is_empty() => h.unit(n),
            Sh::Prod(fs) => { let vs: Vec<V> = fs.iter().map(|f| value(h, r, f, n)).collect(); h.prod(vs) }
            Sh::Sum(ls) => {
                if std::env::var("REVIEW_NOCONST").is_err() && r.below(3) == 0 {
                    // One constant tag.
                    let t = r.below(ls.len() as u64) as usize;
                    let lanes: Vec<V> = ls.iter().enumerate().map(|(l, s)| value(h, r, s, if l == t { n } else { 0 })).collect();
                    return h.sum(TagsIn::Const { tag: t, rows: n }, lanes);
                }
                let tags: Vec<u8> = (0..n).map(|_| r.below(ls.len() as u64) as u8).collect();
                let mut count = vec![0i64; ls.len()];
                let offs: Vec<i64> = tags.iter().map(|&t| { count[t as usize] += 1; count[t as usize] - 1 }).collect();
                let lanes: Vec<V> = ls.iter().zip(&count).map(|(l, &c)| value(h, r, l, c as usize)).collect();
                h.sum(TagsIn::Column { tags, offs }, lanes)
            }
            Sh::List(e) => {
                match r.below(4) {
                    0 => { let k = r.below(3) as usize; let el = value(h, r, e, k * n); h.list(BoundsIn::Stride { k, rows: n }, el) }
                    _ => {
                        let mut ends = Vec::with_capacity(n);
                        let mut total = 0;
                        for _ in 0..n { total += r.below(4) as usize; ends.push(total); }
                        let elems = value(h, r, e, total);
                        h.list_with(ends, elems)
                    }
                }
            }
        }
    }

    /// Sorted rows of `v` at `picks` (some misses): a route over `v` in sorted order, and a copy
    /// of the same rows.
    fn sorted_route(h: &mut Heap, v: &V, picks: &[usize]) -> (V, V) {
        let k = picks.len();
        let copy = h.gather_copy(&[v], &vec![0; k], picks);
        let (perm, _) = h.sort_rows(&copy, crate::flat::heap::Ends::wide(&[k as i64]));
        let q: Vec<usize> = perm.iter().map(|&i| picks[i]).collect();
        let route = h.gather(&[v], &vec![0; k], &q);
        let sorted_copy = h.gather_copy(&[v], &vec![0; k], &q);
        (route, sorted_copy)
    }

    fn picks(r: &mut Rng, k: usize, n: usize) -> Vec<usize> {
        (0..k).map(|_| match r.below(5) { 0 => usize::MAX, _ => r.below(n.max(1) as u64) as usize }).collect()
    }

    fn expect_runs(h: &Heap, a: &V, n: usize, b: &V, m: usize) -> Vec<Run> {
        let cmp = |p: &V, i: usize, q: &V, j: usize| h.signs(p.id(), q.id(), &[i], &[j])[0];
        let (mut i, mut j, mut out) = (0, 0, Vec::new());
        while i < n || j < m {
            if j == m { out.push(Run::A(i, n)); break; }
            if i == n { out.push(Run::B(j, m)); break; }
            let s = cmp(a, i, b, j);
            let (si, sj) = (i, j);
            if s < 0 { while i < n && cmp(a, i, b, j) < 0 { i += 1; } out.push(Run::A(si, i)); }
            else if s > 0 { while j < m && cmp(a, i, b, j) > 0 { j += 1; } out.push(Run::B(sj, j)); }
            else {
                while i < n && cmp(a, i, a, si) == 0 { i += 1; }
                while j < m && cmp(b, j, a, si) == 0 { j += 1; }
                out.push(Run::Both(si, i, sj, j));
            }
        }
        out
    }

    /// Survey of routes with misses against copies of the same rows, and both against a merge by
    /// `signs` on the copies.
    #[test]
    fn survey_through_routes_with_misses() {
        let mut r = Rng(0x0ddb_1a5e_57a1_1000);
        let mut fails = Vec::new();
        let cases: usize = std::env::var("REVIEW_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(3000);
        let depth: u32 = std::env::var("REVIEW_DEPTH").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
        for case in 0..cases {
            let sh = shape(&mut r, depth);
            let (n, ka, kb) = (r.below(12) as usize, 1 + r.below(20) as usize, 1 + r.below(20) as usize);
            let mut h = Heap::new();
            let v = value(&mut h, &mut r, &sh, n);
            if matches!(h.header(&v).kind, crate::flat::heap::NodeKind::Leaf { .. }) { continue; }
            let (pa, pb) = (picks(&mut r, ka, n), picks(&mut r, kb, n));
            let (ra, ca) = sorted_route(&mut h, &v, &pa);
            let (rb, cb) = sorted_route(&mut h, &v, &pb);
            let expect = expect_runs(&h, &ca, ka, &cb, kb);
            let copies = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h.survey(&ca, &cb)));
            let routes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h.survey(&ra, &rb)));
            let mixed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| h.survey(&ra, &cb)));
            let ok = |x: &std::thread::Result<Vec<Run>>| matches!(x, Ok(v) if *v == expect);
            if !(ok(&copies) && ok(&routes) && ok(&mixed)) {
                fails.push(format!("case {case} {sh:?} n={n}: copies ok {} routes ok {} mixed ok {}", ok(&copies), ok(&routes), ok(&mixed)));
            }
        }
        assert!(fails.is_empty(), "{} failures, first: {:#?}", fails.len(), &fails[..fails.len().min(8)]);
    }

    /// Find with a haystack that is a route with misses, against `signs` on copies.
    #[test]
    fn find_through_routed_haystack_with_misses() {
        let mut r = Rng(0xfeed_f00d_1234_5679);
        let mut fails = Vec::new();
        let cases: usize = std::env::var("REVIEW_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(2000);
        let depth: u32 = std::env::var("REVIEW_DEPTH").ok().and_then(|s| s.parse().ok()).unwrap_or(2);
        for case in 0..cases {
            let sh = shape(&mut r, depth);
            let (n, kh, kn) = (r.below(12) as usize, 1 + r.below(20) as usize, 1 + r.below(8) as usize);
            let mut h = Heap::new();
            let v = value(&mut h, &mut r, &sh, n);
            if matches!(h.header(&v).kind, crate::flat::heap::NodeKind::Leaf { .. }) { continue; }
            let ph = picks(&mut r, kh, n);
            let (hay, hay_copy) = sorted_route(&mut h, &v, &ph);
            let pn = picks(&mut r, kn, n);
            let needles = h.gather_copy(&[&v], &vec![0; kn], &pn);
            let expect: Vec<(i64, i64)> = (0..kn).map(|i| {
                let s = h.signs(needles.id(), hay_copy.id(), &vec![i; kh], &(0..kh).collect::<Vec<_>>());
                (s.iter().filter(|&&x| x > 0).count() as i64, s.iter().filter(|&&x| x >= 0).count() as i64)
            }).collect();
            let (nl, hl) = (h.list_with(vec![kn], needles), h.list_with(vec![kh], hay));
            let x = h.prod([nl, hl]);
            let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let out = h.find(x);
                let crate::flat::inspect::Plain::List(_, pair) = h.plain(&out) else { panic!() };
                let crate::flat::inspect::Plain::Tuple(fields) = *pair else { panic!() };
                let (crate::flat::inspect::Plain::Ints(lo), crate::flat::inspect::Plain::Ints(hi)) = (&fields[0], &fields[1]) else { panic!() };
                lo.iter().copied().zip(hi.iter().copied()).collect::<Vec<(i64, i64)>>()
            }));
            if !matches!(&got, Ok(g) if *g == expect) { fails.push(format!("case {case} {sh:?}: {:?} vs {expect:?}", got.as_ref().ok())); }
        }
        assert!(fails.is_empty(), "{} failures, first: {:#?}", fails.len(), &fails[..fails.len().min(8)]);
    }
}


/// The sort against an oracle that does not share code with the
/// engine, a plain Rust stable sort of decoded rows, over storages and constructors the other
/// random tests do not make (wide integers, all bytes, -0.0 and NaN, affine slopes, stride and
/// one-per-row lists, constant-tag sums, sums whose lane offsets do not rise, routes).
mod review_sort {
    use crate::flat::col::{key, ColData, ColRef};
    use crate::flat::tests::Affine;
    use crate::flat::heap::{BoundsIn, Ends, Heap, NodeKind, TagsIn, NONE, V};

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; self.0 }
        fn below(&mut self, k: u64) -> u64 { self.next() % k }
    }

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum R { I(i64), F(u64), T(Vec<R>), S(usize, Box<R>), L(Vec<R>) }

    /// Row `i` of node `n`, read through routes.
    fn row(h: &Heap, n: usize, i: usize) -> R {
        match h.hdrs[n].kind {
            NodeKind::Opaque(_) => unreachable!("no concrete opaque values"),
            NodeKind::Select { base, positions } => { let p = h.positions_of(positions, h.hdrs[base].rows)[i]; row(h, base, p) }
            NodeKind::Leaf { col, .. } => {
                assert!(col != NONE, "a no-column leaf read at a row");
                match h.col(col) {
                    c @ ColRef::Int(_) => R::I(c.int(i)),
                    ColRef::F64(s) => R::F(key(s[i])),
                }
            }
            NodeKind::Prod { start, n: k } => R::T(h.kids[start..start + k].iter().map(|&c| row(h, c, i)).collect()),
            NodeKind::Sum { start, .. } => { let (l, o) = h.lanes_of(n, &[i]); R::S(l[0], Box::new(row(h, h.kids[start + l[0]], o[0]))) }
            NodeKind::List { elems, .. } => { let (a, z) = h.spans_of(n, &[i])[0]; R::L((a..z).map(|e| row(h, elems, e)).collect()) }
        }
    }

    #[derive(Clone, Debug)]
    enum Sh { Int, Wide, Byte, Float, Const, Slope, Unit, Prod(Vec<Sh>), Sum(Vec<Sh>), List(Box<Sh>) }

    fn shape(r: &mut Rng, depth: u32) -> Sh {
        let leaf = |r: &mut Rng| match r.below(7) { 0 => Sh::Int, 1 => Sh::Wide, 2 => Sh::Byte, 3 => Sh::Float, 4 => Sh::Const, 5 => Sh::Slope, _ => Sh::Unit };
        if depth == 0 { return leaf(r); }
        match r.below(7) {
            0 | 1 => leaf(r),
            2 => Sh::Prod((0..1 + r.below(3)).map(|_| shape(r, depth - 1)).collect()),
            3 => Sh::Sum((0..1 + r.below(3)).map(|_| shape(r, depth - 1)).collect()),
            _ => Sh::List(Box::new(shape(r, depth - 1))),
        }
    }

    fn value(h: &mut Heap, r: &mut Rng, sh: &Sh, n: usize) -> V {
        let v = match sh {
            Sh::Int => h.leaf(ColData::i64((0..n).map(|_| r.below(4) as i64 - 2).collect())),
            Sh::Wide => h.leaf(ColData::i64((0..n).map(|_| if r.below(3) == 0 { 1 } else { r.next() as i64 }).collect())),
            Sh::Byte => h.leaf(ColData::u8((0..n).map(|_| if r.below(2) == 0 { r.below(3) as u8 } else { 253 + r.below(3) as u8 }).collect())),
            Sh::Float => h.leaf(ColData::f64((0..n).map(|_| [-0.0, 0.0, 1.5, -1.5, f64::NAN, -f64::NAN, f64::NEG_INFINITY][r.below(7) as usize]).collect())),
            Sh::Const => h.affine_leaf(Affine::constant(r.below(5) as i64 - 2, n)),
            Sh::Slope => { let b = [-3i64, -1, 1, 2][r.below(4) as usize]; h.affine_leaf(Affine { a: r.below(7) as i64 - 3, b, len: n }) }
            Sh::Unit => h.unit(n),
            Sh::Prod(fs) if fs.is_empty() => h.unit(n),
            Sh::Prod(fs) => { let vs: Vec<V> = fs.iter().map(|f| value(h, r, f, n)).collect(); h.prod(vs) }
            Sh::Sum(ls) => {
                if r.below(4) == 0 {
                    // Every row in one lane.
                    let tag = r.below(ls.len() as u64) as usize;
                    let lanes: Vec<V> = ls.iter().enumerate().map(|(l, s)| value(h, r, s, if l == tag { n } else { 0 })).collect();
                    h.sum(TagsIn::Const { tag, rows: n }, lanes)
                } else {
                    let tags: Vec<u8> = (0..n).map(|_| r.below(ls.len() as u64) as u8).collect();
                    let mut count = vec![0usize; ls.len()];
                    for &t in &tags { count[t as usize] += 1; }
                    // Each lane's offsets a random permutation of its rows, so they need not rise.
                    let mut perms: Vec<Vec<i64>> = count.iter().map(|&c| {
                        let mut p: Vec<i64> = (0..c as i64).collect();
                        for i in (1..p.len()).rev() { let j = r.below(i as u64 + 1) as usize; p.swap(i, j); }
                        p
                    }).collect();
                    let offs: Vec<i64> = tags.iter().map(|&t| perms[t as usize].pop().unwrap()).collect();
                    let lanes: Vec<V> = ls.iter().zip(&count).map(|(l, &c)| value(h, r, l, c)).collect();
                    h.sum(TagsIn::Column { tags, offs }, lanes)
                }
            }
            Sh::List(e) => match r.below(5) {
                0 => { let k = r.below(4) as usize; let el = value(h, r, e, k * n); h.list(BoundsIn::Stride { k, rows: n }, el) }
                1 => { let el = value(h, r, e, n); h.list(BoundsIn::Stride { k: 1, rows: n }, el) }
                _ => {
                    let mut ends = Vec::with_capacity(n);
                    let mut total = 0;
                    for _ in 0..n { total += if r.below(6) == 0 { r.below(24) } else { r.below(4) } as usize; ends.push(total); }
                    let el = value(h, r, e, total);
                    h.list_with(ends, el)
                }
            },
        };
        // Sometimes a route over a bigger value instead.
        if n > 0 && r.below(5) == 0 {
            let big = n + r.below(5) as usize;
            let base = value(h, r, sh, big);
            let picks: Vec<usize> = (0..n).map(|_| r.below(big as u64) as usize).collect();
            let g = h.gather(&[&base], &vec![0; n], &picks);
            h.release(base);
            h.release(v);
            return g;
        }
        v
    }

    fn check(h: &mut Heap, v: &V, n: usize, ends: &[i64], ctx: &str) {
        let rows: Vec<R> = (0..n).map(|i| row(h, v.id(), i)).collect();
        let mut expect = Vec::new();
        let mut a = 0;
        let mut starts = vec![false; n];
        for &z in ends {
            let z = z as usize;
            let mut seg: Vec<usize> = (a..z).collect();
            seg.sort_by(|&x, &y| rows[x].cmp(&rows[y]));
            for (k, &i) in seg.iter().enumerate() { starts[a + k] = k == 0 || rows[i] != rows[seg[k - 1]]; }
            expect.extend(seg);
            a = z;
        }
        // Without emitting rows, which lets a product hand later fields only its tied positions.
        let (perm, st) = h.sort_rows(v, Ends::wide(ends));
        assert_eq!((perm, st), (expect.clone(), starts.clone()), "{ctx}: permutation and run starts, rows not emitted");
        let (perm, st, sorted) = h.sort_within(v.id(), &Ends::wide(ends), true);
        assert_eq!(perm, expect, "{ctx}: permutation");
        assert_eq!(st, starts, "{ctx}: run starts");
        let sorted = sorted.unwrap();
        for q in 0..n {
            assert_eq!(row(h, sorted.id(), q), rows[perm[q]], "{ctx}: emitted row {q}");
        }
        // Sorted again through a node of the emitted shape (exercises it as input too).
        let (perm2, _) = h.sort_rows(&sorted, Ends::wide(ends));
        let mut s2: Vec<usize> = perm2.clone(); s2.sort();
        assert_eq!(perm2, s2, "{ctx}: the emitted rows sort as already sorted");
    }

    #[test]
    fn sort_agrees_with_rust_sort_of_rows() {
        let mut r = Rng(0xdead_beef_0123_4567);
        for case in 0..20000 {
            let sh = shape(&mut r, 3);
            let n = 1 + r.below(if case % 10 == 0 { 700 } else { 60 }) as usize;
            let mut h = Heap::new();
            let v = value(&mut h, &mut r, &sh, n);
            let mut ends: Vec<i64> = (1..n).filter(|_| r.below(12) == 0).map(|i| i as i64).collect();
            ends.push(n as i64);
            check(&mut h, &v, n, &ends, &format!("case {case} {sh:?} n {n}"));
        }
    }

    /// Products led by a hash-like field that leaves a chosen share of rows tied (none, about
    /// four per value, long runs, all), and then fields that split no run, split a few, settle
    /// all, or are random shapes; sometimes read through a route. Sizes reach past the radix
    /// threshold, so a product sorts its later fields at every share of tied positions.
    #[test]
    fn sort_agrees_across_tied_fractions() {
        let mut r = Rng(0x5eed_71ed_f4ac_7104);
        for case in 0..400 {
            let n = 1 + r.below(if case % 4 == 0 { 5000 } else { 600 }) as usize;
            let big = n + r.below(3) as usize * n;
            let distinct = [big, (big / 4).max(1), (big / 300).max(1), 1][r.below(4) as usize] as u64;
            let mut h = Heap::new();
            let lead: Vec<i64> = (0..big).map(|_| (r.below(distinct) as i64).wrapping_mul(0x9e37_79b9_7f4a_7c15u64 as i64)).collect();
            let mut fields = vec![h.leaf(ColData::i64(lead.clone()))];
            for _ in 0..1 + r.below(3) {
                fields.push(match r.below(4) {
                    0 => h.leaf(ColData::i64(lead.iter().map(|&x| x >> 20).collect())),
                    1 => h.leaf(ColData::u8((0..big).map(|_| r.below(3) as u8).collect())),
                    2 => h.leaf(ColData::i64((0..big).map(|_| r.next() as i64).collect())),
                    _ => { let sh = shape(&mut r, 2); value(&mut h, &mut r, &sh, big) }
                });
            }
            let mut v = h.prod(fields);
            if big > n {
                let picks: Vec<usize> = (0..n).map(|_| r.below(big as u64) as usize).collect();
                let g = h.gather(&[&v], &vec![0; n], &picks);
                h.release(v);
                v = g;
            }
            let mut ends: Vec<i64> = (1..n).filter(|_| r.below(2000) == 0).map(|i| i as i64).collect();
            ends.push(n as i64);
            check(&mut h, &v, n, &ends, &format!("case {case} n {n} distinct {distinct}"));
        }
    }

    /// Lists of `sh` whose rows share long prefixes, as sort_by and sort_limit see them.
    fn shared_prefix_list(h: &mut Heap, r: &mut Rng, sh: &Sh, rows: usize) -> (V, Vec<Vec<R>>) {
        let long = 1 + r.below(30) as usize;
        let elems = value(h, r, sh, long + rows);
        let (mut ends, mut picks) = (Vec::new(), Vec::new());
        for _ in 0..rows {
            let len = if r.below(3) == 0 { long } else { r.below(long as u64 + 1) as usize };
            picks.extend(0..len);
            for _ in 0..r.below(3) { picks.push(long + r.below(rows as u64) as usize); }
            ends.push(picks.len());
        }
        let el = h.gather_copy(&[&elems], &vec![0; picks.len()], &picks);
        let el_rows: Vec<R> = (0..picks.len()).map(|e| row(h, el.id(), e)).collect();
        let mut a = 0;
        let decoded = ends.iter().map(|&z| { let x = el_rows[a..z].to_vec(); a = z; x }).collect();
        h.release(elems);
        (h.list_with(ends, el), decoded)
    }

    #[test]
    fn sort_limit_agrees_with_rust() {
        let mut r = Rng(0x0f0f_1234_5678_9abc);
        for case in 0..800 {
            let sh = shape(&mut r, 2);
            let rows = 1 + r.below(12) as usize;
            let k = r.below(5) as usize;
            let mut h = Heap::new();
            let (x, decoded) = shared_prefix_list(&mut h, &mut r, &sh, rows);
            let out = h.sort_limit(x, k);
            for (i, d) in decoded.iter().enumerate() {
                let mut d = d.clone();
                d.sort();
                d.truncate(k);
                assert_eq!(row(&h, out.id(), i), R::L(d), "case {case} {sh:?} k {k} row {i}");
            }
        }
    }

    #[test]
    fn sort_by_agrees_with_rust() {
        let mut r = Rng(0x7777_8888_9999_aaaa);
        for case in 0..800 {
            let (sk, sv) = (shape(&mut r, 2), shape(&mut r, 1));
            let rows = 1 + r.below(10) as usize;
            let mut h = Heap::new();
            let (kl, kd) = shared_prefix_list(&mut h, &mut r, &sk, rows);
            let total = h.ends(kl.id()).total();
            let vals = value(&mut h, &mut r, &sv, total);
            let vd: Vec<R> = (0..total).map(|e| row(&h, vals.id(), e)).collect();
            let ke = h.elems_of(kl.id());
            let ke = h.handle(ke);
            let pair = h.prod([ke, vals]);
            let x = h.list_like(kl.id(), pair);
            h.release(kl);
            let out = h.sort_by(x);
            let (mut a, mut run, mut prev): (usize, i64, Option<R>) = (0, -1, None);
            for (i, kr) in kd.iter().enumerate() {
                let mut els: Vec<(R, R)> = kr.iter().cloned().zip(vd[a..a + kr.len()].iter().cloned()).collect();
                a += kr.len();
                els.sort_by(|x, y| x.0.cmp(&y.0));
                let mut exp = Vec::new();
                for (j, (k, v)) in els.into_iter().enumerate() {
                    if j == 0 || prev.as_ref() != Some(&k) { run += 1; }
                    prev = Some(k.clone());
                    exp.push(R::T(vec![k, v, R::I(run)]));
                }
                prev = None;
                assert_eq!(row(&h, out.id(), i), R::L(exp), "case {case} {sk:?} {sv:?} row {i}");
            }
        }
    }

    /// Sorting keys that are already sorted, which the sort answers from one pass over the leading
    /// leaf when it can: the same rows, values and runs as sorting the keys from scratch.
    #[test]
    fn sort_by_of_sorted_keys_agrees_with_rust() {
        let mut r = Rng(0x0bad_cafe_f00d_1234);
        for case in 0..800 {
            let (sk, sv) = (shape(&mut r, 2), shape(&mut r, 1));
            let rows = 1 + r.below(10) as usize;
            let mut h = Heap::new();
            let (kl, kd) = shared_prefix_list(&mut h, &mut r, &sk, rows);
            let total = h.ends(kl.id()).total();
            let vals = value(&mut h, &mut r, &sv, total);
            let vd: Vec<R> = (0..total).map(|e| row(&h, vals.id(), e)).collect();
            let ke = h.elems_of(kl.id());
            let ends: Vec<i64> = h.ends(kl.id()).iter().map(|z| z as i64).collect();
            let (_, _, sorted) = h.sort_within(ke, &Ends::wide(&ends), true);
            let pair = h.prod([sorted.unwrap(), vals]);
            let x = h.list_like(kl.id(), pair);
            h.release(kl);
            let out = h.sort_by(x);
            let (mut a, mut run, mut prev): (usize, i64, Option<R>) = (0, -1, None);
            for (i, kr) in kd.iter().enumerate() {
                let mut ks: Vec<R> = kr.clone();
                ks.sort();
                let els: Vec<(R, R)> = ks.into_iter().zip(vd[a..a + kr.len()].iter().cloned()).collect();
                a += kr.len();
                let mut exp = Vec::new();
                for (j, (k, v)) in els.into_iter().enumerate() {
                    if j == 0 || prev.as_ref() != Some(&k) { run += 1; }
                    prev = Some(k.clone());
                    exp.push(R::T(vec![k, v, R::I(run)]));
                }
                prev = None;
                assert_eq!(row(&h, out.id(), i), R::L(exp), "case {case} {sk:?} {sv:?} row {i}");
            }
        }
    }

    /// Rows already in order come back as the node itself, with no permutation, when the leading
    /// leaf says so: a leaf that does not descend within its segments, or a product whose leading
    /// leaf ascends. Equal leading values under a second field, and a descent, take the sort.
    #[test]
    fn rows_in_order_move_nothing() {
        let ends = [3i64, 3, 7];
        let sorted = |h: &mut Heap, v: &V| { let (perm, starts, out) = h.sort_within(v.id(), &Ends::wide(&ends), true); (perm, starts, out.unwrap().id() == v.id()) };
        let mut h = Heap::new();
        // A leaf: rows 0..3 and 3..7, with equal neighbours, and the drop at the segment boundary.
        let leaf = h.leaf(ColData::i64(vec![1, 2, 2, -5, 0, 0, 9]));
        assert_eq!(sorted(&mut h, &leaf), ((0..7).collect(), vec![true, true, false, true, true, false, true], true));
        let bytes = h.leaf(ColData::u8(vec![1, 1, 7, 0, 3, 200, 255]));
        assert_eq!(sorted(&mut h, &bytes).2, true);
        let floats = h.leaf(ColData::f64(vec![-0.0, 0.0, 1.0, f64::NEG_INFINITY, -1.0, 2.0, f64::NAN]));
        assert_eq!(sorted(&mut h, &floats), ((0..7).collect(), vec![true; 7], true));
        // A product whose leading leaf ascends: every row its own run, whatever the second field.
        let (a, b) = (h.leaf(ColData::i64(vec![1, 2, 3, 0, 1, 2, 3])), h.leaf(ColData::i64(vec![9, 0, 5, 9, 0, 5, 1])));
        let p = h.prod([a, b]);
        assert_eq!(sorted(&mut h, &p), ((0..7).collect(), vec![true; 7], true));
        // Equal leading values under a second field: sorted by the sort, here moving rows 1 and 2.
        let (a, b) = (h.leaf(ColData::i64(vec![1, 2, 2, 0, 1, 2, 3])), h.leaf(ColData::i64(vec![0, 5, 4, 0, 0, 0, 0])));
        let p = h.prod([a, b]);
        let (perm, _, same) = sorted(&mut h, &p);
        assert_eq!((perm, same), (vec![0, 2, 1, 3, 4, 5, 6], false));
        // A descent inside a segment.
        let down = h.leaf(ColData::i64(vec![1, 2, 3, 4, 6, 5, 7]));
        let (perm, _, same) = sorted(&mut h, &down);
        assert_eq!((perm, same), (vec![0, 1, 2, 3, 5, 4, 6], false));
    }

}

#[test]
fn div_and_rem_by_a_constant_agree_with_wrapping_div() {
    use crate::flat::kernels::wise::Bin;
    use crate::Scalar;
    let mut xs: Vec<i64> = vec![0, 1, -1, 2, -2, 59, 60, 61, -59, -60, -61, i64::MAX, i64::MIN, i64::MIN + 1, i64::MAX - 1];
    let mut r: u64 = 0x9E3779B97F4A7C15;
    for _ in 0..2000 { r ^= r << 13; r ^= r >> 7; r ^= r << 17; xs.push(r as i64); xs.push((r as i64) >> (r % 63)); }
    let ks: Vec<i64> = vec![2, 3, 7, 10, 60, 64, 1 << 32, 1000003, i64::MAX, -2, -3, -60, -64, -(1 << 40), i64::MIN + 1];
    for &k in &ks {
        for (op, f) in [(Bin::Div, i64::wrapping_div as fn(i64, i64) -> i64), (Bin::Rem, i64::wrapping_rem)] {
            let mut h = crate::flat::heap::Heap::new();
            let a = h.leaf(crate::flat::col::ColData::i64(xs.clone()));
            let out = h.bin_k(a, op, Scalar::Int(k), false);
            let want: Vec<i64> = xs.iter().map(|&x| f(x, k)).collect();
            assert_eq!(h.ints(&out).to_vec(), want, "{op:?} by {k}");
        }
    }
}

#[test]
fn a_list_literal_compares_against_each_row() {
    // The literal is routed to every row for the comparison.
    let g = crate::optimize(&crate::parse_ml("(input, [1, 2]) eq").unwrap());
    let input = col::list(vec![2, 2, 4, 6], col::ints(vec![1, 2, 1, 2, 2, 1]));
    let mut h = Heap::new();
    let x = input.import(&mut h);
    let out = h.eval(&g, x).unwrap();
    assert_eq!(h.ints(&out).to_vec(), vec![1, 0, 1, 0]);
}

#[test]
fn publication_puts_sum_lanes_in_row_order() {
    // Rows: lane 1 at 2, lane 0 at 1, lane 1 at 0; lane 0 holds a row no tag names.
    use crate::flat::heap::TagsIn;
    let mut h = Heap::new();
    let (l0, l1) = (ints(&mut h, &[10, 11]), ints(&mut h, &[20, 21, 22]));
    let s = h.sum(TagsIn::Column { tags: vec![1, 0, 1], offs: vec![2, 1, 0] }, [l0, l1]);
    let want = col::sum(vec![1, 0, 1], vec![col::ints(vec![11]), col::ints(vec![22, 20])]);
    assert_eq!(col::finish(&mut h, s), want);
}

#[test]
fn publication_preserves_computed_float_bits() {
    // Compare the working column to the published result, including NaN payloads.
    let specials = [f64::NEG_INFINITY, -2.5, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN, -f64::NAN, f64::from_bits(0x7ff0_0000_0000_0001)];
    let (a, b): (Vec<f64>, Vec<f64>) = specials.iter().flat_map(|&x| specials.iter().map(move |&y| (x, y))).unzip();
    let pairs = col::prod(vec![col::floats(a.clone()), col::floats(b)]);
    let lists = col::list(vec![3, 6, 9, 12, 15, 18, 21, 24, 27], col::floats(a[..27].to_vec()));
    for (src, input) in [
        ("let (x, y) = input in (x, y) add", &pairs), ("let (x, y) = input in (x, y) sub", &pairs),
        ("let (x, y) = input in (x, y) mul", &pairs), ("let (x, y) = input in (x, y) div", &pairs),
        ("let (x, y) = input in (x, 1.5) add", &pairs), ("let (x, y) = input in x neg", &pairs),
        ("let (x, y) = input in (x, y) min", &pairs), ("input fold_add", &lists), ("input fold_mul", &lists),
        ("input scan_add", &lists), ("input scan_mul", &lists),
    ] {
        let g = crate::optimize(&crate::parse_ml(src).unwrap());
        let want = crate::eval_graph(&g, input.clone());
        let mut h = Heap::new();
        let x = input.import(&mut h);
        let out = h.eval(&g, x).unwrap();
        let (column, field) = if src.contains(" scan_") {
            (h.split_list(out).1, want.root().child(0).unwrap())
        } else {
            (out, want.root())
        };
        let bits = |xs: &[f64]| xs.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(h.floats(&column)), bits(field.floats()), "{src}");
    }
}

#[test]
fn ranges_and_limits_at_the_edges_of_i64() {
    // A range near `i64::MAX` on a row that does not start at element 0 overflowed; a sort limit of
    // `usize::MAX` overflowed. Check the actual rows, including defaults on misses.
    let (min, max) = (i64::MIN, i64::MAX);
    let lists = |rows: &[&[i64]]| {
        let mut ends = Vec::new();
        let mut xs = Vec::new();
        for r in rows { xs.extend_from_slice(r); ends.push(xs.len()); }
        col::list(ends, col::ints(xs))
    };
    let triple = |lo: &[i64], hi: &[i64], l: col::Root| col::prod(vec![col::ints(lo.to_vec()), col::ints(hi.to_vec()), l]);
    let gr = "((input.0, input.1) range, input.2) gather";
    let cases: Vec<(String, col::Root)> = vec![
        (gr.into(), triple(&[0, max - 2, -3, 5], &[1, max, 2, 3], lists(&[&[1, 2], &[3, 4], &[5], &[6]]))),
        (gr.into(), triple(&[min, 0], &[min + 3, 1], lists(&[&[1, 2], &[3, 4]]))),
        (gr.into(), triple(&[max - 1], &[max], lists(&[&[1, 2]]))),
        (format!("{gr} fold_add"), triple(&[0, max - 2, 0], &[1, max, 1], lists(&[&[1, 2], &[3, 4], &[5]]))),
        ("input sort_limit 18446744073709551615".into(), lists(&[&[3, 1, 2], &[], &[5, 4]])),
    ];
    let answers = [
        lists(&[&[1], &[0, 0], &[0, 0, 0, 5, 0], &[]]),
        lists(&[&[0, 0, 0], &[3]]),
        lists(&[&[0]]),
        col::ints(vec![1, 0, 5]),
        lists(&[&[1, 2, 3], &[], &[4, 5]]),
    ];
    for ((src, input), want) in cases.into_iter().zip(answers) {
        let g = crate::optimize(&crate::parse_ml(&src).unwrap());
        assert_eq!(crate::eval_graph(&g, input), want, "{src}");
    }
}

/// Per-node typing includes dead nodes and omits the nodes of closed bodies.
mod typing {
    use crate::Shape as C;
    fn shapes() -> Vec<C> {
        let (i, f) = (C::Int, C::Float);
        let l = |s: C| C::List(Box::new(s));
        let p = |fs: &[C]| C::Prod(fs.to_vec());
        let s = |fs: &[C]| C::Sum(fs.to_vec());
        vec![
            i.clone(), f.clone(), l(i.clone()), l(f.clone()), l(l(i.clone())), l(p(&[i.clone(), i.clone()])), l(p(&[i.clone(), f.clone()])),
            l(p(&[f.clone(), i.clone()])), l(p(&[i.clone(), l(i.clone())])), l(s(&[i.clone(), f.clone()])), l(s(&[i.clone(), i.clone()])),
            p(&[i.clone(), i.clone()]), p(&[i.clone(), f.clone()]), p(&[f.clone(), f.clone()]), p(&[i.clone(), l(i.clone())]), p(&[f.clone(), l(i.clone())]),
            p(&[l(i.clone()), l(i.clone())]), p(&[l(i.clone()), l(f.clone())]), p(&[l(i.clone()), i.clone()]), p(&[l(i.clone())]),
            p(&[l(i.clone()), l(l(i.clone()))]), p(&[l(i.clone()), l(i.clone()), l(i.clone())]), p(&[i.clone(), s(&[i.clone(), f.clone()])]),
            p(&[p(&[i.clone(), i.clone()]), l(i.clone())]), p(&[p(&[i.clone(), f.clone()]), l(i.clone())]), p(&[l(i.clone()), p(&[i.clone(), i.clone()])]),
            s(&[i.clone(), f.clone()]), s(&[i.clone(), i.clone()]), s(&[l(i.clone()), l(i.clone())]), p(&[i.clone(), i.clone(), i.clone()]),
            l(p(&[l(i.clone()), i.clone()])), p(&[l(f.clone()), l(f.clone())]),
            C::Unit, l(C::Unit), p(&[C::Unit, l(i.clone())]), l(l(f.clone())), l(p(&[f.clone(), f.clone()])), s(&[C::Unit, i.clone()]),
            p(&[i.clone(), l(f.clone())]), l(p(&[i.clone(), i.clone(), i.clone()])), p(&[l(p(&[i.clone(), i.clone()])), l(p(&[i.clone(), i.clone()]))]),
        ]
    }

    fn programs() -> Vec<&'static str> {
        vec![
            "input : int", "input : float", "input : List(int)", "input : List(_)", "input : (int, _)", "input : (_, List(int))", "input : ()", "input : List((int, int))", "input : (float, float)", "enum N = I int | F float in input inject I", "enum N = I int | F float in input inject F", "enum O = None () | Some in input inject Some", "input clone map (x -> x)", "input len", "(input.0, input.1) add", "(input.0, input.1) sub", "(input.0, input.1) div", "(input.0, input.1) rem", "(input.0, input.1) min", "(input.0, input.1) xor", "(input.0, input.1) lt", "(input.0, input.1) eq", "(input.0, input.1, input.2) select", "input neg", "input to_float", "(input, 2) add", "(input, 2.5) mul", "(input, 2) rem", "(input, 2.5) rem", "(input, 3) lt", "(input, 2.5) ge", "(input, 7) and", "input shl_b64 3", "input enlist", "input zip", "input transpose", "input flatten", "input chunk 2", "input cut", "input unweave",
            "input filter", "input append", "input cap_list", "input cap_sum", "input gather", "input get", "input branch 2", "input unwrap",
            "input range", "input iota", "input unit", "input hash", "input sort_by", "input sort_limit 3", "input adjacent", "input find",
            "input fold_add", "input fold_mul", "input fold_min", "input fold_all", "input scan_add", "input scan_max", "input scan_any",
            "input split \",\"", "input chunk 0", "input branch 3", "input enlist zip", "input enlist append", "input map (x -> x.0)", "input map (x -> (x.0, x.1) lt)", "input map (x -> x len)", "input map (x -> x fold_add)", "input cap_list map ((a, b) -> (a, b) add)", "input sort_by map ((k, v, r) -> (k, r) add)", "(input.0 enlist, input.1) find", "input transpose zip", "input unweave", "input map (x -> x unit)", "input hash", "(input, input) cap_list", "input unit enlist", "input iota fold_max", "(input, 0) gather", "input parse_int", "input.0", "input.1", "input.2", "input clone", "input sort",
            "input map (x -> x)", "input map (x -> (x, 1) add)", "input match (0 (x -> x), 1 (x -> x))", "input match (0 (x -> (x, 1) add))",
            "let (s, xs) = input in (s, xs) fold ((a, x) -> (a, x) add)", "let (s, xs) = input in (s, xs) foldscan ((a, x) -> ((a, x) add, a))",
            "((input.0, input.1) range, input.2) gather",
        ]
    }

    #[test]
    fn node_shapes_cover_the_graph() {
        for src in programs() {
            let g = crate::optimize(&crate::parse_ml(src).unwrap());
            for shape in shapes() {
                let output = crate::node_shapes(&g, &shape).map(|nodes| {
                    assert_eq!(nodes.len(), g.node_count());
                    nodes[g.output()].clone()
                });
                assert_eq!(output, crate::shape_of(&g, &shape), "{src} on {shape}");
            }
        }
    }

    #[test]
    fn node_shapes_include_and_check_dead_nodes() {
        use crate::{Builder, NumOp, Op};
        let mut b = Builder::<NumOp>::default();
        let x = b.input();
        let len = b.add(Op::Len, vec![x]);
        b.tuple(vec![]);
        let list = C::List(Box::new(C::Int));
        assert_eq!(crate::node_shapes(&b.finish(len), &list).unwrap(), [list, C::Int, C::Unit]);

        let mut b = Builder::<NumOp>::default();
        let x = b.input();
        b.add(Op::Len, vec![x]);
        assert!(crate::node_shapes(&b.finish(x), &C::Int).is_err());
    }
}

#[test]
fn survey_counts_virtual_columns_wider_than_u32() {
    if usize::BITS <= 32 { return; }
    use crate::Run;
    let n = u32::MAX as usize;
    let mut h = Heap::new();
    let (a, b) = (h.unit(n + 3), h.unit(n));
    assert_eq!(h.survey(&a, &b), [Run::Both(0, n + 3, 0, n)]);
}

#[test]
fn survey_shared_prefix_can_end_inside_a_repeated_value() {
    use crate::Run;
    let mut h = Heap::new();
    let mut left: Vec<_> = (0..64).collect();
    left.extend([63, 63, 70]);
    let mut right: Vec<_> = (0..64).collect();
    right.extend([63, 65]);
    let (a, b) = (ints(&mut h, &left), ints(&mut h, &right));
    let mut expected: Vec<_> = (0..63).map(|i| Run::Both(i, i + 1, i, i + 1)).collect();
    expected.extend([Run::Both(63, 66, 63, 65), Run::B(65, 66), Run::A(66, 67)]);
    assert_eq!(h.survey(&a, &b), expected);
}

/// Unweave exposes the same local column as a leaf and as the original sum's tags.
#[test]
fn graph_returns_tags_alongside_the_sum_that_uses_them() {
    use crate::{Builder, NumOp, Op};
    let mut inner = Builder::<NumOp>::default();
    let x = inner.input();
    let pair = inner.tuple(vec![x, x]);
    let sum = inner.add(Op::Branch(2), vec![pair]);

    let mut b = Builder::<NumOp>::default();
    let list = b.input();
    let sums = b.add(Op::MapList(Box::new(inner.finish(sum))), vec![list]);
    let split = b.add(Op::Unweave, vec![sums]);
    let tags = b.add(Op::Field(0), vec![split]);
    let both = b.tuple(vec![tags, sums]);
    let graph = b.finish(both);
    let input = col::list(vec![2], col::ints(vec![0, 1]));
    let list = |xs| col::list(vec![2], xs);
    let sums = col::sum(vec![0, 1], vec![col::ints(vec![0]), col::ints(vec![1])]);
    assert_eq!(crate::eval_graph(&graph, input), col::prod(vec![list(col::bytes(vec![0, 1])), list(sums)]));
}

#[test]
fn float_immediates_preserve_order_keys() {
    use crate::flat::col::{f64_of_key, key};
    use crate::flat::kernels::wise::Bin;
    use crate::{Pred, Scalar};

    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let values = [-nan, f64::NEG_INFINITY, -0.0, 0.0, f64::INFINITY, f64::NAN, nan];
    let mut h = Heap::new();
    for c in values {
        let k = Scalar::Float(key(c));
        assert_eq!(f64_of_key(key(c)).to_bits(), c.to_bits());
        let x = h.leaf(ColData::f64(values.to_vec()));
        let mask = h.cmp_k(x, Pred::Lt, k);
        assert_eq!(&*h.ints(&mask), &values.map(|x| x.total_cmp(&c).is_lt() as i64));
        let x = h.leaf(ColData::f64(values.to_vec()));
        let mins = h.bin_k(x, Bin::Min, k, false);
        for (&got, x) in h.floats(&mins).iter().zip(values) {
            let want = if x.total_cmp(&c).is_lt() { x } else { c };
            assert_eq!(got.to_bits(), want.to_bits());
        }
    }
}

#[cfg(feature = "profile")]
#[test]
fn profile_names_decode_float_immediates_in_nested_calls() {
    use crate::flat::col::key;
    use crate::{ArithOp, BinOp, Builder, CmpOp, NumOp, Op, Pred, Scalar};

    let mut body = Builder::<NumOp>::default();
    let i = body.input();
    let m = body.add(ArithOp::BinImm(BinOp::Mul, Scalar::Float(key(1.5))), vec![i]);
    let lt = body.add(CmpOp::RelImm(Pred::Lt, Scalar::Float(key(-0.0))), vec![m]);
    let mut b = Builder::<NumOp>::default();
    let i = b.input();
    let map = b.add(Op::MapList(Box::new(body.finish(lt))), vec![i]);
    let g = b.finish(map);
    let p = crate::Program::from_graph(g);
    let report = p.profile(&col::list(vec![1, 3], col::floats(vec![2., 1., 3.])));
    assert!(report.windows(2).all(|w| w[0].2 >= w[1].2));
    assert_eq!(report.len(), 3);
    for name in ["Map", "Wise(BinK(Mul, F(1.5), false))", "Wise(CmpK(Lt, F(-0.0)))"] {
        assert!(report.iter().any(|(label, count, _)| label == name && *count == 1), "{report:?}");
    }
}

#[test]
fn literal_routes_retain_empty_byte_lanes_and_raw_bits() {
    use crate::columns as col;
    let payload = col::prod(vec![col::floats(vec![-0.0, f64::from_bits(0x7ff8000000000042)])]);
    let sum = col::sum(vec![1, 2, 1], vec![col::bytes(vec![]), payload, col::unit(1)]);
    let literal = col::list(vec![2], col::list(vec![1, 3], sum));
    for rows in [0, 2] {
        let mut h = Heap::new();
        let mut b = crate::Builder::<crate::NumOp>::default();
        let i = b.input();
        let x = b.add(crate::Op::Lit(literal.clone()), vec![i]);
        let arg = h.unit(rows);
        let out = h.eval(&b.finish(x), arg).unwrap();
        let sum = h.sh(&out).elem().unwrap().elem().unwrap();
        assert_eq!(sum.lane(0).leaf(), Some(Kind::Int));
        let result = crate::publish(&mut h, out).unwrap();
        let sum = result.root().child(0).unwrap().child(0).unwrap();
        assert_eq!(&*sum.tags(), &[1, 2, 1].repeat(rows));
        let floats = sum.child(1).unwrap().child(0).unwrap().floats();
        assert_eq!(floats.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                   [(-0.0f64).to_bits(), 0x7ff8000000000042].repeat(rows));
    }
}

#[test]
fn inject_checks_declarations_before_building_empty_lanes() {
    let check = |tag, lanes| {
        let mut b = crate::Builder::<crate::NumOp>::default();
        let i = b.input();
        let x = b.add(crate::Op::Inject(tag, lanes), vec![i]);
        crate::shape_of(&b.finish(x), &Shape::Unit)
    };
    for unit in [Shape::Unit, Shape::Prod(vec![])] {
        assert_eq!(check(0, vec![Some(unit), Some(Shape::Int)]), Ok(Shape::Sum(vec![Shape::Unit, Shape::Int])));
    }
    assert!(check(0, vec![Some(Shape::Int)]).is_err());
    assert!(check(0, vec![None, None]).is_err());
    assert!(check(1, vec![None]).is_err());
    assert!(check(0, vec![Some(Shape::Unit); 257]).is_err());
}

#[test]
fn one_row_routes_fill_leaves_and_preserve_misses() {
    use crate::flat::tests::Affine;
    let mut h = Heap::new();
    let zeros = h.affine_leaf(Affine::constant(0, 4));
    let dense = h.u8(vec![0; 3]);
    let misses = h.i64(vec![0, -1, 1, 0]);
    let descending = h.affine_leaf(Affine { a: 0, b: -1, len: 2 });
    let ascending = h.affine_leaf(Affine::iota(2));
    let empty = h.affine_leaf(Affine::iota(0));
    for (source, kind, value) in [
        (h.u8(vec![253]), Kind::Int, 253),
        (h.i64(vec![-7]), Kind::Int, -7),
        (h.affine_leaf(Affine { a: 9, b: 2, len: 1 }), Kind::Int, 9),
    ] {
        for pos in [&zeros, &dense] {
            let out = h.route_to(&source, pos);
            assert_eq!(h.const_int(&out), Some(value));
            assert_eq!(h.sh(&out).leaf(), Some(kind));
            assert_eq!(h.rows(&out), h.rows(pos));
        }
        for pos in [&descending, &ascending] {
            let out = h.route_to(&source, pos);
            assert_eq!(&*h.ints(&out), &[value, 0]);
        }
        let out = h.route_to(&source, &misses);
        assert_eq!(&*h.ints(&out), &[value, 0, 0, value]);
        let out = h.route_to(&source, &empty);
        assert_eq!(h.rows(&out), 0);
        assert_eq!(h.sh(&out).leaf(), Some(kind));
    }
    for bits in [(-0.0f64).to_bits(), 0x7ff8000000000042] {
        let source = h.f64(vec![f64::from_bits(bits)]);
        let out = h.route_to(&source, &zeros);
        assert!(h.floats(&out).iter().all(|x| x.to_bits() == bits));
        let out = h.route_to(&source, &misses);
        assert_eq!(h.floats(&out).iter().map(|x| x.to_bits()).collect::<Vec<_>>(), [bits, 0, 0, bits]);
    }
}

/// A planned frame holds its bounds with no offset wrapping, at the narrowest width, and prefers
/// the bases that columns share.
#[test]
fn planned_frames_hold_their_bounds() {
    use crate::flat::col::plan;
    let edges = [i64::MIN, i64::MIN + 1, -(1 << 32), -(1 << 31) - 1, -(1 << 31), -65_537, -32_769, -32_768, -257, -256, -255, -129, -128, -127, -2, -1, 0, 1, 126, 127, 128, 254, 255, 256, 1000, 32_767, 32_768, 65_535, 65_536, (1 << 31) - 1, 1 << 31, (1 << 32) - 1, 1 << 32, i64::MAX - 1, i64::MAX];
    for (i, &lo) in edges.iter().enumerate() {
        for &hi in &edges[i..] {
            let (base, w) = plan(lo, hi);
            let span = hi as i128 - lo as i128;
            assert!(base <= lo && hi as i128 - base as i128 <= w.max() as i128, "{lo}..={hi} from {base} at {w:?}");
            assert_eq!(w, if span == 0 { Width::W0 } else if span <= 255 { Width::W1 } else if span <= 65_535 { Width::W2 } else if span <= u32::MAX as i128 { Width::W4 } else { Width::W8 });
        }
    }
    for ((lo, hi), base) in [((0, 255), 0), ((1, 200), 0), ((-1, 1), -128), ((-128, 127), -128), ((-1, 128), -1), ((1000, 1200), 1000), ((-1, 1000), i16::MIN as i64), ((-1, 65_000), -1), ((-1, 70_000), i32::MIN as i64), ((-1, 1 << 31), -1), ((-1, 1 << 40), i64::MIN), ((-1, -1), -1), ((7, 7), 7)] {
        assert_eq!(plan(lo, hi).0, base, "{lo}..={hi}");
    }
}

/// Columns made from negatives at eight bytes, by scans and by arithmetic in place, have a base no
/// greater than any element: what a host reads through a lane it can search by offset.
#[test]
fn offsets_order_as_their_integers() {
    use crate::{IntLane, OffsRef, Red};
    let sorted = |h: &Heap, v: &V, xs: &[i64]| {
        assert_eq!(&*h.ints(v), xs);
        let IntLane { base, offs } = h.int_reader(v).lane();
        let OffsRef::U64(offs) = offs else { panic!("eight bytes") };
        assert!(xs.iter().zip(offs).all(|(&x, &o)| base <= x && x as i128 == base as i128 + o as i128), "{base} {xs:?}");
        let mut by_offset: Vec<usize> = (0..xs.len()).collect();
        let mut by_value = by_offset.clone();
        by_offset.sort_by_key(|&i| offs[i]);
        by_value.sort_by_key(|&i| xs[i]);
        assert_eq!(by_offset, by_value);
    };
    let far = 1i64 << 40;
    for xs in [vec![far, 5, 0, 7], vec![-far, 5, -3, 7], vec![i64::MIN, i64::MAX, 0, -1]] {
        for (r, step) in [(Red::Add, i64::wrapping_add as fn(i64, i64) -> i64), (Red::Mul, i64::wrapping_mul)] {
            // Held alone, the scan is in place; shared, it copies.
            for shared in [false, true] {
                let mut h = Heap::new();
                let e = h.i64(xs.clone());
                let list = h.list_with(vec![4], e);
                let kept = shared.then(|| h.share(&list));
                let out = h.scan(list, r);
                let e = h.elems_of(out.id()); let e = h.handle(e);
                h.release(out);
                let mut want = xs.clone();
                for i in 1..4 { want[i] = step(want[i - 1], want[i]); }
                sorted(&h, &e, &want);
                h.release(e);
                if let Some(k) = kept { h.release(k); }
            }
        }
        // A result past the operand's base moves the base with it.
        let mut h = Heap::new();
        for k in [1, far + 1, -far - 1] {
            let x = h.i64(xs.clone());
            let ks = h.i64(vec![k, k + far, k, k + far]);
            let want: Vec<i64> = xs.iter().zip([k, k + far, k, k + far]).map(|(&x, k)| x.wrapping_sub(k)).collect();
            let out = h.bin(x, ks, crate::flat::kernels::wise::Bin::Sub);
            sorted(&h, &out, &want);
            h.release(out);
        }
    }
}

/// A key's offset compares with a lane's offsets as the key does with its integers, for keys below
/// the base, past the width, and further from the base than an `i64` holds.
#[test]
fn keys_compare_by_offset() {
    use crate::{with_offsets, IntLane, OffsRef, Offset};
    let keys = [i64::MIN, i64::MIN + 1, -129, -128, -1, 0, 1, 127, 128, 256, i64::MAX - 1, i64::MAX];
    for (base, offs) in [
        (i64::MIN, OffsRef::U64(&[0, 1, (1 << 63) - 1, 1 << 63, u64::MAX])),
        (0, OffsRef::U64(&[0, 256, i64::MAX as u64])),
        (-128, OffsRef::U8(&[0, 127, 128, 255])),
        (i64::MAX - 1, OffsRef::U8(&[0, 1])),
        (-1, OffsRef::U0(&[(); 2])),
    ] {
        let lane = IntLane { base, offs };
        with_offsets!(lane, |xs| for &x in xs {
            let value = lane.value(x);
            assert_eq!(value as i128, base as i128 + x.word() as i128);
            for k in keys {
                assert_eq!(lane.offset(k).map_or(std::cmp::Ordering::Greater, |k| x.word().cmp(&k)), value.cmp(&k), "{value} and {k}");
            }
        });
    }
}

/// A lent column reads as itself at every width, and what is computed from it is right.
#[test]
fn lent_lanes_read_where_they_are() {
    use crate::{IntLane, OffsRef};
    let words = [0u64, 1 << 63, u64::MAX, 5];
    let mut h = Heap::new();
    for (base, offs, want) in [
        (i64::MIN, OffsRef::U64(&words), vec![i64::MIN, 0, i64::MAX, i64::MIN + 5]),
        (-3, OffsRef::U8(&[0, 255, 4]), vec![-3, 252, 1]),
        (9, OffsRef::U0(&[(); 3]), vec![9; 3]),
    ] {
        let v = h.borrow_ints(IntLane { base, offs });
        assert_eq!(&*h.ints(&v), &want[..]);
        let lane = h.int_reader(&v).lane();
        assert_eq!((lane.base, lane.offs.len()), (base, offs.len()));
        let (order, _) = h.sort_segments(&v, &[]);
        let mut sorted = want.clone();
        sorted.sort();
        assert_eq!(order.iter().map(|&i| want[i]).collect::<Vec<_>>(), sorted);
        h.release(v);
    }
}

/// Missing positions, negative or past the rows, into sources about the size where a position
/// needs a wider offset: each is stored as a position past the rows, never a negative one.
#[test]
fn missing_positions_at_the_edges_of_widths() {
    for rows in [1usize, 2, 254, 255, 256, 257, 65_535, 65_536, 65_537] {
        let last = rows as i64 - 1;
        let wanted = [0, -1, last, rows as i64, i64::MIN, i64::MAX];
        let expected = [100, 0, 100 + last, 0, 0, 0];
        let mut h = Heap::new();
        let (a, b) = (h.i64((100..100 + rows as i64).collect()), h.i64((100..100 + rows as i64).collect()));
        let at = h.i64(wanted.to_vec());
        let out = h.route_to(&a, &at);
        assert_eq!(&*h.ints(&out), &expected, "a leaf of {rows} rows");
        // A product stays a route, whose stored positions lie within their bounds.
        let pair = h.prod([a, b]);
        for route in [h.route_to(&pair, &at), h.gather(&[&pair], &[0; 6], &wanted.map(|p| p as usize))] {
            if let Some((_, positions)) = h.peek(&route) {
                let r = h.positions(positions).ints_ref();
                assert!((0..r.len()).all(|i| (r.lo..=r.hi).contains(&r.at(i))), "positions out of bounds, {rows} rows");
            }
            let (x, y) = h.unpair(route);
            assert_eq!((&*h.ints(&x), &*h.ints(&y)), (&expected[..], &expected[..]), "a product of {rows} rows");
        }
    }
}

#[test]
fn scalar_frames_fill_at_their_original_integer_width() {
    for (frame, kind) in [(col::bytes(vec![7]), Kind::Int), (col::ints(vec![7]), Kind::Int)] {
        let mut b = crate::Builder::<crate::NumOp>::default();
        let i = b.input();
        let x = b.add(crate::Op::Lit(frame), vec![i]);
        let mut h = Heap::new();
        let arg = h.unit(1 << 20);
        let out = h.eval(&b.finish(x), arg).unwrap();
        assert_eq!(h.rows(&out), 1 << 20);
        assert_eq!(h.const_int(&out), Some(7));
        assert_eq!(h.sh(&out).leaf(), Some(kind));
    }
}

/// A sum's offsets cost no more header than another node's fields: a header stays 56 bytes,
/// 40 of them its kind.
#[test]
fn node_kind_is_forty_bytes() {
    assert_eq!(std::mem::size_of::<crate::flat::heap::NodeKind>(), 40);
}
