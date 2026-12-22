use crate::columns as col;
use super::*;
use crate::flat::{
    col::ColData,
    heap::{BoundsIn, Heap, TagsIn, V},
};
use crate::flat::tests::Affine;
use std::hash::{DefaultHasher, Hash, Hasher};

const LIMITS: Limits = Limits { input_bytes: 1 << 20, nodes: 1024, rows: 1 << 20, loaded_bytes: 1 << 22, depth: 128 };

fn frame(xs: &[u64]) -> Vec<u64> {
    std::iter::once(format::MAGIC).chain(xs.iter().copied()).map(u64::to_le).collect()
}

fn hash(x: &ValidatedValue) -> u64 {
    let mut h = DefaultHasher::new();
    x.hash(&mut h);
    h.finish()
}

fn rows(h: &mut Heap, v: V) -> Vec<i64> {
    let hashes = h.hash_rows(v);
    h.ints(&hashes).into_owned()
}

fn check(h: &mut Heap, v: &V) -> ValidatedValue<'static> {
    let shape = h.logical_shape(v);
    let copy = h.share(v);
    let before = rows(h, copy);
    let image = write(h, v, LIMITS).unwrap();
    let input = bytemuck::cast_slice(&image);
    let x = ValidatedValue::load(input, LIMITS).unwrap();
    let mut odd = vec![0u8; input.len() + 1];
    odd[1..].copy_from_slice(input);
    let y = ValidatedValue::load(&odd[1..], LIMITS).unwrap();
    let z = ValidatedValue::copy_from(input, LIMITS).unwrap();
    assert_eq!(x, y);
    assert_eq!(hash(&x), hash(&z));
    let received = ValidatedValue::from_bytes(&odd[1..], LIMITS).unwrap();
    for value in [&x, &y, &z, &received] {
        assert_eq!(&*value.encoded().unwrap(), input);
        assert_eq!(value.root().shape(), shape);
        let mut heap = Heap::new();
        let a = value.import(&mut heap);
        assert_eq!(rows(&mut heap, a), before);
    }
    let loaded = ValidatedValue::from_words(image, LIMITS).unwrap();
    assert_eq!(loaded, z);
    loaded
}

#[test]
fn records_and_padding() {
    let mut h = Heap::new();
    let unit = h.unit(3);
    let bytes = h.leaf(ColData::u8(vec![1, 2, 3]));
    let ints = h.leaf(ColData::i64(vec![-1, 0, 1]));
    let floats = h.leaf(ColData::f64(vec![-0., 0., f64::from_bits(0xfff8000000000007)]));
    let p = h.prod([unit, bytes, ints, floats]);
    let image = write(&mut h, &p, LIMITS).unwrap();
    assert_eq!(
        image,
        frame(&[3, 1, 4, 1, 0, 0, 0, 0, 5, -128i64 as u64, 0, 2, 0x030201, 0x81807f, 1 << 63, 0, 0xfff8000000000007])
    );
    check(&mut h, &p);
    let list = h.list_with(vec![0, 3], p);
    assert_eq!(write(&mut h, &list, LIMITS).unwrap()[..6], frame(&[2, 2, 5, 1, 4]));
    check(&mut h, &list);
    for len in [0, 7, 8, 9, 255, 256] {
        let elems = h.leaf(ColData::u8(vec![4; len]));
        let list = h.list_with(vec![0, len], elems);
        let image = write(&mut h, &list, LIMITS).unwrap();
        // Ends at the width of the last, or a stride of zero.
        assert_eq!(image[3], [2u64, 5, 6][usize::from(len > 0) + usize::from(len > 255)].to_le());
        check(&mut h, &list);
    }
}

#[test]
fn constants_and_widths() {
    let mut h = Heap::new();
    for n in [0, 1, 255, 256, 257, 1025] {
        let a = h.affine_leaf(Affine::constant(7, n));
        let b = h.leaf(ColData::i64(vec![7; n]));
        let c = h.leaf(ColData::u8(vec![7; n]));
        // A constant is width zero from its value: no payload.
        assert_eq!(write(&mut h, &a, LIMITS).unwrap(), frame(&[n as u64, 0, 9, 7]));
        let expected = check(&mut h, &a);
        for v in [&b, &c] {
            let actual = check(&mut h, v);
            assert_eq!(expected, actual);
            assert_eq!(hash(&expected), hash(&actual));
        }
        let la = h.list(BoundsIn::Stride { k: n, rows: 1 }, a);
        let lb = h.list_with(vec![n], b);
        let lc = h.list_with(vec![n], c);
        let reference = check(&mut h, &la);
        for v in [&lb, &lc] {
            assert_eq!(reference, check(&mut h, v));
            let x = h.share(&la);
            let y = h.share(v);
            assert_eq!(rows(&mut h, x), rows(&mut h, y));
        }
    }
    let a = h.affine_leaf(Affine { a: 333, b: -2, len: 400 });
    let b = h.leaf(ColData::i64((0..400).map(|i| 333 - 2 * i).collect()));
    let x = h.list_with(vec![0, 300, 400], a);
    let y = h.list_with(vec![0, 300, 400], b);
    assert_eq!(check(&mut h, &x), check(&mut h, &y));
    assert_eq!(rows(&mut h, x), rows(&mut h, y));
}

#[test]
fn unordered_nested_sums_and_routes() {
    let mut h = Heap::new();
    let a = h.leaf(ColData::i64(vec![7, 8, 9]));
    let b = h.unit(2);
    let s = h.sum(TagsIn::Column { tags: vec![0, 1, 0, 0], offs: vec![2, 1, 0, 2] }, [a, b]);
    let unused = h.empty_leaf(Kind::F64);
    let t = h.sum(TagsIn::Const { tag: 0, rows: 4 }, [s, unused]);
    let p = h.share(&t);
    let pair = h.prod([t, p]);
    let value = check(&mut h, &pair);
    let expected = col::sum(
        vec![0; 4],
        vec![col::sum(vec![0, 1, 0, 0], vec![col::ints(vec![9, 7, 9]), col::unit(1)]), col::floats(vec![])],
    );
    assert_eq!(value, *col::prod(vec![expected.clone(), expected]));
    let route = h.gather_rows(&pair, &[2, 0, 1, usize::MAX]);
    assert!(h.peek(&route).is_some());
    check(&mut h, &route);
    assert!(h.peek(&route).is_none());
}

#[test]
fn sum_records_and_derived_offsets() {
    let mut h = Heap::new();
    let a = h.unit(2);
    let b = h.unit(1);
    let s = h.sum(TagsIn::Column { tags: vec![0, 1, 0], offs: vec![0, 0, 1] }, [a, b]);
    let image = write(&mut h, &s, LIMITS).unwrap();
    assert_eq!(image, frame(&[3, 3, 2, 0, 1, 0, 1, 0, 256]));
    let x = ValidatedValue::load(bytemuck::cast_slice(&image), LIMITS).unwrap();
    // The offsets [0, 0, 1], a byte each.
    assert_eq!(x.work, [1 << 16].map(u64::to_le));
    if cfg!(target_endian = "little") {
        let Data::Sum { tags: Tags::Columns(at, _), .. } = x.nodes[0].kind else { panic!() };
        let Lane::Int(tags) = x.lane(at, Lay::BYTES, 3) else { panic!() };
        assert_eq!(tags.offs.as_ptr(), image[9..].as_ptr().cast());
    }
    let lanes: Vec<_> = (0..256).map(|i| h.unit(if i == 255 { 3 } else { 0 })).collect();
    let s = h.sum(TagsIn::Const { tag: 255, rows: 3 }, lanes);
    let x = check(&mut h, &s);
    assert!(x.work.is_empty());
    let lanes: Vec<_> = (0..256).map(|i| h.unit(if i == 255 { 3 } else { 0 })).collect();
    let t = h.sum(TagsIn::Column { tags: vec![255; 3], offs: vec![0, 1, 2] }, lanes);
    let y = check(&mut h, &t);
    assert_eq!(x, y);
    assert_eq!(hash(&x), hash(&y));
}

#[test]
fn borrowed_input_and_owned_output() {
    let input = frame(&[3, 0, 1, 3, 5, 7]);
    let ptr = input[4..].as_ptr();
    let value = ValidatedValue::from_words(input, LIMITS).unwrap();
    let output = {
        let mut h = Heap::new();
        let v = value.import(&mut h);
        if cfg!(target_endian = "little") {
            assert_eq!(h.ints(&v).as_ptr(), ptr.cast());
            assert!(h.leaf_ints_mut(&v).is_none());
        }
        let graph = crate::parse_ml("(input, 1) add").unwrap();
        let v = h.eval(&graph, v).unwrap();
        write(&mut h, &v, LIMITS).unwrap()
    };
    drop(value);
    assert_eq!(output, frame(&[3, 0, 0, 0x08_06_04]));
}

#[test]
fn reject_bad_frames_and_budgets() {
    let good = frame(&[3, 3, 2, 0, 1, 0, 1, 0, 256]);
    let bytes: &[u8] = bytemuck::cast_slice(&good);
    for n in 0..bytes.len() {
        assert!(ValidatedValue::load(&bytes[..n], LIMITS).is_err());
    }
    for xs in [
        &[0, 4, 0][..],
        &[0, 0, 9],
        &[0, 1, u64::MAX],
        &[1, 0, 0, 256],
        &[0, 0, 1, 0],
        &[1, 3, 0, 0],
        &[0, 3, 257, 0],
        &[1, 3, 1, 1, 1, 1, 0],
        &[1, 3, 1, 0, 1, 0, 1],
        &[1, 2, 1, 1, 0, u64::MAX],
        &[2, 2, 2, i64::MAX as u64, 1, 0],
        &[2, 0, 4, i64::MAX as u64, 1],
        &[1, 0, 3, 256, 0],
        &[1, 0, 3, 1, 1],
        &[u64::MAX, 1, 0],
        &[1, 2, 2, 1 << 40, 1, 0],
    ] {
        assert!(ValidatedValue::from_words(frame(xs), LIMITS).is_err(), "{xs:?}");
    }
    for limits in [
        Limits { nodes: 2, ..LIMITS },
        Limits { depth: 0, ..LIMITS },
        Limits { rows: 5, ..LIMITS },
        Limits { loaded_bytes: 1, ..LIMITS },
        Limits { input_bytes: 79, ..LIMITS },
    ] {
        assert!(ValidatedValue::load(bytes, limits).is_err());
    }
    let mut bad = good.clone();
    bad[0] = 0;
    assert!(ValidatedValue::from_words(bad, LIMITS).is_err());
    let mut seed = 4u64;
    for _ in 0..4096 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let mut f = good.clone();
        f[seed as usize % good.len()] ^= seed.rotate_left(19);
        if let Ok(v) = ValidatedValue::from_words(f, LIMITS) {
            let mut h = Heap::new();
            let x = v.import(&mut h);
            assert_eq!(v, check(&mut h, &x));
        }
    }
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn constant_reader_checks_bounds() {
    let mut h = Heap::new();
    let v = h.affine_leaf(Affine::constant(5, 3));
    crate::with_ints!(h.int_reader(&v), |read| read(3));
}

#[test]
fn positional_kernels_handle_misses() {
    let mut h = Heap::new();
    let rows = [2, 3, usize::MAX, 0];
    let values = h.affine_leaf(Affine { a: 7, b: -2, len: 3 });
    let picked = h.gather_rows(&values, &rows);
    assert_eq!(&*h.ints(&picked), &[3, 0, 0, 7]);

    // The last position is -1. Missing list rows have empty spans.
    let positions = h.affine_leaf(Affine { a: 2, b: -1, len: 4 });
    let list = h.list_stride(1, 3, values).unwrap();
    let routed = h.route_to(&list, &positions);
    assert_eq!(h.row_spans(routed.id()).1, [(2, 3), (1, 2), (0, 1), (0, 0)]);
    assert_eq!(h.signs(routed.id(), list.id(), &[0, 3, 4, 2], &rows), [0; 4]);

    // A constant tag, with the row numbers as offsets.
    let empty = h.unit(0);
    let sum = h.sum(TagsIn::Const { tag: 1, rows: 3 }, [empty, list]);
    assert_eq!(h.group_bounds(&sum), [1, 2, 3]);
    assert_eq!(h.equal_idx(&sum, &sum, &[2, 0, 3, 1], &rows), [0, 1, 0, 1]);
    let (tags, offsets) = h.lanes_of(sum.id(), &rows);
    assert_eq!(tags, [1, 0, 0, 1]);
    assert_eq!(offsets, [2, usize::MAX, usize::MAX, 0]);
}

#[test]
fn read_integers_in_place() {
    let mut h = Heap::new();
    let words = h.i64(vec![i64::MIN, -1, 7]);
    let bytes = h.u8(vec![255, 0, 17]);
    let mixed = [h.int_reader(&words), h.int_reader(&bytes)];
    let pair = crate::with_ints!(&mixed, |read| Some(read(0, 0)), else None);
    assert_eq!(pair, None);

    let constant = h.affine_leaf(Affine::constant(10, 3));
    let empty = h.empty_leaf(Kind::Int);
    for (v, expected) in [(words, &[i64::MIN, -1, 7][..]), (bytes, &[255, 0, 17]), (constant, &[10, 10, 10]), (empty, &[])] {
        let frame = check(&mut h, &v);
        let cols = [h.int_reader(&v), frame.root().int_reader()];
        for col in cols {
            assert_eq!(col.len(), expected.len());
            crate::with_ints!(col, |read| {
                for i in (0..col.len()).rev() { assert_eq!(read(i), expected[i]); }
            });
        }
        // The heap and the frame hold a column at one width, except an empty one, whose width
        // is arbitrary.
        crate::with_ints!(&cols, |read| {
            fn require_copy(_: impl Copy) {}
            require_copy(read);
            for i in 0..expected.len() { assert_eq!(read(i % 2, i), expected[i]); }
        }, else assert!(expected.is_empty(), "same storage"));
        h.release(v);
    }
}

#[test]
fn exact_constant_records_and_float_identity() {
    let mut h = Heap::new();
    let x = h.leaf(ColData::constant(5, 6));
    let x = h.list(BoundsIn::Stride { k: 2, rows: 3 }, x);
    let x = h.sum(TagsIn::Const { tag: 0, rows: 3 }, [x]);
    assert_eq!(write(&mut h, &x, LIMITS).unwrap(), frame(&[3, 3, 1, 1, 0, 2, 2, 2, 0, 9, 5]));
    let f = |bits| ValidatedValue::from_words(frame(&[1, 0, 2, bits]), LIMITS).unwrap();
    assert_ne!(f(0), f(1 << 63));
    assert_ne!(f(0x7ff8000000000001), f(0x7ff8000000000002));
    // Formula records (codes 3 and 4) are no longer part of the format.
    assert!(ValidatedValue::from_words(frame(&[1, 0, 4, 17, 999]), LIMITS).is_err());
    assert!(ValidatedValue::from_words(frame(&[1, 0, 3, 17, 0]), LIMITS).is_err());
    // Offsets of one, two and four bytes (codes 5, 6 and 7) load.
    assert!(ValidatedValue::from_words(frame(&[1, 0, 6, 100, 0]), LIMITS).is_ok());
    assert!(ValidatedValue::from_words(frame(&[1, 0, 7, 100, 0]), LIMITS).is_ok());
    assert!(ValidatedValue::from_words(frame(&[1, 0, 5, 100, 0]), LIMITS).is_ok());
    // An offset that carries an integer past `i64::MAX` is refused, plain words with a
    // negative among them; the greatest that does not is taken.
    let load = |words: &[u64]| ValidatedValue::from_words(frame(words), LIMITS).map(|v| v.root().ints().into_owned());
    assert!(load(&[1, 0, 1, u64::MAX]).is_err());
    assert!(load(&[1, 0, 8, 1, i64::MAX as u64]).is_err());
    assert!(load(&[1, 0, 5, i64::MAX as u64 - 1, 2]).is_err());
    assert_eq!(load(&[1, 0, 1, i64::MAX as u64]).unwrap(), [i64::MAX]);
    assert_eq!(load(&[1, 0, 8, 1, i64::MAX as u64 - 1]).unwrap(), [i64::MAX]);
    assert_eq!(load(&[1, 0, 5, i64::MAX as u64 - 1, 1]).unwrap(), [i64::MAX]);
    assert_eq!(load(&[2, 0, 8, i64::MIN as u64, 0, u64::MAX]).unwrap(), [i64::MIN, i64::MAX]);
    // A constant equals the same value held in bytes.
    let a = ValidatedValue::from_words(frame(&[2, 0, 9, 17]), LIMITS).unwrap();
    let b = ValidatedValue::from_words(frame(&[2, 0, 0, 17 | 17 << 8]), LIMITS).unwrap();
    assert_eq!(a, b);
    assert_eq!(hash(&a), hash(&b));
}

#[test]
fn list_checks_survive_wraparound() {
    // Every wrapping difference fits i64, but the middle end is negative.
    let mut h = Heap::new();
    let elems = h.unit(0);
    let ends = ColData::i64(vec![i64::MAX, -2, 0]);
    let list = h.list(BoundsIn::Ends(ends.into()), elems);
    assert_eq!(write(&mut h, &list, LIMITS).unwrap_err(), INVALID);

    // Either a length or an intermediate prefix exceeds i64, yet the
    // final wrapping sum is zero and would fit the empty child.
    for lengths in [[1, u64::MAX, 0], [i64::MAX as u64, i64::MAX as u64, 2]] {
        let [a, b, c] = lengths;
        let image = frame(&[3, 2, 1, 1, 0, a, b, c]);
        assert_eq!(ValidatedValue::from_words(image, LIMITS).unwrap_err(), OVERFLOW);
    }
}

#[test]
fn writer_rejects_incomplete_lists_and_invalid_sums() {
    let mut h = Heap::new();
    for ends in [vec![1, 1], vec![3, 2]] {
        let elems = h.unit(2);
        let x = h.list_with(ends, elems);
        assert!(write(&mut h, &x, LIMITS).is_err());
    }
    let child = h.unit(1);
    let s = h.sum(TagsIn::Column { tags: vec![0], offs: vec![2] }, [child]);
    assert!(write(&mut h, &s, LIMITS).is_err());
    let x = h.empty_leaf(Kind::Int);
    assert_eq!(write(&mut h, &x, LIMITS).unwrap(), frame(&[0, 0, 1]));
    let x = h.affine_leaf(Affine::iota(100));
    assert!(write(&mut h, &x, Limits { rows: 99, ..LIMITS }).is_err());
    assert!(write(&mut h, &x, Limits { input_bytes: 47, ..LIMITS }).is_err());
}

#[test]
fn depth_and_derived_space_are_bounded() {
    let mut v = vec![1];
    for _ in 0..128 {
        v.extend([1, 1]);
    }
    v.extend([1, 0]);
    let x = ValidatedValue::from_words(frame(&v), LIMITS).unwrap();
    let mut h = Heap::new();
    let root = x.import(&mut h);
    assert_eq!(write(&mut h, &root, LIMITS).unwrap(), frame(&v));
    v.extend([1, 0]);
    v[258] = 1;
    assert!(ValidatedValue::from_words(frame(&v), LIMITS).is_err());
    let f = frame(&[8, 2, 0, 1, 0, 0]);
    let size = 2 * (size_of::<Node>() + size_of::<std::sync::OnceLock<(i64, i64)>>()) + 64;
    assert!(ValidatedValue::copy_from(bytemuck::cast_slice(&f), Limits { loaded_bytes: size - 1, ..LIMITS }).is_err());
    assert!(ValidatedValue::copy_from(bytemuck::cast_slice(&f), Limits { loaded_bytes: size, ..LIMITS }).is_ok());
}

#[test]
fn single_destination_reserves_tags_and_offsets_together() {
    let mut f = vec![1, 2, 2, 64, 3, 1, 0, 1, 0];
    f.extend([0; 8]);
    let f = frame(&f);
    let v = ValidatedValue::copy_from(bytemuck::cast_slice(&f), LIMITS).unwrap();
    // The tags, then an offset a byte each.
    assert_eq!(v.work.len(), 8 + 8);
    assert_eq!(v.work.capacity(), v.work.len());
    assert_eq!(bytemuck::cast_slice::<u64, u8>(&v.work[8..]), (0..64).collect::<Vec<u8>>());
    assert_eq!(v, ValidatedValue::load(bytemuck::cast_slice(&f), LIMITS).unwrap());
}

/// Row ends at each width: written at the least that holds the last, read where they lie, refused
/// where they fall or pass the elements, and equal to the value an older frame's lengths give.
#[test]
fn list_ends_at_each_width() {
    let mut h = Heap::new();
    for (total, code) in [(1, 5), (255, 5), (256, 6), (65_535, 6), (65_536, 7), (1 << 19, 7)] {
        for held in [ColData::i64(vec![0, 1, 1, total]), ColData::ints(crate::flat::col::Ints::wide(vec![0, 1, 1, total], 0, i64::MAX))] {
            let units = h.unit(total as usize);
            let list = h.list(BoundsIn::Ends(held.into()), units);
            let new = write(&mut h, &list, LIMITS).unwrap();
            assert_eq!(new[..6], frame(&[4, 2, code, 1, 0]));
            let new = ValidatedValue::from_words(new, LIMITS).unwrap();
            let old = ValidatedValue::from_words(frame(&[4, 2, 1, 1, 0, 0, 1, 0, total as u64 - 1]), LIMITS).unwrap();
            assert_eq!((&new, hash(&new)), (&old, hash(&old)));
            assert_eq!(*new.root().ends(), [0, 1, 1, total]);
            assert_eq!(new.work.len(), if cfg!(target_endian = "little") { 0 } else { new.work.len() });
            check(&mut h, &list);
        }
    }
    let load = |f: &[u64]| ValidatedValue::from_words(frame(f), LIMITS).map(|v| v.root().ends().into_owned());
    // Two rows of units, at one, two, four and eight bytes: in order, then falling.
    for (code, bits) in [(5, 8), (6, 16), (7, 32)] {
        assert_eq!(load(&[2, 2, code, 1, 0, 1 | 3 << bits]).unwrap(), [1, 3]);
        assert!(load(&[2, 2, code, 1, 0, 3 | 1 << bits]).is_err());
    }
    assert_eq!(load(&[2, 2, 8, 1, 0, 1, 3]).unwrap(), [1, 3]);
    for ends in [[3, 1], [0, u64::MAX], [u64::MAX, 0], [0, 1 << 63]] {
        assert!(load(&[2, 2, 8, 1, 0, ends[0], ends[1]]).is_err());
    }
    // No constant ends, no rows, and nonzero padding.
    assert!(load(&[2, 2, 9, 1, 0]).is_err());
    assert_eq!(load(&[0, 2, 5, 1, 0]).unwrap(), []);
    assert!(load(&[2, 2, 5, 1, 0, 1 | 3 << 8 | 1 << 16]).is_err());
}

/// A column publishes at the least width its integers need, however wide it is held, and reads
/// back the same: the last block decides, or an early one stops the search.
#[test]
fn columns_publish_at_the_width_they_need() {
    use crate::flat::col::{plan, Ints};
    let mut h = Heap::new();
    for (lo, hi) in [(0, 0), (-3, -3), (0, 255), (0, 256), (-1, 254), (-128, 127), (1000, 1255), (0, 65_535), (0, 65_536), (-40_000, 25_535),
        (0, u32::MAX as i64), (0, 1 << 32), (i64::MAX - 7, i64::MAX), (i64::MIN, i64::MIN + 300), (i64::MIN, i64::MAX)] {
        for at in [0, 1023, 1024, 2999] {
            let mut xs = vec![lo; 3000];
            xs[at] = hi;
            let wide = h.leaf(ColData::ints(Ints::wide(xs.clone(), i64::MIN, i64::MAX)));
            let held = h.leaf(ColData::i64(xs.clone()));
            let (a, b) = (check(&mut h, &wide), check(&mut h, &held));
            assert_eq!((&a, hash(&a)), (&b, hash(&b)));
            for v in [&a, &b] {
                assert_eq!(*v.root().ints(), xs);
                let Data::Leaf(Lay::Int(base, w), _) = v.nodes[0].kind else { panic!() };
                assert_eq!(w, plan(lo, hi).1, "{lo}..={hi}");
                assert!(w == Width::W8 || base == plan(lo, hi).0, "{lo}..={hi}");
            }
        }
    }
}

/// A counted unit in a literal fills to its anchor.
#[test]
fn counted_unit_literal() {
    use crate::{Builder, NumOp, Op};
    let mut b = Builder::<NumOp>::default();
    let input = b.input();
    let mut h = crate::Heap::new();
    let fields = [h.unit(1), h.u8(vec![7])];
    let v = h.prod(fields);
    let literal = crate::rest::publish(&mut h, v).unwrap();
    let node = b.add(Op::Lit(literal), vec![input]);
    assert_eq!(crate::eval_graph(&b.finish(node), col::unit(2)),
               col::prod(vec![col::unit(2), col::ints(vec![7, 7])]));
}

#[test]
fn checked_construction_and_defaults() {
    use crate::Shape;
    let mut h = Heap::new();
    let fields = [h.unit(1), h.unit(2)];
    let mismatch = h.prod(fields);
    assert!(write(&mut h, &mismatch, LIMITS).is_err());
    for (ends, n) in [(vec![2, 1], 1), (vec![1], 2)] {
        let units = h.unit(n);
        assert!(h.list_from_ends(ends, units).is_err());
    }
    for (tag, n) in [(1, 1), (0, 0)] {
        let units = h.unit(n);
        assert!(h.sum_from_tags(vec![tag], vec![units]).is_err());
    }
    let s = Shape::Sum(vec![Shape::Prod(vec![Shape::Int, Shape::Float]), Shape::List(Box::new(Shape::Unit))]);
    let v = h.default_row(&s);
    let value = check(&mut h, &v);
    let root = value.root();
    assert_eq!(root.shape(), s);
    assert_eq!(&*root.tags(), &[0]);
    let pair = root.child(0).unwrap();
    assert_eq!(&*pair.child(0).unwrap().ints(), &[0]);
    assert_eq!(pair.child(1).unwrap().floats()[0].to_bits(), 0);
    assert_eq!(root.child(1).unwrap().len(), 0);
}

#[test]
fn wide_lengths_round_trip_and_obey_budgets() {
    // Two unit lists of lengths 1 and 0, deliberately encoded in wide words.
    let words = frame(&[2, 2, 1, 1, 0, 1, 0]);
    let bytes = bytemuck::cast_slice(&words);
    let copied = ValidatedValue::copy_from(bytes, LIMITS).unwrap();
    let encoded = copied.encoded().unwrap();
    let decoded = ValidatedValue::load(&encoded, LIMITS).unwrap();
    assert_eq!(decoded, copied);
    let received = ValidatedValue::from_bytes(bytes, LIMITS).unwrap();
    assert_eq!(received, decoded);
    if cfg!(target_endian = "little") {
        assert_eq!(&*received.encoded().unwrap(), bytes);
        assert!(matches!(received.encoded().unwrap(), Cow::Borrowed(_)));
    }
    for limits in [
        Limits { input_bytes: bytes.len() - 1, ..LIMITS },
        Limits { loaded_bytes: 1, ..LIMITS },
        Limits { nodes: 1, ..LIMITS },
        Limits { rows: 2, ..LIMITS },
        Limits { depth: 0, ..LIMITS },
    ] {
        assert!(ValidatedValue::from_bytes(bytes, limits).is_err());
    }
    assert!(ValidatedValue::from_bytes(&bytes[1..], LIMITS).is_err());
}

#[test]
fn nested_rows_and_payload_size() {
    let xs = col::ints((0..10_000).collect());
    // Two-byte offsets from zero: a record of three words, then the offsets.
    assert_eq!(xs.encoded().unwrap().len(), 40 + 2 * 10_000);
    let list = col::list(vec![10_000], xs);
    let v = col::sum(vec![0], vec![list, col::unit(0)]);
    assert_eq!(v.max_node_rows(), 10_000);
    assert!(ValidatedValue::load(&v.encoded().unwrap(), Limits { rows: 10_001, ..LIMITS }).is_err());
    // The row ends are read in the frame.
    assert!(v.nodes.capacity() > 0 && v.work.is_empty());
    if cfg!(target_endian = "little") {
        let Cow::Owned(image) = &v.image else { panic!("published frame must own its bytes") };
        assert!(8 * image.capacity() >= v.encoded().unwrap().len());
        let copy = v.clone();
        assert_eq!(copy.encoded().unwrap().as_ptr(), v.encoded().unwrap().as_ptr());
    }
}

/// A pseudorandom stream — deterministic, seedable, no dependency. Enough randomness to shake
/// out shapes a hand-written corpus does not think of.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    /// A value in `[0, n)`.
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// A well-formed column of exactly `rows` rows, nested up to `depth` levels.
///
/// Well-formed matters more than random here: a `Prod`'s fields agree on length, a `Sum`'s
/// offsets are the running per-lane counts its tags imply, and a `List`'s bounds total its
/// values' length. Generating malformed columns would test the codec against inputs the rest
/// of corgi cannot produce.
fn random_value(h: &mut Heap, rng: &mut Rng, rows: usize, depth: usize) -> V {
    // At depth 0 only leaves, so recursion always terminates.
    let arms = if depth == 0 { 2 } else { 5 };
    match rng.below(arms) {
        0 => match rng.below(3) {
            0 => h.u8((0..rows).map(|_| rng.next() as u8).collect()),
            1 => h.f64((0..rows).map(|_| f64::from_bits(rng.next())).collect()),
            _ => h.i64((0..rows).map(|_| rng.next() as i64).collect()),
        },
        1 => h.unit(rows),
        2 => {
            let fields = 1 + rng.below(3);
            let vs: Vec<_> = (0..fields).map(|_| random_value(h, rng, rows, depth - 1)).collect();
            h.prod(vs)
        }
        3 => {
            // Lists: sometimes uniform (so `Stride` is exercised), sometimes ragged.
            let (bounds, total) = if rng.below(2) == 0 {
                let stride = rng.below(3);
                (BoundsIn::Stride { k: stride, rows }, stride * rows)
            } else {
                let mut ends = Vec::with_capacity(rows);
                let mut acc = 0;
                for _ in 0..rows {
                    acc += rng.below(3);
                    ends.push(acc as i64);
                }
                (BoundsIn::Ends(ColData::i64(ends).into()), acc)
            };
            let elems = random_value(h, rng, total, depth - 1);
            h.list(bounds, elems)
        }
        _ => {
            // Sums: pick a tag per row, count per lane; a lane no row picks is an empty column.
            let lanes = 1 + rng.below(3);
            let tags: Vec<usize> = (0..rows).map(|_| rng.below(lanes)).collect();
            let mut counts = vec![0usize; lanes];
            for &t in &tags { counts[t] += 1; }
            let variants = counts.iter().map(|&n| random_value(h, rng, n, depth - 1)).collect();
            h.sum_from_tags(tags, variants).unwrap()
        }
    }
}

#[test]
fn random_shapes_round_trip_and_reject_truncation() {
    let mut rng = Rng(0x5EED);
    for i in 0..400 {
        let mut h = Heap::new();
        let v = random_value(&mut h, &mut rng, i % 7, 3);
        let value = check(&mut h, &v);
        let bytes = value.encoded().unwrap();
        for n in 0..bytes.len() {
            assert!(ValidatedValue::load(&bytes[..n], LIMITS).is_err());
        }
    }
}

// --- adversarial input ----------------------------------------------------------------------
//
// Truncation is the easy malformed-input family: it shortens the buffer, so the bounds checks
// catch it. The interesting families corrupt a length or a tag IN PLACE, leaving the buffer
// exactly as long as the decoder expects — which is where wrapped arithmetic, wire-sized
// reservations, unbounded recursion, and structurally impossible columns live.
//
// Several of these depend on the build profile (a debug overflow panic is a release wrap), so
// run them both ways: `cargo test` and `cargo test --release`.

/// Word values chosen to break size arithmetic: zero and small tags, the wrap-to-large
/// maximum, the wrap-to-small `2^63` (doubling it is 0), and a value big enough to make any
/// reservation fatal if it were believed.
const NASTY: [u64; 8] = [0, 1, 2, 5, u64::MAX, 1 << 63, 1 << 61, 1 << 32];

/// A successful decode must still be safe to import, shape, hash and republish.
#[test]
fn mutated_headers_never_panic() {
    let mut rng = Rng(0xD15EA5E);
    for i in 0..40 {
        let mut h = Heap::new();
        let v = random_value(&mut h, &mut rng, 1 + i % 5, 3);
        let mut words = write(&mut h, &v, LIMITS).unwrap();
        for word in 0..words.len() {
            let original = words[word];
            for nasty in NASTY {
                words[word] = nasty.to_le();
                if let Ok(value) = ValidatedValue::load(bytemuck::cast_slice(&words), LIMITS) {
                    let mut heap = Heap::new();
                    let x = value.import(&mut heap);
                    assert_eq!(value, check(&mut heap, &x));
                }
            }
            words[word] = original;
        }
    }
}

#[test]
fn literals_require_one_row_even_during_typing() {
    for literal in [col::unit(0), col::ints(vec![1, 2])] {
        let mut b = crate::Builder::<crate::NumOp>::default();
        let input = b.input();
        let rows = literal.root().len();
        let node = b.add(crate::Op::Lit(literal), vec![input]);
        let g = b.finish(node);
        let error = format!("literal: expected one row, got {rows}");
        assert_eq!(crate::shape_of(&g, &crate::Shape::Unit), Err(error.clone()));
        let mut h = crate::Heap::new();
        let arg = h.unit(3);
        assert_eq!(h.eval(&g, arg), Err(error));
    }
}

/// A subtree's leaves have bounds of their own, not those of the leaves at the same places in
/// another subtree: too narrow bounds would cut the results of arithmetic short.
#[test]
fn subtrees_imported_apart_keep_their_own_bounds() {
    let mut h = Heap::new();
    let (a, b, c) = (h.i64(vec![7, 7]), h.i64(vec![1000, 1001]), h.i64(vec![-5, 1 << 40]));
    let inner = h.prod([b, c]);
    let v = h.prod([a, inner]);
    let words = write(&mut h, &v, LIMITS).unwrap();
    let frame = ValidatedValue::from_words(words, LIMITS).unwrap();
    let (first, second) = (frame.root().child(0).unwrap(), frame.root().child(1).unwrap());
    for (field, expected) in [
        (first, [7, 7]),
        (second.child(0).unwrap(), [1000, 1001]),
        (second.child(1).unwrap(), [-5, 1 << 40]),
        (first, [7, 7]),
    ] {
        let mut h = Heap::new();
        let x = field.import(&mut h);
        let one = h.i64(vec![1, 1]);
        let y = h.bin(x, one, crate::flat::kernels::wise::Bin::Add);
        assert_eq!(&*h.ints(&y), &expected.map(|x| x + 1));
    }
    // A subtree of several nodes, after its fields and before the whole.
    let mut h = Heap::new();
    let x = second.import(&mut h);
    let (x, y) = h.unpair(x);
    for (x, expected) in [(x, [1000, 1001]), (y, [-5, 1 << 40])] {
        let one = h.i64(vec![1, 1]);
        let y = h.bin(x, one, crate::flat::kernels::wise::Bin::Add);
        assert_eq!(&*h.ints(&y), &expected.map(|x| x + 1));
    }
}
