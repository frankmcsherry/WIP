use super::*;
use crate::{
    flat::{
        bridge,
        col::ColData,
        eval,
        heap::{BoundsIn, Heap, TagsIn, V},
    },
    Value,
};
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
    for value in [&x, &y, &z] {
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
        frame(&[3, 1, 4, 1, 0, 0, 0, 0, 1, 0, 2, 0x030201, u64::MAX, 0, 1, 1 << 63, 0, 0xfff8000000000007])
    );
    check(&mut h, &p);
    let list = h.list_with(vec![0, 3], p);
    assert_eq!(write(&mut h, &list, LIMITS).unwrap()[..6], frame(&[2, 2, 0, 1, 4]));
    check(&mut h, &list);
    for len in [0, 7, 8, 9, 255, 256] {
        let elems = h.leaf(ColData::u8(vec![4; len]));
        let list = h.list_with(vec![0, len], elems);
        let image = write(&mut h, &list, LIMITS).unwrap();
        assert_eq!(image[3], u64::from(len > 255).to_le());
        check(&mut h, &list);
    }
}

#[test]
fn formulas_and_widths() {
    let mut h = Heap::new();
    for n in [0, 1, 255, 256, 257, 1025] {
        let a = h.affine_leaf(Affine::constant(7, n), Kind::U8);
        let b = h.leaf(ColData::i64(vec![7; n]));
        let c = h.leaf(ColData::u8(vec![7; n]));
        assert_eq!(write(&mut h, &a, LIMITS).unwrap(), frame(&[n as u64, 0, 3, 7, 0]));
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
    let a = h.affine_leaf(Affine { a: 333, b: -2, len: 400 }, Kind::I64);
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
    let expected = Value::sum(
        vec![0; 4],
        vec![Value::sum(vec![0, 1, 0, 0], vec![Value::i64(vec![9, 7, 9]), Value::unit(1)]), Value::f64(vec![])],
    );
    assert_eq!(value, ValidatedValue::from_value(&Value::prod(vec![expected.clone(), expected]), LIMITS).unwrap());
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
    assert_eq!(x.work, [0, 0, 1]);
    if cfg!(target_endian = "little") {
        let Data::Sum { tags: Tags::Columns(at, _), .. } = x.nodes[0].kind else { panic!() };
        let Lane::U8(tags) = x.lane(at, Kind::U8, 3) else { panic!() };
        assert_eq!(tags.as_ptr(), image[9..].as_ptr().cast());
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
            assert!(h.leaf_i64s_mut(&v).is_none());
        }
        let graph = crate::parse_ml("(input, 1) add").unwrap();
        let v = eval::eval(&mut h, &bridge::translate(&graph), v);
        write(&mut h, &v, LIMITS).unwrap()
    };
    drop(value);
    assert_eq!(output, frame(&[3, 0, 1, 4, 6, 8]));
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
fn exact_formula_records_and_float_identity() {
    let mut h = Heap::new();
    let x = h.affine_leaf(Affine::iota(6), Kind::I64);
    let x = h.list(BoundsIn::Stride { k: 2, rows: 3 }, x);
    let x = h.sum(TagsIn::Const { tag: 0, rows: 3 }, [x]);
    assert_eq!(write(&mut h, &x, LIMITS).unwrap(), frame(&[3, 3, 1, 1, 0, 2, 2, 2, 0, 4, 0, 1]));
    let f = |bits| ValidatedValue::from_words(frame(&[1, 0, 2, bits]), LIMITS).unwrap();
    assert_ne!(f(0), f(1 << 63));
    assert_ne!(f(0x7ff8000000000001), f(0x7ff8000000000002));
    let a = ValidatedValue::from_words(frame(&[1, 0, 4, 17, 999]), LIMITS).unwrap();
    let b = ValidatedValue::from_words(frame(&[1, 0, 3, 17, 0]), LIMITS).unwrap();
    assert_eq!(a, b);
    assert_eq!(hash(&a), hash(&b));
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
    let x = h.empty_leaf(Kind::I64);
    assert_eq!(write(&mut h, &x, LIMITS).unwrap(), frame(&[0, 0, 1]));
    let x = h.affine_leaf(Affine::iota(100), Kind::I64);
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
    let size = 2 * size_of::<Node>() + 64;
    assert!(ValidatedValue::copy_from(bytemuck::cast_slice(&f), Limits { loaded_bytes: size - 1, ..LIMITS }).is_err());
    assert!(ValidatedValue::copy_from(bytemuck::cast_slice(&f), Limits { loaded_bytes: size, ..LIMITS }).is_ok());
}

#[test]
fn single_destination_reserves_tags_and_offsets_together() {
    let mut f = vec![64, 2, 0, 3, 1, 0, 1, 0];
    f.extend([0x0101010101010101; 8]);
    f.extend([0; 8]);
    let f = frame(&f);
    let v = ValidatedValue::copy_from(bytemuck::cast_slice(&f), LIMITS).unwrap();
    assert_eq!(v.work.len(), 64 + 8 + 64);
    assert_eq!(v.work.capacity(), v.work.len());
    assert_eq!(v.work[64 + 8..], (0..64).collect::<Vec<u64>>());
    assert_eq!(v, ValidatedValue::load(bytemuck::cast_slice(&f), LIMITS).unwrap());
}
