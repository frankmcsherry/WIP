use super::*;

/// An integer is the same value whatever storage holds it: a byte leaf and an `i64` leaf of the
/// same integers are equal and hash alike, and a float leaf is never equal to an integer one.
#[test]
fn integers_are_equal_across_storages() {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let h = |v: &Value| {
        let mut s = DefaultHasher::new();
        v.hash(&mut s);
        s.finish()
    };
    let (bytes, wide) = (Value::u8(vec![0, 7, 255]), Value::i64(vec![0, 7, 255]));
    assert_eq!(bytes, wide);
    assert_eq!(h(&bytes), h(&wide));
    assert_ne!(Value::u8(vec![1]), Value::i64(vec![-255]));
    assert_ne!(Value::i64(vec![0]), Value::f64(vec![0.0]));
}

/// `Value::int` holds integers as bytes when every one fits (an empty column too), else as `i64`s,
/// and either is the value `Value::i64` of the same integers is.
#[test]
fn int_picks_the_narrowest_storage() {
    let bytes = |v: &Value| matches!(v, Value(Repr::Prim(Prim(Storage::U8(_)))));
    for (xs, narrow) in [(vec![0, 7, 255], true), (vec![], true), (vec![0, 256, 3], false), (vec![-1, 3], false)] {
        let v = Value::int(xs.clone());
        assert_eq!(bytes(&v), narrow, "{xs:?}");
        assert_eq!(v, Value::i64(xs));
    }
}

/// Cloning a list should share its partition, which can be as large as its payload.
#[test]
fn cloning_a_list_shares_its_partition() {
    let list = Value(Repr::List(Bounds::offsets(vec![1, 3, 6]), Box::new(Value::i64(vec![0; 6]))));
    let copy = list.clone();
    let (Value(Repr::List(Bounds(Partition::Offsets(a)), _)), Value(Repr::List(Bounds(Partition::Offsets(b)), _))) = (&list, &copy)
    else {
        panic!("expected two offset-partitioned lists")
    };
    assert!(Arc::ptr_eq(a, b), "clone copied the partition");
}

/// Equality is still by the PARTITION — the shared-buffer check is only a fast path, so two
/// distinct buffers describing one partition stay equal, as do a `Stride` and its offsets.
#[test]
fn equality_is_by_partition_not_buffer() {
    assert_eq!(Bounds::offsets(vec![1, 3, 6]), Bounds::offsets(vec![1, 3, 6]));
    assert_eq!(Bounds::offsets(vec![2, 4, 6]), Bounds(Partition::Stride(2, 3)));
    assert_ne!(Bounds::offsets(vec![1, 3, 6]), Bounds::offsets(vec![1, 3, 5]));
}

/// `inject` assigns every row one tag, so the assignment is two words: no discriminant column
/// and no offset column, at any row count. This is the `Sum`-side twin of a uniform `Bounds`
/// becoming a `Stride`, and it is the state a `Fail` column that has not failed stays in.
#[test]
fn one_tag_throughout_costs_no_columns() {
    let t = Tags::from_tags(vec![2, 2, 2, 2], &mut [0; 3]);
    assert!(matches!(t, Tags(Assignment::Const(2, 4))));
    // ...and every row still reads back the same as the column form would answer.
    assert_eq!(t.tags_iter().collect::<Vec<_>>(), vec![2, 2, 2, 2]);
    assert_eq!((0..4).map(|i| t.offset_at(i)).collect::<Vec<_>>(), vec![0, 1, 2, 3]);
}

/// Equality and hash are by the ASSIGNMENT, so the two representations are interchangeable —
/// the property that lets `Const` appear anywhere a `Column` would without being observable.
#[test]
fn const_and_column_assignments_agree() {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let konst = Tags(Assignment::Const(1, 3));
    let column = Tags(Assignment::Column(Prim(Storage::U8(Arc::new(vec![1, 1, 1]))), Arc::new(vec![0, 1, 2])));
    assert_eq!(konst, column);
    let h = |t: &Tags| {
        let mut s = DefaultHasher::new();
        t.hash(&mut s);
        s.finish()
    };
    assert_eq!(h(&konst), h(&column));
    // a mixed assignment is not equal to either.
    assert_ne!(konst, Tags::from_tags(vec![1, 0, 1], &mut [0; 2]));
}

#[test]
fn checked_construction_and_defaults() {
    use std::panic::catch_unwind;
    assert!(catch_unwind(|| Value::prod(vec![])).is_err());
    assert!(catch_unwind(|| Value::product(1, vec![Value::unit(2)])).is_err());
    assert!(catch_unwind(|| Value::list(vec![2, 1].into(), Value::unit(1))).is_err());
    assert!(catch_unwind(|| Value::list(vec![1].into(), Value::unit(2))).is_err());
    assert!(catch_unwind(|| Value::sum(vec![1], vec![Value::unit(1)])).is_err());
    assert!(catch_unwind(|| Value::sum(vec![0], vec![Value::unit(0)])).is_err());
    assert_eq!(Value::product(7, vec![]), Value::unit(7));
    let s = Shape::Sum(vec![Shape::Prod(vec![Shape::Int, Shape::Float]), Shape::List(Box::new(Shape::Unit))]);
    let v = Value::default_row(&s);
    assert_eq!(shape_of_value(&v), s);
    let View::Sum(tags, lanes) = v.view() else { unreachable!() };
    assert_eq!((tags.tag_at(0), tags.offset_at(0)), (0, 0));
    let fields = lanes[0].fields().unwrap();
    assert_eq!(fields[0].int_at(0), 0);
    assert_eq!(fields[1].float_at(0).to_bits(), 0);
    assert!(lanes[1].is_empty());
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
    let literal = crate::rest::literal(&mut h, v).unwrap();
    let node = b.add(Op::Lit(literal), vec![input]);
    assert_eq!(crate::eval_graph(&b.finish(node), Value::unit(2)),
               Value::prod(vec![Value::unit(2), Value::int([7, 7])]));
}
