//! The runtime boundary, compiled using only crate-root imports.
use corgi::{
    parse_ml, write, Builder, Demand, Field, Handle, Heap, HostKernel, HostOp, Lens, Limits, NumOp, Op, Run,
    Shape, ValidatedValue,
};
use std::borrow::Cow;
use std::sync::Arc;

const LIMITS: Limits = Limits { input_bytes: 65536, nodes: 100, rows: 1000, loaded_bytes: 131072, depth: 16 };

fn freeze(h: &mut Heap, x: Handle) -> ValidatedValue<'static> {
    let words = write(h, &x, LIMITS).unwrap();
    h.release(x);
    ValidatedValue::from_words(words, LIMITS).unwrap()
}

#[test]
fn selected_subtree_follows_each_child_run() {
    let mut h = Heap::new();
    // Values that need words, which borrow as `i64`.
    let ids = h.i64(vec![7, 1 << 40]);
    let ids = h.prod([ids]);
    let bytes = h.u8(vec![1, 2, 3]);
    let list = h.list_from_ends(vec![0, 3], bytes).unwrap();
    let left = h.prod([ids, list]);
    let other = h.f64(vec![-0., 1.]);
    let right = h.prod([other]);
    let pair = h.prod([left, right]);
    let frame = freeze(&mut h, pair);
    assert_eq!(frame.len(), 2);
    assert_eq!(frame.max_node_rows(), 3);
    let root: Field<'_> = frame.root();
    assert!(root.child(2).is_none());
    let left = root.child(0).unwrap();
    let Cow::Borrowed(dense) = left.child(0).unwrap().ints() else { panic!("expected a borrowed lane") };
    assert_eq!(dense, &[7, 1 << 40]);
    let list = left.child(1).unwrap();
    assert_eq!(&*list.ends(), &[0, 3]);
    let bytes = list.child(0).unwrap();
    assert!(matches!(bytes.ints(), Cow::Owned(_)));
    assert_eq!(&*bytes.ints(), &[1, 2, 3]);
    assert_eq!(root.child(1).unwrap().child(0).unwrap().floats()[0].to_bits(), (-0f64).to_bits());
    let mut h = Heap::new();
    let selected = left.import(&mut h);
    assert_eq!(h.logical_shape(&selected), left.shape());
    let (ids, list) = h.unpair(selected);
    let id = h.field_of(&ids, 0);
    assert_eq!(h.ints(&id).as_ptr(), dense.as_ptr());
    h.release(id);
    h.release(ids);
    let (bounds, elems) = h.split_list(list);
    assert!(bounds.ends().eq([0, 3]));
    assert_eq!(&*h.ints(&elems), &[1, 2, 3]);
    h.release(elems);
    let all = frame.import(&mut h);
    assert_eq!(freeze(&mut h, all), frame);
}

#[test]
fn projection_preserves_retained_unit_and_sum_positions() {
    let mut h = Heap::new();
    let fields = [h.unit(2), h.u8(vec![1, 2])];
    let pair = h.prod(fields);
    let list = h.list_stride(1, 2, pair).unwrap();
    let missed = h.gather_rows(&list, &[0, 9]);
    let (part, elems) = h.split_list(missed);
    assert!(part.ends().eq([1, 1]));
    assert_eq!(h.rows(&elems), 1);
    h.release(elems);
    let lanes = vec![list, h.f64(vec![4.]), h.unit(0)];
    let sum = h.sum_from_tags(vec![0, 1, 0], lanes).unwrap();
    let routed = h.gather_rows(&sum, &[2, 1, 0]);
    h.release(sum);
    let need = Demand::Sum(vec![
        Demand::List(Box::new(Demand::Prod(vec![Demand::All, Demand::None]))),
        Demand::None,
        Demand::All,
    ]);
    let out = h.project(&need, routed).unwrap();
    let frame = freeze(&mut h, out);
    let s = frame.root();
    assert_eq!(&*s.tags(), &[0, 1, 0]);
    let lists = s.child(0).unwrap();
    assert_eq!(lists.child(0).unwrap().shape(), Shape::Prod(vec![Shape::Unit]));
    assert_eq!(&*lists.ends(), &[1, 2]);
    assert_eq!(s.child(1).unwrap().len(), 1);
    assert_eq!(s.child(2).unwrap().len(), 0);
    let mut h = Heap::new();
    let list = lists.import(&mut h);
    let (part, elems) = h.split_list(list);
    assert!(part.ends().eq([1, 2]));
    h.release(elems);
    let default = h.default_row(&s.shape());
    let frame = freeze(&mut h, default);
    assert_eq!(&*frame.root().tags(), &[0]);
    assert_eq!(&*frame.root().child(0).unwrap().ends(), &[0]);
}

struct Identity;
impl HostKernel for Identity {
    fn name(&self) -> &str { "identity" }
    fn input(&self) -> &Shape { &Shape::Float }
    fn output(&self) -> &Shape { &Shape::Float }
    fn eval(&self, _: &mut Heap<'_>, v: Handle) -> Handle { v }
}

#[test]
fn loaded_literal_through_host_preserves_bits_and_typed_empty_lanes() {
    let mut h = Heap::new();
    let bits = 0x7ff8000000000042;
    let x = h.f64(vec![f64::from_bits(bits)]);
    let mut b = Builder::<NumOp>::default();
    let i = b.input();
    let lit = b.add(Op::Lit(Arc::new(freeze(&mut h, x))), vec![i]);
    let out = b.add(NumOp::Host(HostOp(Arc::new(Identity))), vec![lit]);
    let arg = h.unit(2);
    let out = h.eval(&b.finish(out), arg).unwrap();
    assert_eq!(h.floats(&out)[1].to_bits(), bits);
    h.release(out);

    let lanes = vec![h.empty_for(&Shape::Float), h.i64(vec![5])];
    let x = h.sum_from_tags(vec![1], lanes).unwrap();
    let mut b = Builder::<NumOp>::default();
    let i = b.input();
    let lit = b.add(Op::Lit(Arc::new(freeze(&mut h, x))), vec![i]);
    let arg = h.unit(2);
    let out = h.eval(&b.finish(lit), arg).unwrap();
    let frame = freeze(&mut h, out);
    assert_eq!(&*frame.root().tags(), &[1, 1]);
    assert_eq!(frame.root().child(0).unwrap().shape(), Shape::Float);
    assert_eq!(&*frame.root().child(1).unwrap().ints(), &[5, 5]);
}

#[test]
fn rows_and_evaluation() {
    let mut h = Heap::new();
    let x = h.borrow_ints(corgi::IntLane { base: 0, offs: corgi::OffsRef::U64(&[2, 1, 1]) });
    assert_eq!(h.sort_segments(&x, &[]).0, [1, 2, 0]);
    assert_eq!(h.sort_segments(&x, &[2, 3]).1, [true, true, true]);
    let sorted = h.gather_rows(&x, &[1, 2, 0]);
    assert_eq!(h.group_bounds(&sorted), [2, 3]);
    let runs: Vec<Run> = h.survey(&sorted, &sorted);
    assert_eq!(runs.len(), 2);
    let a = h.gather(&[&x, &sorted], &[0, 1], &[0, 0]);
    let b = h.gather_spans(&[&x], &[0], &[0], Lens::All(2));
    let c = h.gather_spans(&[&x], &[0, 0], &[0, 1], Lens::Each(&[1, 1]));
    assert_eq!(h.row_hashes(&a), h.row_hashes(&b));
    assert_eq!(h.equal_idx(&a, &c, &[0, 1], &[0, 1]), [0, 0]);
    let input = h.share(&x);
    let mask = h.eval(&parse_ml("(input, 1) eq").unwrap(), input).unwrap();
    assert_eq!(&*h.mask(&mask), &[0, 1, 1]);
    let one = h.eval(&parse_ml("1").unwrap(), x).unwrap();
    let frame = freeze(&mut h, one);
    assert!(matches!(frame.root().ints(), Cow::Owned(_)));
    assert_eq!(&*frame.root().ints(), &[1, 1, 1]);
    for v in [a, b, c, sorted, mask] {
        h.release(v);
    }
}

#[test]
fn invalid_coverage_is_rejected() {
    let mut h = Heap::new();
    let v = h.unit(1);
    assert!(h.list_from_ends(vec![2, 1], v).is_err());
    let v = h.unit(1);
    assert!(h.list_stride(usize::MAX, 2, v).is_err());
    let v = h.unit(1);
    assert!(h.sum_from_tags(vec![1], vec![v]).is_err());
    let v = h.unit(1);
    assert!(h.sum_from_tags(vec![], vec![v]).is_err());
    let v = h.unit(1);
    assert!(h.project(&Demand::Prod(vec![]), v).is_err());
}

#[test]
#[should_panic(expected = "span exceeds source")]
fn span_cannot_use_gather_miss_semantics() {
    let mut h = Heap::new();
    let x = h.unit(1);
    let _ = h.gather_spans(&[&x], &[0], &[1], Lens::All(1));
}

#[test]
fn integer_reads_cover_empty_lanes_and_one_row_gathers() {
    let mut h = Heap::new();
    let empty = h.i64(vec![]);
    assert!(freeze(&mut h, empty).root().ints().is_empty());
    let empty = h.u8(vec![]);
    assert!(freeze(&mut h, empty).root().ints().is_empty());

    let key = h.i64(vec![-17]);
    let unit = h.unit(1);
    let pair = h.prod([key, unit]);
    let kept = h.gather_rows(&pair, &[0]);
    h.release(pair);
    let (key, unit) = h.unpair(kept);
    h.release(unit);
    // Routing one row of an i64 lane records a constant formula.
    assert!(matches!(freeze(&mut h, key).root().ints(), Cow::Owned(xs) if xs == [-17]));
}

#[test]
#[should_panic(expected = "expected integers")]
fn integer_read_rejects_floats() {
    let mut h = Heap::new();
    let x = h.f64(vec![0.0]);
    let _ = freeze(&mut h, x).root().ints();
}

#[test]
fn scalar_float_keeps_input_bits() {
    use corgi::Scalar;
    for x in [0.0, -0.0, -1.5, f64::INFINITY, f64::NEG_INFINITY, f64::from_bits(0xfff8_0000_0000_0123)] {
        assert_eq!(Scalar::float(x).as_float().unwrap().to_bits(), x.to_bits());
    }
    assert_eq!(Scalar::Int(0).as_float(), None);
}
