use crate::columns as col;
use super::*;
use crate::ops::NumOp;
use crate::{eval_graph, shape_of, Builder};

/// `repeat(x, k) -> [(x, i) for i in 0..k]`: a one-to-many kernel.
struct Repeat { input: Shape, output: Shape }
impl HostKernel for Repeat {
    fn name(&self) -> &str { "repeat" }
    fn input(&self) -> &Shape { &self.input }
    fn output(&self) -> &Shape { &self.output }
    fn eval(&self, h: &mut Heap<'_>, input: Handle) -> Handle {
        let (a,b) = h.unpair(input);
        let (xs_, ks_) = (h.ints(&a), h.ints(&b));
        let (mut x, mut i, mut ends) = (Vec::new(), Vec::new(), Vec::new());
        for r in 0..xs_.len() {
            for k in 0..ks_[r] {
                x.push(xs_[r]);
                i.push(k);
            }
            ends.push(x.len());
        }
        h.release(a);
        h.release(b);
        let pair = [h.i64(x), h.i64(i)];
        let elems = h.prod(pair);
        h.list_from_ends(ends, elems).unwrap()
    }
}
fn repeat() -> HostOp {
    let p = Shape::Int;
    HostOp(Arc::new(Repeat {
        input: Shape::Prod(vec![p.clone(), p.clone()]),
        output: Shape::List(Box::new(Shape::Prod(vec![p.clone(), p]))),
    }))
}

#[test]
fn a_host_kernel_types_runs_and_checks() {
    let p = Shape::Int;
    let mut b = Builder::<NumOp>::default();
    let x = b.input();
    let out = b.add(NumOp::Host(repeat()), vec![x]);
    let g = b.finish(out);
    let input_shape = Shape::Prod(vec![p.clone(), p.clone()]);
    // Typed on zero rows, without running the kernel.
    assert_eq!(shape_of(&g, &input_shape).unwrap(), Shape::List(Box::new(Shape::Prod(vec![p.clone(), p.clone()]))));
    // A mismatched input is a type error.
    assert!(shape_of(&g, &p).is_err());
    let v = eval_graph(&g, col::prod(vec![col::ints(vec![7, 9]), col::ints(vec![2, 0])]));
    assert_eq!(&*v.root().ends(), &[2, 2]);
    let cols = v.root().child(0).unwrap();
    assert_eq!(&*cols.child(0).unwrap().ints(), &[7, 7]);
    assert_eq!(&*cols.child(1).unwrap().ints(), &[0, 1]);
}

/// Empty products and opaque parameters in a host signature fail at typing time.
#[test]
fn invalid_host_shapes_are_type_errors() {
    struct K(Shape, Shape);
    impl HostKernel for K {
        fn name(&self) -> &str { "k" }
        fn input(&self) -> &Shape { &self.0 }
        fn output(&self) -> &Shape { &self.1 }
        fn eval(&self, _: &mut Heap<'_>, x: Handle) -> Handle { x }
    }
    let p = Shape::Int;
    let empty = Shape::Prod(vec![]);
    let nested = Shape::Prod(vec![empty.clone(), p.clone()]);
    let typed = |input: &Shape, output: &Shape| {
        let mut b = Builder::<NumOp>::default();
        let x = b.input();
        let out = b.add(NumOp::Host(HostOp(Arc::new(K(input.clone(), output.clone())))), vec![x]);
        shape_of(&b.finish(out), input)
    };
    let opaque = Shape::List(Box::new(Shape::Opaque(0)));
    assert!(typed(&opaque, &p).unwrap_err().contains("concrete"));
    assert!(typed(&p, &opaque).unwrap_err().contains("concrete"));
    assert!(typed(&empty, &p).is_err());
    assert!(typed(&nested, &p).is_err());
    assert!(typed(&p, &empty).is_err());
    assert!(typed(&p, &nested).is_err());
    assert_eq!(typed(&Shape::Unit, &p).unwrap(), p);
    let later = Shape::Prod(vec![p.clone(), empty.clone()]);
    assert!(typed(&later, &p).is_err());
    assert!(typed(&p, &later).is_err());
    assert!(typed(&p, &Shape::List(Box::new(empty.clone()))).is_err());
    assert!(typed(&p, &Shape::Sum(vec![Shape::Unit, later.clone()])).is_err());
    assert_eq!(typed(&Shape::Prod(vec![p.clone(), Shape::Unit]), &p).unwrap(), p);
}

/// Two calls of one kernel on one input merge under CSE; calls of two kernels do not.
#[test]
fn cse_merges_calls_of_one_kernel_only() {
    let (k, other) = (repeat(), repeat());
    let mut b = Builder::<NumOp>::default();
    let x = b.input();
    let calls = vec![
        b.add(NumOp::Host(k.clone()), vec![x]),
        b.add(NumOp::Host(k), vec![x]),
        b.add(NumOp::Host(other), vec![x]),
    ];
    let out = b.tuple(calls);
    let g = b.finish(out);
    let hosts = |g: &crate::Graph<NumOp>| g.nodes.iter().filter(|n| matches!(n.kind, crate::graph::NodeKind::Op(NumOp::Host(_)))).count();
    assert_eq!(hosts(&g), 3);
    assert_eq!(hosts(&crate::cse(g)), 2);
}

#[test]
fn two_kernels_are_distinct_one_kernel_is_itself() {
    let (a, b) = (repeat(), repeat());
    assert!(a == a.clone());
    assert!(a != b);
}
