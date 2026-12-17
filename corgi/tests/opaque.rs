//! The same graph must type before and after substituting concrete shapes.
use corgi::{
    compile, node_shapes, parse_ml, shape_of,
    Shape::{self, *},
};

const A: Shape = Opaque(0);
const B: Shape = Opaque(1);

fn list(t: Shape) -> Shape {
    List(Box::new(t))
}
fn pair(x: Shape, y: Shape) -> Shape {
    Prod(vec![x, y])
}

fn check(src: &str, input: Shape, expected: Shape) {
    let graph = parse_ml(src).unwrap();
    assert_eq!(
        shape_of(&graph, &input),
        Ok(expected.clone()),
        "{src} at {input}"
    );
    let nodes = node_shapes(&graph, &input).unwrap();
    assert_eq!(nodes[graph.output()], expected);
    let compiled = compile(graph, &input).unwrap();
    assert_eq!(
        shape_of(compiled.graph(), &input),
        Ok(expected),
        "{src} at {input}"
    );
}

#[test]
fn repeated_parameters_must_agree() {
    for (src, input) in [
        ("input.0", A),
        ("input : int", A),
        ("input len", A),
        ("(input, input) add", A),
        ("input select", Prod(vec![Int, A, B])),
        ("input eq", pair(A, B)),
        ("input match (0 (x -> x), 1 (y -> y))", Sum(vec![A, B])),
        ("input fold ((_, x) -> x)", pair(A, list(B))),
    ] {
        let g = parse_ml(src).unwrap();
        let err = shape_of(&g, &input).unwrap_err();
        assert!(err.contains("T0"), "{src} at {input}: {err}");
        assert!(compile(g, &input).is_err(), "{src} at {input}");
    }
}

#[test]
fn substitute_shapes_in_one_graph() {
    for (x, y) in [
        (A, B),
        (Int, Int),
        (Unit, Int),
        (Float, Unit),
        (pair(Int, Int), list(Float)),
        (list(Int), Sum(vec![Unit, Int])),
    ] {
        let k = x.clone();
        let v = y.clone();
        check(
            "let (k, x, y) = input in (k, (x, y))",
            Prod(vec![k.clone(), x.clone(), y.clone()]),
            pair(k.clone(), pair(x.clone(), y.clone())),
        );
        check(
            "input map (x -> (x, x))",
            list(x.clone()),
            list(pair(x.clone(), x.clone())),
        );
        check(
            "input fold ((_, x) -> x)",
            pair(x.clone(), list(x.clone())),
            x.clone(),
        );
        check(
            "input match (0 (x -> x), 1 (y -> y))",
            Sum(vec![x.clone(), x.clone()]),
            x.clone(),
        );
        check("input sort", list(x.clone()), list(x.clone()));
        check("input head", list(x.clone()), x.clone());
        check("input hash", x.clone(), Int);
        check(
            "let (x, y) = input in ((x, y) lt, x, y) select",
            pair(x.clone(), x.clone()),
            x,
        );
        let values = list(pair(v, Int));
        let args = pair(k, values.clone());
        check(
            "let (_, vals) = input in vals map ((v, _) -> (v, 1))",
            args.clone(),
            values,
        );
        let count = "let (_, vals) = input in let diffs = vals map ((_, d) -> d) in let n = diffs fold_add in (n, (n, 1)) enlist filter";
        check(count, args, list(pair(Int, Int)));
    }
}

#[test]
fn injection_infers_its_payload_from_the_argument() {
    use corgi::{Builder, NumOp, Op};
    let graph = |other| {
        let mut b = Builder::<NumOp>::default();
        let x = b.input();
        let result = b.add(Op::Inject(0, vec![None, Some(other)]), vec![x]);
        b.finish(result)
    };
    assert_eq!(shape_of(&graph(Unit), &A), Ok(Sum(vec![A, Unit])));
    assert!(shape_of(&graph(list(A)), &Int)
        .unwrap_err()
        .contains("concrete"));
}

#[test]
fn opaque_parameters_carry_no_data() {
    let abstract_shape = Sum(vec![Unit, list(pair(Int, A))]);
    assert!(!abstract_shape.is_concrete());
    assert!(Sum(vec![Unit, list(pair(Int, Float))]).is_concrete());
    assert_eq!(
        corgi::Pattern::from(&abstract_shape).whole(),
        Some(abstract_shape)
    );
}

#[test]
#[should_panic(expected = "data requires a concrete shape")]
fn a_default_row_requires_concrete_elements_even_for_an_empty_list() {
    corgi::Heap::new().default_row(&list(A));
}
