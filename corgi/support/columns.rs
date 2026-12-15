//! Shared fixture builders for tests and benchmarks. Publish through the public frame API.
use corgi::{Handle, Heap, Limits, Shape, ValidatedValue};
use std::sync::Arc;

pub type Root = Arc<ValidatedValue<'static>>;
pub const LIMITS: Limits = Limits {
    input_bytes: usize::MAX, nodes: usize::MAX, rows: usize::MAX, loaded_bytes: usize::MAX, depth: 128,
};

pub fn finish(h: &mut Heap, v: Handle) -> Root {
    let words = corgi::write(h, &v, LIMITS).unwrap();
    h.release(v);
    Arc::new(ValidatedValue::from_words(words, LIMITS).unwrap())
}

fn build(f: impl FnOnce(&mut Heap) -> Handle) -> Root {
    let mut h = Heap::new();
    let v = f(&mut h);
    finish(&mut h, v)
}

pub fn ints(xs: Vec<i64>) -> Root { build(|h| h.i64(xs)) }
pub fn bytes(xs: Vec<u8>) -> Root { build(|h| h.u8(xs)) }
pub fn floats(xs: Vec<f64>) -> Root { build(|h| h.f64(xs)) }
pub fn unit(rows: usize) -> Root { build(|h| h.unit(rows)) }
pub fn empty(shape: &Shape) -> Root { build(|h| h.empty_for(shape)) }

pub fn prod(fields: Vec<Root>) -> Root {
    let mut h = Heap::new();
    let vs: Vec<_> = fields.iter().map(|x| x.import(&mut h)).collect();
    let v = h.prod(vs);
    finish(&mut h, v)
}

pub fn list(ends: Vec<usize>, elems: Root) -> Root {
    let mut h = Heap::new();
    let v = elems.import(&mut h);
    let list = h.list_from_ends(ends, v).unwrap();
    finish(&mut h, list)
}

pub fn stride(width: usize, rows: usize, elems: Root) -> Root {
    let mut h = Heap::new();
    let v = elems.import(&mut h);
    let list = h.list_stride(width, rows, v).unwrap();
    finish(&mut h, list)
}

pub fn sum(tags: Vec<usize>, lanes: Vec<Root>) -> Root {
    let mut h = Heap::new();
    let vs = lanes.iter().map(|x| x.import(&mut h)).collect();
    let v = h.sum_from_tags(tags, vs).unwrap();
    finish(&mut h, v)
}

pub fn child(value: &Root, i: usize) -> Root {
    let mut h = Heap::new();
    let v = value.root().child(i).unwrap().import(&mut h);
    finish(&mut h, v)
}
