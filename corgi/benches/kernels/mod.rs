//! The Value boundary for the row kernels measured by both benchmark drivers.
use corgi::flat::{bridge::{into_corgi, view}, heap::{Ends, Heap}};
use corgi::Value;

pub fn sort_perm(v: &Value) -> Vec<usize> {
    sort_blocks(&[v.len() as i64], v).0
}

pub fn sort_blocks(ends: &[i64], v: &Value) -> (Vec<usize>, Vec<bool>) {
    let mut h = Heap::new();
    let x = view(&mut h, v);
    h.sort_rows(&x, Ends::Col(ends))
}

pub fn gather_lanes(srcs: &[&Value], tags: &[usize], rows: &[usize]) -> Value {
    let mut h = Heap::new();
    let xs: Vec<_> = srcs.iter().map(|v| view(&mut h, v)).collect();
    let out = h.gather(&xs.iter().collect::<Vec<_>>(), tags, rows);
    into_corgi(h, srcs[0], out)
}
