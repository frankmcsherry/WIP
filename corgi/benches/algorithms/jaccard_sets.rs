//! Jaccard similarity of two sets of integers.

use crate::columns as col;
use crate::common::{int_lists, run_case, Cfg, Rng};
use std::collections::HashSet;

fn reference(a: &[i64], b: &[i64]) -> f64 {
    let sa: HashSet<i64> = a.iter().copied().collect();
    let sb: HashSet<i64> = b.iter().copied().collect();
    let union = sa.union(&sb).count();
    if union == 0 {
        return 1.0;
    }
    sa.intersection(&sb).count() as f64 / union as f64
}

pub fn run(cfg: &Cfg) {
    let mut rng = Rng::new(15);
    let list = |rng: &mut Rng| (0..cfg.list_len(rng, 33)).map(|_| rng.below(40 * cfg.scale as i64)).collect::<Vec<i64>>();
    let rows: Vec<(Vec<i64>, Vec<i64>)> = (0..cfg.list_rows()).map(|_| (list(&mut rng), list(&mut rng))).collect();
    let input = col::prod(vec![
        int_lists(&rows.iter().map(|r| &r.0[..]).collect::<Vec<_>>()),
        int_lists(&rows.iter().map(|r| &r.1[..]).collect::<Vec<_>>()),
    ]);
    let expected = col::floats(rows.iter().map(|(a, b)| reference(a, b)).collect());
    let rust = || rows.iter().map(|(a, b)| reference(a, b)).collect::<Vec<_>>();
    run_case(cfg, "jaccard_sets", "two lists of 0-32 values below 40", include_str!("../../algorithms/jaccard_sets.col"), input, expected, rust);
}
