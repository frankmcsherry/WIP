//! Sessions in a sorted stream of event times: a gap over 30 starts a new session.

use crate::columns as col;
use crate::common::{int_lists, run_case, Cfg, Rng};

fn reference(ts: &[i64]) -> (i64, i64) {
    let (mut sessions, mut longest, mut run) = (0i64, 0i64, 0i64);
    for (i, &t) in ts.iter().enumerate() {
        if i == 0 || t - ts[i - 1] > 30 {
            sessions += 1;
            run = 0;
        }
        run += 1;
        longest = longest.max(run);
    }
    (sessions, longest)
}

pub fn run(cfg: &Cfg) {
    let mut rng = Rng::new(12);
    let rows: Vec<Vec<i64>> = (0..cfg.list_rows())
        .map(|_| {
            let n = cfg.list_len(&mut rng, 33);
            let mut t = rng.below(100);
            (0..n).map(|_| { t += rng.below(50); t }).collect()
        })
        .collect();
    let input = int_lists(&rows);
    let out: Vec<(i64, i64)> = rows.iter().map(|r| reference(r)).collect();
    let expected = col::prod(vec![col::ints(out.iter().map(|o| o.0).collect()), col::ints(out.iter().map(|o| o.1).collect())]);
    let rust = || rows.iter().map(|r| reference(r)).collect::<Vec<_>>();
    run_case(cfg, "sessionize", "0-32 sorted events, gaps 0-49, break over 30", include_str!("../../algorithms/sessionize.col"), input, expected, rust);
}
