# corgi-flat

Checks and measurements of corgi's flat evaluator (`corgi::flat`, in `../corgi/src/flat/`) against corgi's own evaluator, and the shadow (`src/shadow.rs`), which runs the flat evaluator beside corgi's inside a host such as DDIR and compares every call.
The evaluator itself, and its README and DESIGN, are in corgi.

## The harnesses

All from `corgi-flat/`, `cargo build --release --bins` first.
For timings, build with `cargo build --profile measure --bins` and run the same binaries from `target/measure/`: one codegen unit, so the numbers do not move with how the files split into compilation units (about twice the rebuild time).

- The unit tests are corgi's: `cargo test --release flat::` in `../corgi`.
- `target/release/conform`: 86 cases, flat against corgi, each result also read back through `to_corgi`.
- `target/release/corpus --check`: corgi's algorithm corpus (`../corgi/benches/algorithms`), flat against corgi and the reference; without `--check` it also times both; `--profile` gives time per op.
- `target/release/corpus --programs`: corgi's `programs/*.col`, results only.
- `CORGI_CLICKBENCH=DIR target/release/clickflat [--check] [--profile] [--split]`: corgi's ClickBench queries on both engines, with DIR made by `../corgi/benches/clickbench/prepare.py`.
- `target/release/rustbench [LOG2_ROWS [FILTER]]`: each kernel family (sort, group, survey, find, gather, hash) on several row types, against plain Rust on the natural row type, cells over 2x marked; then the fixed cost of a call (`calls` runs only that).
