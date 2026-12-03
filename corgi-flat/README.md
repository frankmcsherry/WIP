# corgi-flat

A design spike: corgi's values held as flat headers in an arena, with kernels written against that representation.
It runs corgi's compiled graphs (through a bridge from `../corgi`) and is checked against corgi call by call.
It is not a replacement for corgi, and nothing in corgi depends on it.

## The representation

A value is a handle to a header in an arena (`src/heap/`).
Three vectors hold everything: headers (row count, reference count, node kind), children of products and sums, and columns.
A node owns nothing; every field is an index.

- Columns are the only reference-counted data (`src/col.rs`), and may be borrowed in place from an input buffer (`parcel`).
- A list holds one row-ends column, a sum a tags and an offsets column; columns may be shared between headers.
- A column whose values follow from their position is affine, `a + b * i`, and holds no buffer: constants, row numbers, the ends of rows of one length, constant tags.
- A route is a node that names rows of another node instead of copying them; gather makes routes and composes them, and ops that do not look through a route resolve it in place.
- A miss (position -1) reads as the default.

## The code

`src/lib.rs` has the module map.

- `col`, `heap`: columns and the arena, with routes and gather.
- `term`: values outside the arena (extract and import).
- `kernels`: six families (`shape`, `moves`, `wise`, `rows`, `order`, `bodies`), each an op enum and one function that applies it; families do not depend on each other, except that `order` uses `wise`'s comparison.
  In `order`, each kind of node sorts its own rows within the runs the columns before it left, and hands its parts the same task.
- `eval`: programs of ops and the evaluator.
- `bridge`: corgi graphs and values into the flat engine; the only module besides `shadow` that depends on corgi.
- `shadow`: drop-in replacements for corgi's `eval_graph`, `hash` and `arrange` calls, which return corgi's answer and, with `FLAT_SHADOW=<file>`, also run the flat engine, compare, and time both. `shadow::census` counts a host's resident columns by role (`FLAT_CENSUS=<file>`).

## Checking and measuring

All from this directory, `cargo build --release --bins` first.

- `cargo test --release`: unit tests.
- `target/release/conform`: 81 cases, flat against corgi.
- `target/release/corpus --check`: corgi's algorithm corpus (`../corgi/benches/algorithms`), flat against corgi and the reference; without `--check` it also times both; `--profile` gives time per op.
- `target/release/corpus --programs`: corgi's `programs/*.col`, results only.
- `target/release/arrbench [ROWS]`: the arrangement calls DDIR makes most (gather, group bounds, survey, hash, sort) on `(Int, Text, Text)`.
- `target/release/sortbench [ROWS [SEGMENT]]`: the arrangement sort on several key shapes.

## Status

Every check passes against corgi: the tests, `conform`, the corpus, and corgi's programs.
In DDIR (a local branch that routes DDIR's corgi calls through `shadow`), every shadowed call agreed with corgi on the AoC suite, nine example programs and the 41 LDBC SF0.1 reads; DDIR's host functions (`call ...`) are the one gap.

Measured time, flat over corgi (lower is better; under 1 is faster than corgi):

| what | flat / corgi |
|---|---:|
| algorithm corpus, geometric mean | about 1.2 |
| LDBC, `group_bounds` | 1.11 |
| LDBC, `hash` | 1.14 |
| LDBC, program evaluation | 1.02 |
| LDBC, `survey_groups` | 1.26 |
| LDBC, `gather` | 1.49 |
| LDBC, `gather_lanes` | 0.71 |
| LDBC, `sort_blocks` | 1.91 |

Known open items:

- Kernels read the arena's internals directly; a small read API (match a column's storage once, hand back a slice or a stride) would hide the representation and remove a class of per-row storage matches.
- The sort now goes a column at a time (datatoad's and corgi's contract), and find narrows a column at a time; merging (survey) still ranks a copy of both sides, and should go column-wise next. The LDBC figures above predate this change.
- `BinK`/`CmpK` (ops with a constant) are redundant now that `bin` reads a constant operand.
- Affine row ends with `a != b` are handled in three places but never built.
