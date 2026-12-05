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
- `kernels`: six families (`shape`, `moves`, `wise`, `rows`, `order`, `bodies`), each but `bodies` an op enum and one function that applies it; families do not depend on each other, except that `order` uses `wise`'s comparison and `rows`'s monoids.
  In `order`, each kind of node sorts its own rows within the runs the columns before it left, and hands its parts the same task.
- `eval`: programs of ops and the evaluator.
- `bridge`: corgi graphs and values into the flat engine; the only module besides `shadow` that depends on corgi.
- `shadow`: drop-in replacements for corgi's `eval_graph`, `hash` and `arrange` calls, which return corgi's answer and, with `FLAT_SHADOW=<file>`, also run the flat engine, compare, and time both. `shadow::census` counts a host's resident columns by role (`FLAT_CENSUS=<file>`).

## Checking and measuring

All from this directory, `cargo build --release --bins` first.
For timings, build with `cargo build --profile measure --bins` and run the same binaries from `target/measure/`: one codegen unit, so the numbers do not move with how the files split into compilation units (about twice the rebuild time).

- `cargo test --release`: unit tests.
- `target/release/conform`: 81 cases, flat against corgi.
- `target/release/corpus --check`: corgi's algorithm corpus (`../corgi/benches/algorithms`), flat against corgi and the reference; without `--check` it also times both; `--profile` gives time per op.
- `target/release/corpus --programs`: corgi's `programs/*.col`, results only.
- `target/release/arrbench [ROWS]`: the arrangement calls DDIR makes most (gather, group bounds, survey, hash, sort) on `(Int, Text, Text)`, and survey also on `(Int, Int)` and on sides 1000 to 1.
- `target/release/sortbench [ROWS [SEGMENT]]`: the arrangement sort on several key shapes.

## Status

Every check passes against corgi: the tests, `conform`, the corpus, and corgi's programs.
In DDIR (a local branch that routes DDIR's corgi calls through `shadow`), every shadowed call agreed with corgi on the AoC suite, nine example programs and the 41 LDBC SF0.1 reads; DDIR's host functions (`call ...`) were the one gap: flat now has a `call` op (`eval::Kernel`, `Op::Call`) that runs flat's own implementation of a host function, found by name through `bridge::translate_with`; DDIR's kernels are not yet written for it.

Measured time, flat over corgi (lower is better; under 1 is faster than corgi), on one laptop:

| what | flat / corgi |
|---|---:|
| algorithm corpus, 48 programs, geometric mean, 65,536 rows | 0.97 on December 5 (20 programs faster; the slowest, run_length_encode_cut, 1.43); 1.03 on December 3 at a69f7cf |
| algorithm corpus, geometric mean, 4,096 rows | 0.89 on December 5 (29 programs faster; the slowest, itoa and days_from_civil, 1.30) |

The LDBC figures measured earlier (`sort_blocks` 1.91, `gather` 1.49 and others) predate the column-wise sort and the changes below, and have not been measured again.

How the kernels are held to their shape:

- Lane-wise: every kernel works a column at a time.
- A column's storage is matched once, outside the loop over its rows: `with_ints` and `with_int_slice` (in `col.rs`) bind a reader or a slice per storage, and `lanes_of` and `spans_of` read a sum's lanes and a list's rows for many rows at once.
- Narrow columns stay narrow through ops whose result fits (bytes through min, max, bitwise ops and select), and integers are read at their storage rather than widened.
- The sort goes a column at a time, by the contract datatoad's and corgi's sorts share; its work follows the runs still tied, and it hands back the sorted columns it produces. Find narrows each needle's range a column at a time.
- Positions that follow from structure (row spans, row-relative offsets, delimiters) are computed in the loop that uses them, not written out as columns first: gather by rows of positions, append and split each go in one pass. Measured: writing such index columns cost up to 2x against walking the rows.

Known open items:

- Survey refines one field at a time, where corgi merges up to four leaf fields as one tuple key: 1.5x corgi on `(Int, Int)` with sides 1000 to 1.
- Hash copies a route before reading it, where it could read through its positions; sort, survey, find, `signs` and gather read through.
- Index columns are `usize`; `u32` would halve their bytes.
- The sort's run bookkeeping costs about 6% in SortBy on short rows of integer pairs, against 10% faster text.
- Some kernels that rarely run still widen integers to i64 first (`ints()`).
- `BinK`/`CmpK` (ops with a constant) are redundant now that `bin` reads a constant operand.
- Affine row ends with `a != b` are handled in three places but never built.
