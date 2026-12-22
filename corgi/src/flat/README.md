# corgi::flat

corgi's values held as flat headers in an arena, with kernels written against that representation.
It runs corgi's graphs directly: `corgi::eval_graph`, `corgi::shape_of` and `Program` run and type graphs with it.
The optimizer uses the same evaluator for per-node typing and scalar constant folding.

## The representation

A value is a handle to a header in an arena (`heap/`).
Three vectors hold everything: headers (row count, reference count, node kind), children of products and sums, and columns.
A node owns nothing; every field is an index.

- Columns are the only reference-counted data (`col.rs`), and may be borrowed in place from an input buffer (`parcel_lane`).
- A list holds one row-ends column, or a stride for rows of one length; a sum a tags column and an offsets column, or the row numbers as its offsets where every row is in one lane. The node says which, so a stride or the row numbers are never read as data. Columns may be shared between headers.
- An integer column is held by frame of reference: a base, unsigned offsets of one width (zero, one or eight bytes; two and four are planned) and bounds that hold every element. A constant is width zero and holds no buffer: constant leaves, constant tags.
- A route is a node that names rows of another node instead of copying them; gather makes routes and composes them, and ops that do not look through a route resolve it in place, one level deep: leaves are copied, and fields, elements and lanes that are not leaves become routes.
- A miss (a position past the rows) reads as the default.

## The code

`mod.rs` has the module map.

- `col`, `heap`: columns and the arena, with routes and gather.
- `kernels`: six families (`shape`, `moves`, `wise`, `rows`, `order`, `bodies`), each but `bodies` an op enum and one function that applies it; families do not depend on each other, except that `order` uses `wise`'s comparison and `rows`'s monoids.
  In `order`, each kind of node sorts its own rows within the runs the columns before it left, and hands its parts the same task.
- `eval` runs graph nodes in dependency order. Each graph caches its read counts for last-use moves.
  Immediate arithmetic, bitwise operations and min/max select `BinK` and immediate comparisons select `CmpK`.
  The ordinary `bin` kernel also recognizes constant integer columns and calls `bin_k`.
- Typing runs the graph on zero rows. Per-node typing observes every outer result, including dead nodes.
- `rest` imports validated frames into the heap and publishes results. Inputs can borrow their lanes.
  A literal copies its one-row frame into the heap and routes every anchor row to entry zero.

## Checking and measuring

The unit tests are corgi's (`cargo test` in `corgi/`).
The randomized ordering, survey and gather tests use plain Rust rows with derived ordering.

## Historical measurements

These comparisons predate the removal of the original evaluator.

Measured time, flat over corgi (lower is better; under 1 is faster than corgi), on one laptop:

| what | flat / corgi |
|---|---:|
| algorithm corpus, 48 programs, geometric mean, 65,536 rows | 0.97 on December 5 (20 programs faster; the slowest, run_length_encode_cut, 1.43); 1.03 on December 3 at a69f7cf |
| algorithm corpus, geometric mean, 4,096 rows | 0.89 on December 5 (29 programs faster; the slowest, itoa and days_from_civil, 1.30) |
| ClickBench, 44 queries on 1M rows, geometric mean (release, mimalloc) | 1.06 on December 6 (two over 1.5: q35 and q27, both sorts of multi-field keys) |
| DDIR shadow, LDBC SF0.1, by op | December 6: sort_blocks 0.84, gather_lanes 0.51, survey_groups 0.60, group_bounds 0.17, gather 1.01, eval 1.04, hash 1.13 |

How the kernels are held to their shape:

- Lane-wise: every kernel works a column at a time.
- A column's storage is matched once, outside the loop over its rows: `with_ints` and `with_int_slice` (in `col.rs`) bind a reader or a slice per storage, and `lanes_of` and `spans_of` read a sum's lanes and a list's rows for many rows at once.
- Narrow columns stay narrow through ops whose result fits (bytes through min, max, bitwise ops and select), and integers are read at their storage rather than widened.
- The sort goes a column at a time, by the contract datatoad's and corgi's sorts share; its work follows the runs still tied, and it hands back the sorted columns it produces. Find narrows each needle's range a column at a time.
- Positions that follow from structure (row spans, row-relative offsets, delimiters) are computed in the loop that uses them, not written out as columns first: gather by rows of positions, append and split each go in one pass. Measured: writing such index columns cost up to 2x against walking the rows. The comparison of lists of leaves is an exception: it writes both sides' row spans, 1,024 pairs at a time, so as to be compiled for the elements' storages alone.

Known open items:

- Ops that do not read through a route resolve it, one level deep; under `cap_list`, which hands every row a route to one shared list, most list ops still pay per logical element rather than per stored one (fold and foldscan read in place).
- Small calls have a fixed cost about 300 ns above corgi's: in DDIR's AoC run `gather` is 1.9x corgi (5.0 against 2.6 ms, about 0.3% of the run) on calls of 10 to 85 rows of 6-leaf products, small because AoC's inputs are. Measured on one such call (29 rows): corgi 230 ns; flat 530 ns, of which borrowing the corgi value into a new arena (`view`) is 160, the arena's vectors growing from empty about 110 (starting them at 64 entries removed it, at 40 ns for an arena never used), and the rest gather's bookkeeping per node (a vector per leaf, the tags and children lists). Per row flat is faster: at 1,000 rows 2.7 against 3.6 us. The view goes away when the host holds flat values.
- A sort of a key with several fields packs leading fields by their ranges, where corgi sorts the first field and checks the rest are already in order within ties: ClickBench q35 is 1.7x corgi.

- Survey refines one field at a time, where corgi merges up to four leaf fields as one tuple key: 1.5x corgi on `(Int, Int)` with sides 1000 to 1.
- Hash copies a route before reading it, where it could read through its positions; sort, survey, find, `signs` and gather read through.
- Index columns are `usize`; `u32` would halve their bytes.
- The sort's run bookkeeping costs about 6% in SortBy on short rows of integer pairs, against 10% faster text.
- Some kernels that rarely run still widen integers to i64 first (`ints()`).
