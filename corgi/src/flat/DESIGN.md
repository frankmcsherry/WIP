# Ordering ops: contracts and structure

This note says what sort, group bounds, survey and find must cost, and how each meets that by structural recursion over a value's type.
A bound is a property the code must have, whatever the data; a method is how one case meets it.
The bounds come first because the worst failures so far were methods that looked right and broke a bound nobody had written down.

Measurements below name the binary that took them; `allocbench`, `branchbench`, `callbench`, `findbench` and `surveybench` were one-off tools, removed on December 6 and kept in git history.

## The failure this guards against

Every factor over 100x seen so far was one mechanism.
A level built per-row state (row lists, span lists, position lists) for every row of every open class, before its merge could skip any of them.
At the top, one class holds every row of both sides, so the level cost the larger side even when the answer was one run.
It appeared in flat's list level (fixed for lists of leaves in d0df084), flat's sum level, flat's list-of-non-leaves level, corgi's sum and list levels, and the old find's `ends().to_vec()`.

The rule below forbids it: a level may spend in proportion to the work set it is handed, never to the size of the node it reads.

## Terms

- `n`, `m`: the rows of the inputs.
- Structural order: leaves by their order words; a product by its fields in turn, nested products spread out; a sum by tag, then by the payload in its lane; a list lexicographically, a row that is a prefix of another first.
- `D`: the distinguishing work of a sorted input, the sum over rows of the elements that must be read to tell the row from its sorted neighbours, plus one per row.
- `C`: the elements compared, counting each pair of rows up to their first difference (or the shorter row's end), never past it.
- `R`: the runs a survey reports (at most about twice the smaller side, plus one).
- The work set of a level: what the level above hands it to refine. For sort, the positions still tied. For survey and find, the open classes.
- A level reads a node at a row when it reads anything indexed by that row: a word, an end, a tag, an offset.

## The locality rule

A call at a level costs at most a constant times the work set it is handed plus the elements it reads to refine it, plus a constant per call.
It never costs in the rows of the node it reads, and it allocates nothing sized by the node.

Consequences:
- No `self.ends(n).to_vec()`, `tag_columns(n)`, `vec![0; rows]` or `lanes_of(n, all rows)` inside a level, unless the work set is all of the node's rows.
- A level called once per position, per lane or per class inherits the rule at each call: a per-call cost in the node size becomes a product of the two.

## Contracts

| op | bound | notes |
|---|---|---|
| sort within segments | `O(n + D)` word operations | Already-sorted input should cost one pass per level, which is a constant-factor goal, not part of the bound. |
| sort limit, `k` per row | as sort, over the rows still in play | A run that starts at or past `k` in its segment leaves the work set as soon as a column forms it; only the kept positions are gathered. |
| group bounds | `O(n + C)`, `C` the elements compared between neighbours | One batched comparison of neighbours. |
| survey | `O(R log(n + m) + C)` per level, `C` the elements compared | Never in the larger side. A side of one row against `n` rows costs `O(log n)` per level. |
| find, `k` needles in `h` rows | sort of the needles, plus `O(k log h + C)`, plus a constant per call | The constant per call is a goal of a few allocations, not one per level per field. |
| gather | `O(rows out + elements out)` | Spans copy as ranges. |

The 2x-of-Rust bound in `rustbench` is the constant-factor target for each cell; this note is about the bounds those constants multiply.

## Allocation

Two rules, a start to be refined (December 3).

- Count: a call allocates `O(t + p)` times, `t` the number of nodes in the value's type and `p` the passes the op makes (a column, a list position, a window, a gallop round of find's needle sort).
  The count never grows with rows, classes, runs or tied positions.
  A bounded number of buffers per pass leaves the cost bound as it is, since passes are already in it; a buffer per class or per tied position does not.
- Bytes: peak bytes beyond the output are `O(work set)` at each level, and no buffer is sized by a node outside the work set (the locality rule, for memory).

`allocbench` measures both, per op and shape, at 2^12, 2^16 and 2^20 rows. Its first run (December 3, at the commit that adds it):
- Find with 1 or 64 needles, gather of 64 rows and `signs` of 64 pairs make counts that do not grow with the rows (1 to 172, growing with the type, and varying a little between sizes) and fixed bytes.
- Sort, group bounds and survey make counts that grow by a few per doubling of the rows: buffers grown by pushing, each regrowth a reallocation. Sizing them up front would make the counts constant.
- Sort of `List<List<Int>>` makes 322 to 810 allocations, the most of any op: about 25 per tied position (`sort_runs`), times the positions, plus regrowth.
- Peak bytes per row: sort 48 (`Int`) to 120 (`List<List<Int>>`); group bounds 25 to 82, 16 of them two index lists of neighbours that the comparison could read as ranges instead; survey of even sides about 100 to 155, most of it the reported runs.
- Since then group bounds compares neighbours without index lists: on December 5, 12 to 20 allocations and 9.0 bytes per row for every shape but `List<List<Int>>` (31 to 48, 12.9 to 21.5).

Open: whether `t` is the right allowance, or whether a call should allocate a fixed number of times by reusing buffers (index lists, labels, scratch) across levels and passes.

## Contiguous spans (a weaker rule)

A caller that holds a range of rows passes the range, and leaves copy it as one slice, not one position per row.

This is not a bound.
Gathering `X` rows costs `O(X)` either way, and writing `X` positions is also `O(X)`.
What it saves is a constant: a position written per row, read back, and each element read at its position, against one `memcpy` per range.

The kernel is a gather by runs, `Heap::gather_spans(srcs, tags, starts, lens)`: run `i` is `lens` rows of source `tags[i]` from row `starts[i]`.
`Lens::All(k)` holds one length for every run as a constant, so a gather of single rows (`Lens::All(1)`) costs what it did, and is the special case rather than a second kernel.

Ranges are passed where the code that makes the gather already holds them: a list's rows become one range of elements each, at every level, and `append`, `zip`, `chunk`, `gather_range` (corgi's `GatherRange`), `prefix` and fold's finished tail pass ranges.
Ranges that depend on the data (a sort's permutation, a filter's mask, a select's mask, the rows of a sum's lanes) are not looked for; finding them is a scan with a branch per row, and is decided by measurement, not by this rule.

Routes are not ranges.
A route holds a position per row, so a route over a slice costs its rows, which is within gather's bound.
A slice that shares its columns without a copy would need a start offset in the header; flat has none, and it is deferred.

What supports the rule: corgi #130 fused a range feeding a gather into one span copy, and ClickBench (1M rows) went to 0.898 of its time, with 76% of gathers taking their positions from a range.
What does not yet: in DDIR's arrangement gathers, long runs are common (on LDBC SF0.1, 65% of the rows `gather` moved were in runs of 16 or more), but passing the merge's runs as ranges measured 0.90 of corgi's indexed gather on those rows, and the gap in DDIR's `gather` (1.25 to 1.38 of corgi) has not been traced to per-row positions.

## Independent loads (a weaker rule)

Keep the memory system busy with independent requests: a probe whose address waits on the result of the probe before it should be avoided when other work could be in flight.

Like contiguous spans, this is not a bound, and it changes no operation count.
What it saves is latency: a chain of dependent probes into memory far larger than the caches pays a full miss per probe, one after another, while independent probes overlap their misses.

Find of leaves (integers, bytes and floats, by their order words) follows it.
Each row's needles are searched from the root of its haystack row, sixteen at a time, each halving a select rather than a branch; needles left over from short rows share a batch across rows, each lane with its own span.
Needles in sorted order search faster still, as neighbouring needles take nearly the same path and share cache lines, but find does not sort them.
A haystack row of at least 2^15 positions whose needles are already in order, with distinct needles for at least nine in ten of its positions, is merged instead (`merged`): the needles then read the haystack about once.
Elsewhere the measurements found the merge slower or no faster: each needle's gallop over the positions it skips is a chain of dependent probes, so it slows as needles thin out, while the searches slow only as the haystack outgrows the caches.
Evenly spaced needles flatter the merge; the tuning used random gaps.

What supports the rule (December 5, `findbench`, `surveybench`, and the plain Rust in `~/Projects/flat-gaps-2026-12-05/fixes/`):
- A galloping merge of sorted needles into a haystack of 2^26 integers took 290 to 480 ns per needle with 2^14 to 2^16 needles, the needles already sorted; batched searches from the root took 50 to 70.
- A binary search started where the last one ended, rather than from the root, was worse again (up to 1,560 ns), as no two searches share a path.
- Where the needles are dense (one per 64 haystack rows or more) the merge is close to sequential and wins, by up to 2.3x.

Survey follows it too, since December 5. Its merge galloped every class in sequence, in flat and in corgi alike, and showed the same cliff (about 550 ns per row of the small side at 2^14 rows against 2^26).
Now a class whose one side is at least 256 times the other (`SEARCH_RATIO`, a tuned constant, not a bound) is not merged: each distinct key of the small side is searched for in the large side's rows, the searches of every such class in one set of batches of sixteen, and the class's runs are read off in one pass.
Other classes use the galloping merge.
Since December 22, leaves are merged in blocks of decoded words, with one gallop per run only while runs average more than 8 rows, and are searched from a ratio of 64 (`blocks.rs`); `SEARCH_RATIO` still governs tags and list lengths.
Its code is compiled once per storage of each side rather than per pair, which took a clean release build of the library from 20.6 s to 11.2 s.
On sorted random words (2^20 a side) it takes 2.4 ns per row against 3.9; on classes of about 4 rows a side it takes about 1.4 times as long as before.
Both paths emit exclusive runs and tied groups into the same item stream.
This applies at every level that merges, including tag comparisons and element positions in lists, and so to find of non-leaf keys, which goes through survey.

`surveybench` (sorted integers, values below four times the large side), ns per row of the small side, flat before and after, corgi in parentheses:
- Large 2^26: small 2^10 173 -> 64 (146); 2^12 180 -> 62 (272); 2^14 574 -> 140 (562); 2^16 401 -> 117 (357); 2^18 129 -> 110 (107).
- Large 2^24: small 2^14 343 -> 90 (328); 2^10 114 -> 50 (109).
- Large 2^20: small 2^10 60 -> 28 (55).
- Sides within 256x take the merge, unchanged (within run-to-run noise).
The plain Rust prototype (`fixes/survey.rs`) reached 60 ns at 2^14 against 2^26; the 140 ns measurement includes path reads and the class tree used in that revision. The current descent refines an ordered stream of items.

## No branch on the data (a weaker rule)

A loop over rows makes no choice by the values it reads: a choice per row is a mask, a select (`std::hint::select_unpredictable`) or arithmetic on a comparison, not an `if`.
Branches that a predictor gets right regardless of the data are fine: loop bounds, a test once per call or per run, a fallback taken at most once.

Like the two rules above, this is not a bound, and it changes no operation count.
What it saves is the cost of a mispredicted branch, about as much as a cache miss, on data that is random where a branch would be taken half the time.

What supports the rule (December 5):
- A blend of integers by a mask compiled to a branch on each byte: Text lowercase ran at 3.3 ns per byte, and at 0.6 written with masks (34c0e59).
- Run detection for gather written with a branch per pick cost 25% to 50% on random picks; written to advance a counter by a comparison, 3% to 7% (`runs_of`).
- Find's searches take each halving as a select; the run of equal rows after one is a gallop, which branches, but takes one probe when a needle occurs at most once.
- Labels and the runs left in `by_words` are written without a branch, keeping a candidate run per position and advancing past it by a comparison.

- An audit of every loop over rows (December 5) found about twenty that chose by `if`, `.filter`, `retain` or `partition`; `branchbench` times the same values shuffled and grouped, so that any gap is a branch. Before and after, shuffled, ns per row: group bounds 3.1 -> 0.67, select of an `i64` and a byte column 2.6 -> 0.5, `cut` 2.7 -> 0.44, `split` 3.1 -> 0.57, `scatter` 12.7 -> 8.7 (grouped 6.5).
  The forms: a compress (`kernels::where_kept`, `kept`, `parted`: every candidate written, the count advanced by the comparison), a select, and a slot past the end written by the pairs that do not belong (group bounds on sums).
- One choice is better made by a compress than by a select: comparing pairs not yet marked. Reading every pair's spans and comparing marked ones as empty was 1.5 times slower than the branch where an earlier field had marked most pairs; listing the unmarked pairs first is faster than both (group bounds `(Int, Text, Text)` 3.6 -> 2.9, Text 7.4 -> 6.2).

Where a kernel still branches per row, it is a defect to fix when found, not a reason to special-case the data.
Still branching, by their nature or not yet done: sort's comparison sort for runs of up to 256 positions (every short row), survey's three-way merge per run, its emission of exclusive and tied items after a search, `copy_runs`' choice of copy per run, `gather_ints` on sources in different frames, and `ParseInt`.

## The recursion
## The recursion

Each op walks the value's type, one case per constructor, and hands a work set to the next level.

### Reading a node at a level's rows

Every op reads a node at rows that its caller names: tied positions, the rows of open classes, pairs, rows to gather.
The rows a level names are rarely the node's own rows; between them sits a chain of row maps, one per step down:

- a route maps a row to `positions[row]`;
- a sum's lane maps a row to `offsets[row]`;
- a list's position `p` maps a row to `start(row) + p`.

A level reads through the chain, at the rows it reads and at the storage each column has (its frame and width, a constant at width zero), and builds nothing sized by the node.
Resolving a route, widening a leaf to `i64`, or listing a node's rows to read a few of them is a violation unless the work set is the whole node.
The chain is `heap::Path`.

A row that does not exist (a miss, from a route or a gather past the end) reads as the default of the node's type: zero, the empty list, a sum's first lane at its default, and compares as that value.

A sum's offsets rise with its rows when each lane's rows appear in row order, each one more than the last of its lane.
Then the rows of one tag in a contiguous range of the sum's rows are a contiguous range of the lane's rows, and a level may pass the range rather than the map.
Whether a sum has this property is known when it is built, and is recorded then (`in_order` on the sum's header; gather's sums have it, and the other builders check it once); without it, the map is read at the rows probed.
Group bounds uses it to compare each lane's own neighbours; survey and sort do not yet.

### Sort

The work set is the tied runs: positions `lo..hi` whose rows are equal so far.
Each level sorts within each run by a key it reads at those positions, and returns the runs left tied.
Labels carry the run starts, and `index` carries the permutation.
Sort reads every row at least once, so enumerating the tied positions is within the bound; reading anything at untied positions, or sized by the node, is not.

| constructor | method | what goes down |
|---|---|---|
| leaf | radix or comparison sort of order words within each run | the runs left tied |
| unit, or a leaf with no column | nothing; every run stays tied | the same runs |
| product | fields in turn; adjacent narrow leaf fields pack into one word | the runs each field leaves |
| sum | tag, then each lane at the lane offsets of the positions in its runs | per lane, the runs of its tag, read through offsets of those positions only |
| list of bytes | 7-byte windows per pass over tied runs | runs whose rows go on past the window |
| list of other leaves | one pass per element position over tied runs; a tied block should first step over the span its rows share (corgi #166) | runs whose rows go on |
| list of anything else | rows that end first, then the elements at the next position, read through `start(row) + p` for the tied positions only | runs whose rows go on |
| list of one element per row | the elements, as the rows | the same runs |

Below the top, a level is handed the rows its tied positions name (`at`), and reads the node's ends, tags and offsets only there; at the top, where the work set is every row, it reads them whole.
A level called once per position under a list of non-leaves therefore costs in its positions, not in the node.

### Survey and find

The work set is the open classes: pairs of row ranges, one per side, equal on everything so far.
A class's rows are always a contiguous range of top-level rows on each side, because both inputs are sorted.
Each level merges each open class by a key it reads at the class's rows, galloping, so a class costs in the runs it splits into.
An unchanged class stays tied.
Refinement replaces a split class with exclusive runs and one tied item per common value, in order.
The final items yield equal ranges and the ordered runs that DDIR uses for merging.

The question each case must answer is how it reads its node at a class's rows without listing them.
The answer the design asks for is a path: a level reads its node at top-level row `j` through the row maps from the top down to it (a sum lane maps a row to its offset, a list position maps a row to `start(row) + p`), evaluated only where the merge probes.
A probe costs the depth of the path. A level reads known endpoints of tied groups in batches through the same path, then dispatches those groups by lane or list position.
Position lists (which survey once built for every open class) are allowed only for a work set that is already small (for example, after the class has been narrowed to its rows of one tag, if that is a fraction of the node), and the case must say why.

| constructor | method | addressing |
|---|---|---|
| leaf | galloping merge of order words | read through the path |
| unit, or a leaf with no column | decides nothing; classes stay open | none |
| product | fields in turn over the classes left open | the same path |
| sum | galloping merge of tags, then each lane over the classes of its tag | path extended by the offset map; when a sum's offsets of one tag rise with its rows, a class's lane rows are a range and need no map |
| list of leaves at one slice storage (integers in one frame, as their offsets, or floats) | galloping merge of each row's elements as one slice, element by element, a proper prefix first | the path to the list's row, then its span of elements |
| list of anything else | position by position: rows that end first (a prefix of the rest), then the elements at position `p` | path extended by `start(row) + p` |
| list of one element per row | the elements | the same path |

Find searches same-width native leaf columns directly in batches. Its general path sorts the needles within each list and surveys those needles against the corresponding haystack range.

### Group bounds

One batched equality test of each row with the row before it (`pairs_differ`), which recurses the same way with pairs of rows as its work set, marking the pairs that differ.
A product hands every pair to each field in turn, as a pair already marked costs a leaf one comparison of words, read without a branch.
Where a pair costs more than that, the level reads only the pairs not yet marked: lists of leaves compare a pair as two slices, sums compare each lane's pairs only where their neighbours share a tag and are not yet marked, and other lists go position by position over the pairs still equal.
So a pair is read up to its first difference and no further, which is `C`.
Until December 5, lists of leaves compared neighbouring slices whether or not a field before had marked them, and a sum's lanes compared all their neighbours: `(Int, Text)` with distinct integers cost in the text's length (n·L).

## Known violations (rustbench, 2^12 to 2^22 rows)

These are the cells whose ratio to Rust grows with `n`; each is a bound broken, not a constant.

The assessments of December 3 (one per module, in `WIP-comp-*/COMPLIANCE.md`, local worktrees not in this repository) confirmed these and found more; in flat all of them are fixed (1d669a2 survey and find, 1bf8536 sort, 705da09 `signs`, gather and routes).
The table below is what was measured before those fixes; corgi still has these violations.
Find with many needles on nested values is not a pass over the haystack; it slows past cache size, which is a constant factor.

| case | corgi | flat | the level |
|---|---|---|---|
| find, 1 needle, `List<List<Int>>` | 13-35x, flat in n | 70x to 30,000x | flat list of non-leaves (survey) |
| find, 1 needle, `Int \| Text` | 16-86x | 117x to 72,000x | flat sum (survey) |
| survey 1000:1, `List<List<Int>>` | 12-39x | 10-28x | list of non-leaves, both engines |
| survey 1000:1, `Int \| Text` | 8-14x | 15-20x | sum, both engines |
| find, 4096 needles, `List<List<Int>>` and `Int \| Text` | 1.6-4.9x | 0.6x to 8.7x, rising | the same levels |

Constant-factor gaps (sorted input, group bounds on products, gather of text, hash of integer pairs, fold bodies) are real but not bounds broken; they come after.

## Measured after the fixes

rustbench at 2^18 rows, December 3, at a69f7cf (merged into a local branch `rustbench`; corgi is master plus #166), one run with the machine's load average near 3, so cells under 1 ns per row move by about 20%.
Not measured again since: group bounds, sort through routes, gather by runs and find of integer leaves have all changed after a69f7cf, so the rows for those families describe code that is gone.
Ratios are medians over each family's cells; "over 2x" counts cells more than twice the Rust reference.
The before columns are the run in RUSTBENCH.md (a local file, not in this repository), taken before the fixes.

| family | cells | flat / Rust, before | after | flat over 2x, before | after | corgi / Rust, after | corgi over 2x, after | flat / corgi, after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sort | 63 | 1.17 | 1.22 | 20 | 19 | 1.19 | 16 | 0.89 |
| group bounds | 19 | 2.04 | 2.00 | 10 | 9 | 2.00 | 9 | 1.16 |
| survey | 34 | 1.35 | 1.29 | 9 | 7 | 1.22 | 5 | 1.05 |
| find | 38 | 1.23 | 1.59 | 15 | 19 | 3.48 | 23 | 0.58 |
| gather | 18 | 1.33 | 1.38 | 5 | 6 | 1.00 | 0 | 2.07 |
| hash | 19 | 1.00 | 1.00 | 3 | 3 | 1.11 | 3 | 1.00 |

The fixes removed the cells that grew with `n` (one-needle find at 2^22 went from 30,000x and 72,000x Rust to 6x and 19x); they did not move the medians, which are constant factors.
Find's cells over 2x are mostly one-needle find, a fixed cost per call (an open item); three find cells were added between the runs.
Group bounds is over 2x in half its cells for both engines, and flat's gather of text is about 2x corgi's; both are constant factors still open.
The whole-program corpus is at a geometric mean of 1.03 flat / corgi.

## Open items

- Sort reads a route through its positions, as survey, find and `signs` do, rather than copying it (since December 3, after the contrary review).
  Copying was first kept on the argument that the sorted rows are moved into place anyway; in flat they are not, since a gather of a non-leaf by the permutation makes a route again, so the copy read every element under the route (135 MB for 4096 routed rows of 4096 elements, against 0.43 MB now) and stayed attached to the input.
  A route that misses a row is still copied, since the copy holds the defaults the misses read as.
  Watch: every pass now goes through the route's positions to the base. On nested lists tied over many positions this measured up to about 1.5x slower than copying first, and other shapes where repeated indirection costs more may exist; none is known yet.
  Until December 5 the slowdown was a bound broken, not a constant: below the top, `sort_at` read every position of the route (and scanned them for misses) on each call, once per list position, so `List<(Int, Int)>` with routed elements cost n·L² (256 rows of 1,024: 110 ms against 3.4 plain). It now reads the positions only at the rows it is handed (4.7 ms against 2.8 plain, one run each), and `fields` looks for misses only when the sort emits rows, at the top.
- At the top level, `sort_list`, `sort_sum` and `packed` read the whole node once per field even when few rows are still tied; within `O(n + D)`, but against the locality rule's spirit, about 3-6% on 1M rows.
- Gather of integer sources in different frames (a constant among them) reads every row through a per-row match (`gather_ints`; before frame of reference, `ints_at`); `run_length_encode_scan` was about 11% slower than before 705da09 for this reason. Gathering each source at its storage and then filling the picks would recover it.
- Scatter (December 3, from Astra's primitives survey, `mini-00:~/Projects/WIP-primitives/PRIMITIVES.md`, not in this repository): for any type it is two existing steps, an aggregation by key (#103's group-by) and a gather that places each key's result; an indexed write into a column held by one owner is the same result for primitive leaves, writing each update in place instead of copying the column.
  The general form is `OrderOp::Scatter` (`kernels/order/scatter.rs`, corgi #103's `scatter_<op>`): each row's keys numbered by hash, every key checked against its group's first key, numbered by sort instead if two distinct keys share a hash, then each value field reduced into one slot per group in element order; expected `O(n)` work beyond the hash, and pairs in the order each key first occurs.
  The in-place write for primitive leaves is then judged as a performance optimization against it, by its callers: folds that keep a list as state and update a few positions per step (`jaro_winkler_direct`, the list-state folds in rustbench) and dense histograms.
- One-needle find costs a fixed 0.5 to 2.5 us per call, growing with the depth of the type, against 0.1 to 0.4 us for one Rust binary search.
  What the fixed cost is (December 5, `callbench`, ns per call in a warm arena, flat against corgi): the evaluator is cheap, 20 per run and about 10 per op (a program of eight adds on one row, 92 against corgi's 194).
  The cost is in the kernels' setup, mostly allocation: on one row, gather 63, group bounds 34, hash 43, survey 105, find 159, and sort as a program op 378 (corgi 404); allocbench counts 5 allocations for find of one integer needle and 40 for a sum of text, and 25 to 41 for survey.
  So the fixed cost per call is the allocation rule's open question: buffers kept across calls (labels, index, pairs, run lists, survey items) would bound how small a batch is still worth a call.
- Sorted input still costs 2x to 3x what Rust's run detection does. A profile of `Int, sorted input` (December 5) puts 30% in setting up labels and index (16 bytes a row), 37% in building `(word, row)` pairs (16 bytes a row), 10% in the order check and 7% in labelling.
  Three ways to skip the pairs when a run is in order were tried and dropped: each won on some keys (sorted `List<Int>` 17 to 12 ns a row) and lost on others (sorted lists sharing 48 elements 60 to 73-100, text 10 to 17), as a word can be expensive to read twice and a run can fail its check late.
  The lever left is the setup: `u32` labels and positions, and labels written by the first level rather than initialized.
- A tied pair under a list of non-leaves costs 4 to 5 times `List<Int>` per position, from the small vectors each `sort_runs` call builds.
