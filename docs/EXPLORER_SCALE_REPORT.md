# Explorer at 10 million profiles (E16-3, E23-7)

Measured on 2026-12-13 on the development sandbox: 2 shared vCPUs, local PostgreSQL 16 on the
same machine, the platform connecting as an ordinary (non-superuser) role so that row-level
security applies, as it does in production. Not a reference-hardware run: treat the absolute
numbers as a floor for what a small machine does, and the before/after as the finding.

## Data

10,000,000 profiles in one workspace, loaded with one `INSERT ... SELECT generate_series` per
million (about 6 s each): `city` (500 values), `country` (8), `lifecycle_stage` (3),
`lifetime_value` (0 to 4,999), `email_verified`, `email`. The table is 2.3 GB, the primary key
640 MB. This loads through SQL, not through the PostgreSQL sink's upsert path.

## Finding: expression indexes are not used under row-level security

The first run, with a b-tree index on `(workspace, (attributes->>'city'), profile_id)`, did not
use the index. PostgreSQL evaluates a query's own conditions after the row-security condition
unless every function in them is leakproof, and `->>` on `jsonb` is not. A filter that matches
nothing therefore read all 10M rows. With `jsonb_object_field_text` temporarily marked leakproof
the same query took 0.27 ms, which confirmed the cause. (Earlier 1M-row measurements in the plan
were taken without row-level security and so overstated what an index buys.)

The fix needs no change to the security policy: an attribute that needs to be fast gets a
`GENERATED ALWAYS AS (attributes->>'x') STORED` column and two indexes on it (ascending and
descending, so both sort directions are served). Comparisons on a plain column use leakproof
operators. `POST /v1/customers/indexes` (admin, audited) does this; filters and sorts pick the
column up by themselves. Adding the column rewrites the table, so it is an administrator's
decision, not something done on every attribute.

## Results (p50 / p95, milliseconds)

Unindexed, release build of the platform:

| Query | p50 | p95 |
|---|---|---|
| point read by id | 1.0 | 1.4 |
| country = NO, first 50 (12.5% match) | 1.5 | 4.6 |
| city = city7, first 50 (0.2% match) | 4.9 | 9.0 |
| lifecycle = active AND country = IN, first 50 | 25 | 184 |
| city = zzz (matches nothing), first 50 | 4,180 | 5,416 |
| no filter, sort lifetime_value desc, first 50 | 2,001 | 2,916 |
| country = NO, exact count | 736 | 764 |
| city = city7, exact count | 698 | 717 |

After indexing city, country, lifecycle_stage and lifetime_value through the endpoint (debug
build of the platform; the database does the work in these queries):

| Query | p50 | p95 |
|---|---|---|
| point read by id | 3.2 | 4.0 |
| country = NO, first 50 | 4.6 | 7.9 |
| city = city7, first 50 | 4.7 | 5.6 |
| lifecycle = active AND country = IN, first 50 | 4.8 | 6.1 |
| city = zzz (matches nothing), first 50 | 2.7 | 3.3 |
| no filter, sort lifetime_value desc, first 50 | 4.8 | 5.2 |
| country = NO, exact count | 730 | 876 |
| city = city7, exact count | 76 | 77 |

Each index took 15 to 25 s to build here and about 0.4 to 0.5 GB at 10M (two per attribute, plus
the stored column). Everything measured is under the 2 s target; a filter or sort on an attribute
that has not been indexed is not. The search response lists such attributes in `unindexed` once the table holds 100,000 profiles (the planner's estimate, all workspaces), and the Explorer shows them next to the result count.

## Write cost of indexed attributes

Measured on the same two-core, 8 GB machine, with a release build and 2M profiles in the table
(`benchmarks/profile_write_cost.py`, 1,000 sequential `PUT /v1/customers/{id}` per row below,
whole request including the API):

| Indexed attributes | Update p50 / p95 | Insert p50 / p95 |
|---|---|---|
| 0 | 3.5 / 4.0 ms | 3.4 / 3.9 ms |
| 2 (city, country) | 3.7 / 4.0 ms | 3.2 / 3.7 ms |
| 4 (+ lifecycle_stage, lifetime_value) | 4.1 / 4.5 ms | 3.3 / 3.9 ms |

One write at a time, the indexes are not noticeable; an update is about 0.6 ms slower with four.
Bulk loading is a different story: inserting 500,000 profiles with one SQL statement took 1.9 s
into a table with only a primary key and 20.6 s with the four attributes indexed (about 11
times), because every row now maintains eight more index entries and four stored columns. Plan
index builds before a big load, or accept the slower load. Not tested: many concurrent writers,
and the platform's own bulk path (the PostgreSQL sink's upsert), which is slower per row than
raw SQL either way.

## Deep paging

`benchmarks/deep_paging.py` walks the cursor in pages of 500 over 2M profiles (city, country and
lifetime_value indexed; release build; the same small machine) and times the page reached:

| Search | Page 1 | 50,000 rows deep | 500,000 deep | 1,000,000 deep |
|---|---|---|---|---|
| no filter, by id | 16 ms | 14 ms | 128 ms | 211 ms |
| no filter, by lifetime_value desc | 8 ms | 22 ms | 195 ms | 307 ms |
| country = NO, by id | 6 ms | 19 ms | 250k: 104 ms; 400k: 153 ms | n/a |
| country = NO, by lifetime_value | 9 ms | 85 ms | 250k: 529 ms; 400k: 708 ms | n/a |

Every measured page is under the 2 s target, but a page gets slower the deeper it is, because the
keyset condition has an `OR ... IS NULL` arm and the planner reads and discards rows on the way.
A filter combined with a sort on another attribute is the slowest case: about 1.8 ms per thousand
rows already passed, so it would reach 2 s at roughly 1M rows into a 12.5% filter. Nobody pages
that deep by hand; an export or a segment evaluation does not page this way. Not fixed: a
composite index (filter attribute, sort attribute) would flatten it and is the next step if a
customer pages that far.

## Not measured

Writes from many clients at once; filters on behaviour (event
counts); a clustered or replicated database; the platform's own API overhead on a release build
after indexing (the "after" run used a debug build).

## A second dataset: skewed, with gaps (E23-7)

The first dataset is uniform: 500 equally common cities, 8 countries, no missing values. To check
that the findings are not an artefact of it, the same measurements were repeated on a different
shape, 3,000,000 profiles in one workspace (loaded by one SQL statement, 66 s): `city` with a long
tail (50,000 values, the commonest holding 2.7% of the profiles), `country` with one
value holding 95%, `loyalty_tier` missing for 40% and `gold` for 1%, `lifetime_value` spread over
several orders of magnitude (exp of a uniform number, 1 to about 3,000), `acquisition_channel`
(20 values). Same machine, debug build of the platform, ordinary database role (row-level
security applies), limit 50, `benchmarks/explorer_skew.py`.

| Query | Before p50 / p95 | After indexing p50 / p95 |
|---|---|---|
| country=US limit 50 (95% match) | 4.4 / 12.2 | 5.1 / 14.2 |
| country=DE limit 50 (2% match) | 4.7 / 5.4 | 5.2 / 5.5 |
| city=city0 limit 50 (head of the tail) | 4.6 / 4.7 | 5.3 / 6.1 |
| city=city49000 limit 50 (rare) | 690.2 / 838.9 | 4.1 / 4.3 |
| tier=gold AND country=IN limit 50 | 223.9 / 238.7 | 6.2 / 8.9 |
| tier is missing limit 50 (40%) | 4.5 / 5.2 | 5.1 / 5.3 |
| ltv>2900 limit 50 (rare) | 7.7 / 9.5 | 7.4 / 8.8 |
| city=zzz limit 50 (nothing) | 669.7 / 681.2 | 2.9 / 3.5 |
| sort ltv desc limit 50 | 658.8 / 672.9 | 4.6 / 4.8 |
| sort tier (40% missing) limit 50 | 501.5 / 503.8 | 4.6 / 4.7 |

Indexing city, country, loyalty_tier and lifetime_value through `POST /v1/customers/indexes` took
33, 51, 71 and 44 s. Findings that carry over: an unindexed filter that matches few or no rows, an
unindexed sort, and a filter on two selective values (`gold` and `IN`) take 0.2 to 0.8 s at 3M
(so roughly 0.7 to 2.7 s at 10M), and after indexing every one of them is under 10 ms. Filters
that match a large share of the table, or a missing value, were fast before indexing too, because
the first 50 matching rows turn up almost at once. A sort on an attribute that is missing for 40%
of the profiles is served by the index like any other.

Counts, with the sampled estimate of E23-2 (estimate against the exact count):

| Filter | Estimate (before / after indexing) | Exact | Time of the estimate | Time of the exact count |
|---|---|---|---|---|
| country = US | 2,852,491 / 2,842,446 | 2,850,026 | 25 / 12 ms | about 270 ms |
| city = city0 | 85,232 / 81,228 | 81,500 | 57 / 15 ms | 160 to 250 ms |
| loyalty_tier = silver | 268,748 / 273,702 | 270,160 | 39 / 29 ms | about 250 ms |

The estimates were within 5% each time, including for the head of a long tail and for a share
of 95%, and were flagged as estimates. Before the sampled estimate the planner supplied 15,000 for
all three (half a percent of the table), which is what the first run of this benchmark showed.
Not covered here: the sample is taken by page, so a table physically ordered by the filtered
attribute would give a poorer estimate than this randomly ordered one.

## Prefix search (E16-8)

Substring and full-text search cannot use an index here: `ILIKE`, the `pg_trgm` operators and `@@` are none of them leakproof, so under row-level security the planner refuses an index for them, the same way it refused `attributes ->> 'x'`. Only equality and ordering operators (`=`, `<`, `>=`) are leakproof.

What indexing a text attribute now also adds: a lower-cased column in bytewise ("C") order, `lc_<attribute>`, and an index on it. `starts_with` on that attribute becomes a range on the column (`>= 'rome1' AND < 'rome2'`), so it is an index scan and stays case-insensitive.

Measured on 3,000,000 profiles (debug build, ordinary DB role, row-level security active, limit 25):

| Filter | Before indexing | After indexing |
|---|---|---|
| `city starts_with rome11` (25 matches) | 78 ms | 4 ms |
| `city starts_with ro` (many matches) | 6 ms | 4 ms |
| `city starts_with zzz` (no match) | 1,359 ms | 3 ms |
| `city contains zzz` (no match) | 1,337 ms | 1,154 ms |

`contains` (substring) is **not** helped and still scans: 1.2 s at 3M, so about 4 s at 10M. A search backend outside PostgreSQL (OpenSearch, the planned adapter) is the answer for substring search; it needs a decision on running one. The index step now runs `ANALYZE`: without statistics for the new column the planner picked a full scan even for the prefix filter (0.56 s).

### Text search at 10,000,000 profiles (E16-8, measured 2026-12-18)

Same machine and set-up as above (2 shared vCPUs, a debug build of the server, an ordinary
database role with row-level security active, limit 25), on a 10M-row table of 3.0 GB with `city`
(500 values) as the text attribute. Run with `benchmarks/explorer_scale.py`-style calls; the
index on `city` took 137 s to build.

| Filter on `city` | Before indexing p50 / p95 (ms) | After indexing p50 / p95 (ms) |
|---|---|---|
| `starts_with city77` (11 values match) | 18 / 149 | 69 / 78 |
| `starts_with city4` (many match) | 6 / 7 | 5 / 7 |
| `starts_with zzz` (no match) | 6,250 / 6,460 | 4 / 6 |
| `contains ty77` (many match) | 15 / 16 | 10 / 12 |
| `contains zzz` (no match) | 6,155 / 6,522 | 5,710 / 5,730 |

What this shows: prefix search at 10M is an index range scan and stays under 80 ms, including a
prefix that matches nothing (6.3 s before the index, 4 ms after). Substring search finds common
matches quickly because it stops after 25 rows, but a substring that is rare or matches nothing
reads the whole table: 5.7 s at 10M, above the 2 s target. That is the limit decision 6 accepts
(no search backend outside PostgreSQL), and it is why an administrator should steer users to prefix
search on large workspaces. Figures from a debug build on a shared machine; a release build on
reference hardware will be faster, but the scan is bound by reading 3 GB, so not by an order of
magnitude. Reference-hardware figures are part of the stage plan (`docs/plan/STAGE_TEST_PLAN.md`).

