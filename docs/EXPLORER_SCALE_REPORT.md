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
