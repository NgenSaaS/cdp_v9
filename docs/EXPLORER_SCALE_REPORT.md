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
that has not been indexed is not, and the Explorer does not warn about it yet.

## Not measured

Writes under load with the extra columns and indexes; paging deep into a result (the keyset
condition has an `OR ... IS NULL` arm the planner may not like); filters on behaviour (event
counts); a clustered or replicated database; the platform's own API overhead on a release build
after indexing (the "after" run used a debug build).
