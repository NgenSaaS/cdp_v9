# ADR-0014: Identity resolution is deterministic first, explainable, and undoable

## Status
Accepted by engineering — 2026-12-12 (E21-1). Extends ADR-0013. The founder's decision on probabilistic matching (E21-5, plan §13) is still open; nothing here depends on it.

## Context
Records for one person arrive from several sources under different ids. The platform has to decide which records are the same person, show why, and let a person undo a merge. Wrong merges (two people become one) are worse than missed ones: they expose one customer's data under another's profile.

## Decision
**1. Source records and unified profiles are different things.** A source record is what one source said about one id. A unified profile is a cluster of source records plus the winning attribute values. A workspace that does not use identity resolution keeps today's behaviour: one record is one profile. Resolution is switched on per workspace, so nothing existing changes.

**2. Deterministic matching on normalised keys.** Two records are linked only when they share an exact value of a trusted key after normalisation: email, phone (E.164), or an external id within the same source. Normalisation is code (`crates/control/src/normalise.rs`) with golden tests, not configuration. Names, cities and addresses never link records by themselves; an address key is a supporting signal only.

**3. Guards against false merges.**
- Placeholder values (`noreply@`, `test@test.com`, a phone of one repeated digit) never become keys.
- A key shared by more than `max_key_share` records (default 5) links nobody. It is recorded as an *oversized key* and shown for review, because a family mailbox or a shared office line would otherwise merge strangers.
- Conflicting strong evidence blocks a merge: two records with different `birth_date` values are not linked by a phone alone.

**4. Clusters are incremental and the profile id is stable.** A cluster is a union of source records. Adding one record looks up its keys in an index and touches only the clusters it matches. When clusters merge, the surviving profile id is that of the oldest member (ties by id); the others become aliases that still resolve, so ids already handed to other systems keep working.

**5. Every decision is recorded.** An append-only log stores each link and merge with the rule, the key (a hash, not the value) and the time. This is what the identity graph shows (E24-3) and what unmerge replays (E21-7). A merge can be undone because the clusters can be rebuilt from the records and the log without the undone link.

**6. Survivorship per attribute.** For each attribute of a unified profile the value comes from one record by a rule: most recent, or most trusted source (a ranking per workspace). The winning source is stored with the value, so a profile can answer where each attribute came from.

**7. Probabilistic matching is added later and never replaces the above.** Scored candidate pairs go to a review queue above a lower threshold and merge automatically only above a high one, with precision and recall reported on a labelled set (E21-5, E21-9). Until then nothing is merged by a score.

## Consequences
Positive: every merge has a stated reason that can be shown and checked; ids stay stable; PostgreSQL is enough for the pilot (ADR-0013).
Negative: lower recall on messy data, since a person with a changed email and no shared phone stays split until review exists. Cluster merges that join thousands of records need batching (E21-10 measures it).

## Revisit when
The labelled-set results show deterministic rules miss more than the client accepts; or oversized keys are common in real data, which would mean the guard threshold needs tuning per workspace.

## Alternatives considered
A graph database for identities (see ADR-0013). Probabilistic matching first (faster recall, but unexplainable merges and no way to show a client why). Merging on name plus city (cheap and wrong for common names).

## Update, 13 December 2026: scored matching built

Decision 2 of the founder's review: scored matches go to a review queue, and merge automatically only in a workspace that sets an auto threshold (off by default). Built as `crates/control/src/matching.rs` (scoring) and `matchqueue.rs` (blocking, queue, decisions, labels). Every merge is logged and can be unmerged; a rejection is stored as a separation so the pair is not proposed again. Evidence shown to reviewers carries field names, weights and verdicts, never personal values. A labelled-pair quality gate runs in CI. Known limits: hand-set weights, recall bounded by the six blocking schemes, 10M-identity scale not measured (see E21-10 in the plan).
