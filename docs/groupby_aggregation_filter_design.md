# GroupBy Aggregation-Level Filter Conditions — Design

> Status: Draft / Proposal
> Scope: Add support for a *simple, per-aggregation filter condition* in `GroupBy` aggregations, working consistently across the batch (Spark) and streaming (Flink) engines and their serving-time merge.

## Table of Contents
1. [Background](#background)
2. [Goals and Non-Goals](#goals-and-non-goals)
3. [Benefits](#benefits)
4. [Design Overview](#design-overview)
5. [API Design](#api-design)
6. [Architecture and Data Flow](#architecture-and-data-flow)
7. [Implementation Changes](#implementation-changes)
8. [Batch + Streaming Consistency](#batch--streaming-consistency)
9. [Impacts](#impacts)
10. [Edge Cases and Risks](#edge-cases-and-risks)
11. [Rollout Plan](#rollout-plan)
12. [Alternatives Considered](#alternatives-considered)
13. [Appendix: Worked Example](#appendix-worked-example)

---

## Background

Chronon's `GroupBy` aggregates raw rows into ML features (e.g. `SUM`, `COUNT`, `APPROX_UNIQUE_COUNT`) over time windows. Each `Aggregation` today exposes exactly five attributes (`thrift/api.thrift:238-264`):

| Field | Purpose |
| --- | --- |
| `inputColumn` | column (from `source.query.selects`) to aggregate |
| `operation` | `SUM` / `COUNT` / `APPROX_UNIQUE_COUNT` / ... |
| `argMap` | extra args for parametrized ops (`k`, `percentiles`) |
| `windows` | one or more time windows |
| `buckets` | secondary group-by keys, producing a map-valued output |

There is **no `filter` / `where` / `condition` on `Aggregation` or `GroupBy`**. Filtering is only available at two places today:

- **Source-wide** via `Query.wheres` (`thrift/api.thrift:12`) — a SQL `WHERE` applied to the *whole* scan; every aggregation in the `GroupBy` is affected identically, and it can even drop rows (and therefore keys) that other aggregations still need.
- **Per-column** via `IF(...)` / `CASE WHEN` inside `Query.selects` — the current workaround.

### Current workaround and its limitation

To get a "filtered count" or "filtered unique count" today, users encode the predicate as a derived column in the **source** and then aggregate that derived column. From `_chronon_gcp_setup/sources/sign_up_pre_source.py`:

```python
selects={
    "requestId": "requestId",
    "deviceId": "deviceId",
    "phoneNumber": "phoneNumber",
    "intent": "intent",
    "createdAt": "createdAt",
    # filter encoded as derived columns:
    "smsPhoneNumber": "CASE WHEN intent = 'SMS' THEN phoneNumber ELSE NULL END",
    "intentIsSms":    "CASE WHEN intent = 'SMS' THEN 1 ELSE NULL END",
},
```

and in `_chronon_gcp_setup/group_bys/risk_signup_pre/tl_did.py`:

```python
aggregations=[
    Aggregation(input_column="smsPhoneNumber", operation=Operation.APPROX_UNIQUE_COUNT, windows=[Window(14, TimeUnit.DAYS)]),
    Aggregation(input_column="intentIsSms",    operation=Operation.COUNT,               windows=[Window(1,  TimeUnit.DAYS)]),
]
```

This works because Chronon aggregators already ignore `null` inputs (`DirectColumnAggregator.scala:50`). But it has real drawbacks:

- **Source pollution**: every filtered feature needs a bespoke derived column in the source, so the source `selects` grows with the number of feature/predicate combinations.
- **Leaky abstraction**: the filter intent lives in the *source*, far away from the `Aggregation` that needs it, hurting readability and reuse.
- **`null`-trick fragility**: encoding a filter as "null-out the value" is non-obvious and easy to get subtly wrong, and forces one derived column per `(predicate, inputColumn)` pair.
- **No semantics for "filter then aggregate this real column"**: e.g. "average `amount` where `status = 'paid'`" requires a `CASE WHEN status='paid' THEN amount END` column rather than expressing the filter next to the `AVERAGE`.

### Key prior finding driving this design

Both engines **share the same aggregation core**. Spark batch and Flink streaming both construct and drive `ai.chronon.aggregator.row.RowAggregator` / `ColumnAggregator`:

- Spark: `spark/.../GroupBy.scala:112-113`
- Flink: `online/.../TileCodec.scala:35-42` → `flink/.../window/FlinkRowAggregators.scala:79-137` (`rowAggregator.update(...)`)

Both engines also evaluate `Query.selects` / `wheres` through the **same Spark Catalyst engine** — Spark via `DataFrame.selectExpr`/`where` (`TableUtils.scala:709,711`), Flink via an embedded `local[*]` Catalyst session (`online/.../CatalystUtil.scala:37,179-180`). So any SQL expression valid in `selects` is evaluated identically in both paths.

The existing **`buckets`** feature already demonstrates "read a *second* column from each row and conditionally route the value" (`BucketedColumnAggregator.scala:34-35`). A filter is a strictly simpler version of the same idea — a yes/no gate instead of a map fan-out — so it can be implemented as one centralized change in the shared core, with the predicate itself materialized as a boolean column by the projection machinery both engines already run.

---

## Goals and Non-Goals

### Goals
- Allow a **single, simple filter condition per `Aggregation`**, applied *before* the value is folded into that aggregation's intermediate representation (IR).
- Work identically in **batch (Spark)** and **streaming (Flink)**, and merge correctly at **serving** time.
- Preserve **online/offline consistency** and **schema / semantic-hash** correctness.
- Keep the API ergonomic and self-documenting (filter expressed next to the aggregation), with explicit control over the output feature name.
- Be **backward compatible**: existing configs with no filter behave exactly as today, byte-for-byte.

### Non-Goals
- Arbitrary cross-row / cross-aggregation filters (e.g. "top N keys by volume"). Out of scope.
- Replacing `Query.wheres` (source-wide filtering) or `buckets` (map-valued sub-grouping). This is additive and composes with both.
- Derived-feature-style post-aggregation filtering (that is `derivations`, which run *after* aggregation and cannot change which rows feed an aggregate).
- Filters that reference **derived `selects` aliases** (see [Edge Cases](#edge-cases-and-risks)); v1 evaluates the predicate against source columns in the projection step.

---

## Benefits

- **Locality & readability**: the predicate lives on the `Aggregation`, not buried in source `selects`.
- **Reuse**: one natural source column (e.g. `phoneNumber`, `amount`) can be aggregated with many different filters without fabricating one derived column per combination.
- **Explicit naming**: `column_alias` gives the user direct control over the output feature name, so multiple filtered aggregations on the same column don't collide and don't depend on opaque hashes.
- **Single code path**: because the change centers on the shared aggregator + the shared Catalyst projection, batch + streaming + serving-merge are covered together, minimizing skew risk.
- **Smaller source schemas**: fewer derived columns scanned/serialized in the streaming projection and batch scan.

---

## Design Overview

A filter is a **scalar predicate attached to an aggregation** — not a new cross-product dimension. Today a single `Aggregation` expands into one `AggregationPart` per `(bucket × window)` (`Extensions.scala:284-306`). With a filter, the *same* `(bucket × window)` parts are produced, and each carries the (single) resolved filter and the optional alias.

```mermaid
flowchart LR
    A["Aggregation<br/>inputColumn, operation,<br/>windows[], buckets[]<br/>+ filter (sql str)<br/>+ column_alias (opt)"] -->|unpack| P["AggregationParts<br/>one per (bucket x window)<br/>each carries the same<br/>filter + column_alias"]
```

> **Why this matters for consistency.** Because the filter does **not** change the number or ordering of `AggregationPart`s, the IR array layout is identical to today. The Flink tile re-expansion (`TileCodec.expanderMappings`) and `UnpackedAggregations.from` iterate only over `bucket × window` and are therefore **unaffected** — they carry the scalar along without any ordering change. This removes what would otherwise be the largest correctness risk.

At runtime, the per-row update gains a gate inside the `ColumnAggregator`: if the part has a filter and the row's filter column is not `true`, the row is skipped **for that part only** (other aggregations in the same `GroupBy`, and the key itself, are unaffected).

```mermaid
flowchart TD
    Row["Input Row"] --> Loop["RowAggregator.update / updateWindowed<br/>loop over ColumnAggregators"]
    Loop --> CA["ColumnAggregator.update<br/>(Direct / Bucketed / Map)"]
    CA --> Null{"input value null?"}
    Null -->|yes| Skip["skip - IR unchanged"]
    Null -->|no| Filt{"filter column present<br/>AND value not TRUE?"}
    Filt -->|yes| Skip
    Filt -->|no| Upd["fold value into IR"]
```

The gate is placed in the `ColumnAggregator` (not the `RowAggregator` loop) so that **every** windowing path inherits it for free: `RowAggregator.update` (`:87-94`), `updateWindowed` (`:101-110`), and the Sawtooth/hops aggregators all dispatch through `columnAggregators(i).update(...)`.

### How the predicate is evaluated (engine contract)

The aggregator core lives in the `aggregator/` module and has **no Spark/Catalyst dependency** — it reads columns from an `api.Row` by integer index. Therefore the engine never parses SQL. Instead:

- The user writes `filter="intent = 'SMS'"` (a SQL boolean expression).
- The **compiler desugars** it into a hidden boolean column added to the source `selects` (deduplicated across aggregations). Both engines already project `selects` through Catalyst, so the boolean is computed identically in Spark (`selectExpr`) and Flink (`CatalystUtil`).
- The engine-facing `AggregationPart.filter` holds the **hidden column name**; `RowAggregator` resolves it to a column index (exactly as it resolves `bucket`), and the `ColumnAggregator` gates on that boolean.

This keeps predicate *evaluation* in the existing, well-tested projection step and predicate *enforcement* as a single boolean read in the aggregator hot path.

---

## API Design

### Python

```python
Aggregation(
    input_column="phoneNumber",
    operation=Operation.APPROX_UNIQUE_COUNT,
    windows=[Window(14, TimeUnit.DAYS)],
    filter="intent = 'SMS'",        # single boolean SQL expression
    column_alias="smsPhoneNumber",  # optional: overrides the output-name prefix
)
```

- **`filter`** — a single SQL boolean expression over the source query's columns. Use `AND` / `OR` / parentheses to express compound conditions (`status = 'failed' AND amount > 100`). `filter=None` ⇒ behaves exactly as today.
- **`column_alias`** — optional. When set, it replaces `input_column` as the output-name prefix (the value is still read from `input_column`). When unset, naming is unchanged. Required only to resolve a naming collision (enforced by compile-time validation, below).

> `filter` shadows the Python builtin only inside the `Aggregation(...)` call's keyword scope and is otherwise harmless; it is chosen for readability and parity with the SQL concept.

### Thrift

Add fields `6` and `7` (currently unused on both structs) — `thrift/api.thrift`:

```thrift
struct Aggregation {
    1: optional string inputColumn
    2: optional Operation operation
    3: optional map<string, string> argMap
    4: optional list<common.Window> windows
    5: optional list<string> buckets
    6: optional string filter        // NEW: single boolean SQL predicate (authoring); resolved to a hidden column name at compile time
    7: optional string columnAlias   // NEW: output-name prefix override
}

struct AggregationPart {
    1: optional string inputColumn
    2: optional Operation operation
    3: optional map<string, string> argMap
    4: optional common.Window window
    5: optional string bucket
    6: optional string filter        // NEW: resolved boolean column name (or null)
    7: optional string columnAlias   // NEW: output-name prefix override (or null)
}
```

### Scala builders

Extend `Builders.Aggregation` / `Builders.AggregationPart` (`api/.../Builders.scala:66-102`) with optional `filter` / `columnAlias` parameters, defaulting to `null` (no behavior change when unset).

### Output column naming

Naming is computed in **two** places that **must stay byte-identical**: Scala `Extensions.outputColumnName` (`:276-277`, the runtime/engine name) and the Python compiler's output-name generator (`get_output_col_names`, used in `column_hashing.py:189`, the schema/hash name). Both change to:

```
{column_alias ?? inputColumn}_{op}{window}{_by_bucket}
```

- The `filter` does **not** appear in the name (it appears in the *semantic hash*, see below). The user controls disambiguation via `column_alias`.
- A unit test must assert Scala and Python produce the same name for filtered + aliased aggregations.

**Collision validation.** With filters, multiple aggregations on the same `inputColumn`/`op`/`window` become common (e.g. the same column counted under two predicates). Compile-time validation (`validate_group_by`, `group_by.py:337-440`) must compute all resolved output names and error on duplicates, e.g.:

> Aggregations produce duplicate output column `phoneNumber_count_1d`. Set `column_alias` on one of them to disambiguate.

---

## Architecture and Data Flow

### Current end-to-end flow (unchanged shape)

```mermaid
flowchart TB
    subgraph Batch["Batch path - Spark"]
        BSrc["Source table"] --> BScan["TableUtils.scanDfBase<br/>selects + wheres SQL"]
        BScan --> BAgg["RowAggregator.update<br/>shared core"]
        BAgg --> BKV["GroupByUpload to KV store<br/>batch pre-aggregates"]
    end
    subgraph Stream["Streaming path - Flink"]
        STopic["Kafka / PubSub"] --> SDeser["Deserialize + CatalystUtil<br/>selects + wheres SQL"]
        SDeser --> SWin["Tumbling tile window"]
        SWin --> SAgg["RowAggregator.update<br/>shared core"]
        SAgg --> SKV["Tile IR to KV store<br/>streaming pre-aggregates"]
    end
    BKV --> Fetch["Fetcher / serving<br/>merge batch + streaming IRs"]
    SKV --> Fetch
    Fetch --> Out["Point-in-time feature vector"]
```

The two paths converge on the same `RowAggregator` (`aggregator/` module) and the same Catalyst projection. That is why a single filter implementation covers both.

### Where the filter is evaluated per engine

```mermaid
flowchart LR
    subgraph Proj["Projection - already SQL-capable in both engines"]
        direction TB
        PA["Spark: DataFrame.selectExpr<br/>TableUtils.scanDfBase:709"]
        PB["Flink: CatalystUtil.selectExpr<br/>CatalystUtil.scala:179"]
    end
    Proj --> Col["hidden boolean filter column present on Row"]
    Col --> Idx["RowAggregator resolves<br/>filter column -> index (like bucket)"]
    Idx --> Gate["Direct / Bucketed / Map ColumnAggregator<br/>skip row if boolean not TRUE"]
```

### Compile-time projection injection

```mermaid
flowchart TB
    U["Aggregation filter = intent = 'SMS'"] --> C["Compiler - Python"]
    C --> D["Collect distinct filter exprs<br/>across all aggregations in the GroupBy"]
    D --> E["Inject hidden boolean selects<br/>__f_HASH = (intent = 'SMS'), deduped"]
    E --> F["Rewrite AggregationPart.filter<br/>to hidden column name"]
    F --> X["Exclude hidden cols from output schema<br/>(keep in input schema for both engines)"]
    X --> G["Both engines project the column<br/>no new eval engine needed"]
    G --> H["Aggregator gates on the boolean column"]
```

---

## Implementation Changes

Ordered roughly by dependency. File references are to current code that would change.

### 1. Schema / API
- **Thrift**: add `Aggregation.filter` + `Aggregation.columnAlias` (fields 6, 7) and `AggregationPart.filter` + `AggregationPart.columnAlias` (fields 6, 7) — `thrift/api.thrift:238-273`. Regenerate Java/Scala/Python bindings.
- **Python API**: add `filter` and `column_alias` parameters to `Aggregation(...)` and thread into the thrift object — `python/src/ai/chronon/group_by.py:267-305` (note the positional `ttypes.Aggregation(...)` call at `:302`).
- **Scala builders**: add `filter` / `columnAlias` to `Builders.Aggregation` / `Builders.AggregationPart` — `api/.../Builders.scala:66-102`.

### 2. Expansion (carry the scalars through — no ordering change)
The filter and alias are scalars attached to each part; the part **count and order are unchanged**, so the only edits are to pass the two new values through the `Builders.AggregationPart` calls:
- `AggregationOps.unpack` — `Extensions.scala:284-306`.
- `AggregationOps.unWindowed` — `Extensions.scala:310-328`.
- `UnpackedAggregations.from` — `Extensions.scala:335-380`.
- `AggregationPartOps.outputColumnName` — `Extensions.scala:276-277` (use `columnAlias ?? inputColumn` for the prefix).
- **`TileCodec.expanderMappings` (`online/.../TileCodec.scala:101-124`) needs NO change** — it iterates `bucket × window` and never references the filter or alias. (This corrects an earlier draft of this design that treated the filter as a cross-product dimension.)

### 3. Aggregator core (per-row gate)
- **Index resolution**: in the `RowAggregator` constructor, resolve `spec.filter` → `filterIndex` exactly as `spec.bucket` → `bucketIndex` today — `RowAggregator.scala:36-68` (bucket resolution at `:47-53`). Assert the column exists and is `BooleanType` (mirroring the `StringType` assert at `:51`).
- **Construction / dispatch**: pass `filterIndex` through `ColumnAggregator.construct` (`ColumnAggregator.scala:209`, currently takes only `bucketIndex` at the `RowAggregator` call site `:55-60`) and into each concrete aggregator.
- **Gate `update` / `delete` in all three concrete `ColumnAggregator`s** (read `inputRow.get(filterIndex)`; if non-null and not `true`, return early — next to the existing `null`-input short-circuit):
  - `DirectColumnAggregator` — `DirectColumnAggregator.scala:48-59` (`update`), `:61-73` (`delete`).
  - `BucketedColumnAggregator` — `BucketedColumnAggregator.scala:30-62` (`update`), `:64-94` (`delete`).
  - `MapColumnAggregator` — `MapColumnAggregator.scala` (the third concrete subclass of `MapColumnAggregatorBase`; used for map-valued ops such as `HISTOGRAM`). **Must not be missed**, or filters silently no-op for those operations.
- **Merge unaffected**: `merge`/`bulkMerge` operate on already-gated IRs (`DirectColumnAggregator.scala:30-45`), so no change is needed.

### 4. Compiler (filter desugaring)
- Collect distinct `filter` expressions across a `GroupBy`'s aggregations; add each as a hidden boolean column to every source `Query.selects` (deduplicated by normalized predicate text). Rewrite each `AggregationPart.filter` to the hidden column name.
- **Keep hidden columns in the input schema** consumed by the aggregator in both engines (they must be in `selects` so Spark's `scanDfBase` and Flink's `CatalystUtil` project them), but **exclude them from the final feature/output schema**. Natural home: the Python compile step alongside `column_hashing.py`.
- **Validation**: confirm each predicate references only available source columns and is boolean-typed (attempt projection at compile time); run the [output-name collision check](#output-column-naming).

### 5. Semantic hashing
- A per-aggregation filter changes a column's meaning and must enter **that column's** semantic hash — at the per-aggregation loop in `column_hashing.py:184-192`, appended to the components for the filtered output column(s) only. Do **not** add it to `_get_base_group_by_semantic_fields` (`column_hashing.py:256`, where `filters:{query.wheres}` lives) — that is shared by every column and would rehash unrelated features when one filter changes.
- `column_alias` affects the output column **name** (the dict key in `output_columns`), so alias changes are naturally handled as a rename (old key drops, new key adds). The `filter` predicate affects the hash **value**, so a same-named/different-filter column is detected as a semantic change. Hash the normalized predicate **text** (stable across the hidden-column renaming).

### 6. Tests
- Aggregator unit tests: gated `update`/`delete` for all three `ColumnAggregator` variants; deletable vs non-deletable ops; filter × bucket × window combinations.
- `TileCodec` round-trip: compact tile IR ↔ windowed expansion with a filter present (verifying values, since layout is unchanged).
- **Spark vs Flink parity test** (reuse the existing parity harness) proving identical outputs for a filtered `GroupBy`.
- **Naming parity test**: Scala `outputColumnName` == Python `get_output_col_names` for filtered + aliased aggregations.
- Compiler tests: predicate injection, dedup, output-schema exclusion, collision detection, semantic hashing.

---

## Batch + Streaming Consistency

The serving layer combines **batch pre-aggregates** (`GroupByUpload`) with **streaming tile IRs**, relying on identical `AggregationPart` ordering and output naming across engines.

```mermaid
flowchart TB
    UP["unpack (Spark windowed)"] --> Batch2["Spark RowAggregator"]
    UW["unWindowed (Flink tile)"] --> Flink2["Flink tile RowAggregator"]
    EM["TileCodec.expanderMappings<br/>(bucket x window only)"] --> Serve2["Serving re-expansion of tiles"]
    Batch2 --> Merge["Serving merge<br/>positional IR + output name"]
    Flink2 --> Merge
    Serve2 --> Merge
```

Why it stays consistent:
- **IR layout is unchanged.** The filter is a scalar on each part, so `unpack` / `unWindowed` / `UnpackedAggregations.from` / `expanderMappings` produce the same number of slots in the same order as today. The serving merge — which is positional plus output-name based — is therefore unaffected by the filter dimension.
- **The predicate is computed by the same engine in both paths.** Spark gets the hidden boolean from `selectExpr` (`TableUtils.scala:709`); Flink gets it from the embedded Catalyst session (`CatalystUtil.scala:179-180`). Same SQL, same result.
- **The gate is engine-agnostic.** It reads a boolean off the same `api.Row` abstraction both engines feed into the shared `RowAggregator`.
- **Naming is the one place to guard.** Output names are generated independently in Scala (runtime) and Python (schema/hash); the naming-parity test is the guardrail against silent skew.

---

## Impacts

| Area | Impact |
| --- | --- |
| **Backward compatibility** | Fully compatible. New thrift fields are optional; `filter=None` reproduces today's behavior byte-for-byte. |
| **Online/offline consistency** | Preserved: filter routed through the shared aggregator + shared Catalyst projection, and added to the per-column semantic hash. |
| **Serving merge** | Unchanged mechanism and IR layout; the filter adds no new IR slots. |
| **Performance — batch** | Negligible: one extra boolean read + branch per gated part per row; a few extra projected boolean columns. |
| **Performance — streaming** | Negligible per-event cost. One hidden boolean column evaluated per distinct predicate per event; tile IR size is unchanged (no new IR slots). |
| **Storage / KV size** | Unchanged for a given set of output features (filter adds no slots; it changes which rows contribute). |
| **Schema evolution** | Changing/removing a `filter` changes the column's semantic hash (treated as a feature change). Changing `column_alias` is a rename. |
| **Existing `buckets` / `wheres`** | Untouched; the filter composes with both (`wheres` AND-ed at scan, `bucket` routing applied after the gate). |

---

## Edge Cases and Risks

1. **Naming duplication (Scala vs Python)** — the output-name logic exists in both `Extensions.outputColumnName` (`:276`) and the Python compiler (`get_output_col_names`). They must add the `column_alias` prefix identically or the compiled schema names won't match the engine-produced columns. Mitigation: shared rule (`alias ?? inputColumn`) + a naming-parity test.
2. **`COUNT` + nullable input** — the filter gate is applied *in addition to* the existing input-`null` skip (`DirectColumnAggregator.scala:50`). So a filtered `COUNT` counts rows where `(predicate is true AND inputColumn is not null)`. For a true "count rows where predicate holds" regardless of the input value, point `COUNT` at a guaranteed-non-null column (e.g. a primary key). `SUM`/`AVERAGE`/percentile are unaffected (they ignore nulls anyway). Document this precisely.
3. **Boolean typing / null semantics** — a `null` predicate result is treated as "does not pass" (row skipped), consistent with the existing null-input convention. Validation asserts the resolved filter column is `BooleanType` (`RowAggregator.scala:51` is the analogous `StringType` assert for buckets).
4. **Filter + bucket composition** — `BucketedColumnAggregator` / `MapColumnAggregator` apply the gate in addition to bucket routing and null checks (`BucketedColumnAggregator.scala:30-94`). Covered by tests.
5. **Streaming mutations (entities, before/after, reversal)** — `update` and `delete` each evaluate the row's own filter value, so a mutation whose `before` matched but `after` does not is handled correctly (the matching before-row is deleted; the non-matching after-row is gated out of `update`). For non-deletable ops, `delete` is already a no-op (`DirectColumnAggregator.scala:62`), so filtered behavior matches unfiltered. Test deletable vs non-deletable explicitly.
6. **Filter referencing a derived `selects` alias** — the hidden boolean column is computed in the same projection pass as `selects`, so the predicate may reference source columns/expressions but **not** sibling `selects` aliases (standard SQL projection scoping; mirrors how `selectExpr` evaluates all columns against the input table). v1 limitation; a later enhancement could add a second projection pass. Validation should produce a clear error if a predicate references an unavailable column.
7. **Compiler injection scope** — hidden filter columns must be deduplicated, excluded from the output schema, and retained in the input schema for *both* engines (a Flink-only or Spark-only omission would cause skew).
8. **Output-name collisions** — far more likely with filters; compile-time collision detection (with a `column_alias` hint) is required, not optional.

---

## Rollout Plan

We ship the proposed solution (SQL `filter` + compiler desugaring) **directly** — there is no intermediate user-facing "reference an existing boolean column" API. The aggregator still consumes a *resolved* boolean column name that the compiler injects (see [Design Overview](#how-the-predicate-is-evaluated-engine-contract)), so "reference a column" is only an internal seam exercised by unit tests, not a product surface to build and later deprecate.

**Milestone 1 — feature (single track).** Land together, gated by the guardrail tests below:
- Thrift fields + Scala builders + Python `filter` / `column_alias`.
- Expansion pass-through and `outputColumnName` (Scala + Python) with `column_alias`.
- Per-row gate in all three `ColumnAggregator`s.
- Compiler desugaring (hidden-column injection / dedup / output-schema exclusion), semantic hashing, and collision validation.

Recommended *build* order within the milestone — a natural dependency chain, not separate releases: **(1)** the engine gate, unit-tested by constructing `AggregationPart` with a filter column directly in Scala; **(2)** the compiler desugaring that emits that column. Required before merge: **Spark/Flink parity**, **Scala↔Python naming parity**, and the **compiler tests** (injection, dedup, output-schema exclusion, collision, hashing).

**Milestone 2 — docs & migration.** Update `docs/source/authoring_features/GroupBy.md`; provide a migration note for existing `CASE WHEN`-based features and guidance on choosing `column_alias`.

---

## Alternatives Considered

- **`filter` as a list of AND-ed predicates** — rejected in favor of a single SQL string. A string with `AND`/`OR`/parentheses is strictly more expressive, removes any ambiguity about whether multiple entries fan out or conjoin, and matches the singular `AggregationPart.filter`. For multiple *distinct* filtered columns, users add multiple `Aggregation` entries (the existing idiom for multiple ops/windows), disambiguated by `column_alias`.
- **Keep the `CASE WHEN` workaround** — zero code, but perpetuates source pollution, poor reuse, and fragile null-trick semantics (the motivation for this doc).
- **Filter only at the `Query` level (`wheres`)** — already exists, but is source-wide; cannot express different predicates for different aggregations in the same `GroupBy`, and can drop keys other aggregations need.
- **Model filters via `buckets`** — buckets produce a map keyed by a column's values, not a yes/no gate; semantically wrong for "filtered aggregation" and inflates output into maps.
- **Post-aggregation `derivations`** — operate after aggregation, so they cannot change *which rows* feed an aggregate (e.g. cannot produce a filtered `APPROX_UNIQUE_COUNT`).
- **Evaluate the predicate inside the aggregator with a mini SQL engine** — rejected; the `aggregator/` module has no Catalyst dependency by design. Both engines already evaluate SQL in the projection step, so injecting a hidden boolean column reuses existing, well-tested machinery and keeps the hot path to a single boolean read.
- **A user-facing "reference an existing boolean column" filter API** — deferred, not exposed. The engine *internally* consumes a resolved boolean column name (the compiler injects it), so a hand-referenced-column API would only skip the compiler step while adding a second authoring path to document and maintain. It remains available as an internal test seam and can be promoted to a public API later if a concrete need arises.
- **Hash-suffix naming for filtered columns** — rejected in favor of `column_alias`. A hash of the predicate would churn the physical feature name on every predicate edit; an explicit alias is stable and readable, while the predicate still drives the semantic hash for change detection.

---

## Appendix: Worked Example

Re-expressing `_chronon_gcp_setup/group_bys/risk_signup_pre/tl_did.py` with this feature.

### Source — before (today): derived filter columns

```python
selects={
    "requestId": "requestId",
    "deviceId": "deviceId",
    "phoneNumber": "phoneNumber",
    "intent": "intent",
    "createdAt": "createdAt",
    "smsPhoneNumber": "CASE WHEN intent = 'SMS' THEN phoneNumber ELSE NULL END",
    "intentIsSms":    "CASE WHEN intent = 'SMS' THEN 1 ELSE NULL END",
}
```

### Source — after: no derived columns

```python
selects={
    "requestId": "requestId",
    "deviceId": "deviceId",
    "phoneNumber": "phoneNumber",
    "intent": "intent",
    "createdAt": "createdAt",
}
```

### GroupBy — after

```python
v2 = GroupBy(
    version=2,
    sources=[main_source],
    keys=["deviceId"],
    aggregations=[
        Aggregation(
            input_column="phoneNumber",
            operation=Operation.APPROX_UNIQUE_COUNT,
            windows=[Window(14, TimeUnit.DAYS)],
            filter="intent = 'SMS'",
            column_alias="smsPhoneNumber",   # -> smsPhoneNumber_approx_unique_count_14d
        ),
        Aggregation(
            input_column="requestId",        # non-null key -> filtered COUNT == count of matching rows
            operation=Operation.COUNT,
            windows=[Window(1, TimeUnit.DAYS)],
            filter="intent = 'SMS'",
            column_alias="smsRequest",        # -> smsRequest_count_1d
        ),
    ],
    accuracy=Accuracy.TEMPORAL,
    online=True,
)
```

### Collision example — same column, two filters

```python
aggregations=[
    # Both would otherwise emit phoneNumber_count_1d -> collision; column_alias disambiguates.
    Aggregation(
        input_column="phoneNumber", operation=Operation.COUNT, windows=[Window(1, TimeUnit.DAYS)],
        filter="status = 'failed'",  column_alias="failedPhoneNumber",   # -> failedPhoneNumber_count_1d
    ),
    Aggregation(
        input_column="phoneNumber", operation=Operation.COUNT, windows=[Window(1, TimeUnit.DAYS)],
        filter="status = 'success'", column_alias="successPhoneNumber",  # -> successPhoneNumber_count_1d
    ),
]
```

The filter intent now lives next to each aggregation, the source stays clean, the same predicate is reused across input columns, and the output names are explicit and collision-free — all computed identically in Spark and Flink and merged correctly at serving.
