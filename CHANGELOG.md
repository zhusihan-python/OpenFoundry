# Changelog

All notable changes to **OpenFoundry** are documented in this file.

The format is based on [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html).

> **Conventions**
>
> - Each user-visible change must add an entry to the **`[Unreleased]`**
>   section in the same pull request that introduces it.
> - Entries are grouped by type: `Added`, `Changed`, `Deprecated`, `Removed`,
>   `Fixed`, `Security`.
> - Breaking changes are prefixed with **`BREAKING:`** and a short migration
>   note.
> - On release, the maintainers move the contents of `[Unreleased]` under a
>   new dated version heading and create a matching git tag (`vX.Y.Z`).
> - Pre-`1.0.0` releases follow SemVer with the caveat that minor versions
>   may contain breaking changes; these are always called out explicitly.

---

## [Unreleased]

### Added

- Data Connection virtual table queries read a declared column list for an explicitly empty table. When the source config entry that provides the table's (empty) rows array also carries `columns` — a non-empty array of objects, each with a non-blank `name` — the JSON `columns` and the Arrow schema answer those names verbatim and in their declared order, as nullable Utf8, with 0 rows. A missing or malformed declaration keeps the previous `selector`/`row_number` pair. A non-empty result still infers its columns from the returned rows; a table without readable inline rows still answers 501. A table whose config already carried such a `columns` array now answers those names instead of the fallback pair.
- Dataset branches download the files of a committed version from the **Compare** tab: a side lists what the version's transaction holds, each file with its own download under the signed-in user's access.
- `GET /api/v1/datasets/{id}/files` accepts an optional `transaction_id` and then lists the active files that one committed transaction of the branch holds, so a version that is no longer the head stays downloadable by the transaction that cut it. Without the parameter the listing does not change. A transaction that is not committed on that branch before its head is `404`, never the head listing; a malformed value is `400`.
- A Pipeline graph input pinned by `dataset_snapshot` can require the committed schema hash of that version with `expected_schema_hash`; a mismatch refuses the input before any row is read or published.
- PostgreSQL order CDC can publish versioned datasets from Debezium and resume after a committed publish.
- MySQL 8.4 InnoDB sources can publish primary-key-ordered batch snapshots for version-pinned pipeline inputs.
- Native PostgreSQL table snapshots publish primary-key-ordered NDJSON using verified TLS and source-scoped credentials.

- Data Connection can sync a bounded NDJSON object from S3 into a versioned dataset, with source-scoped AWS credentials and fixed-version pipeline readback.
- Dataset branches compare two pinned committed order versions on one page:
  field-level schema differences and `order_id` row differences with paged
  change details, exact long-integer keys, and pinned results that survive a
  newer head.
- Dataset output nodes support ordered column selection for NDJSON previews
  and publications. Empty results retain their declared columns.
- Pipeline LLM nodes can use the agent-runtime chat endpoint with a configured
  OpenAI-compatible model. Set `PIPELINE_LLM_PROTOCOL=agent-runtime`.
- DVS can publish a group of reserved manual build outputs in one transaction
  and replay the original receipts.
- Manual batched dataset builds can explicitly publish an `orders.v1` Parquet
  file using the staged output transaction.
- Paginate committed `orders.v1` Parquet files by dataset version, and use the
  same version binding in dataset history previews and pinned pipeline inputs.
- Default declared `orders.v1` pipeline snapshot outputs to Parquet in graph
  runs and canonical scheduled builds.
- Versioned dataset schemas return a content hash, can require an exact match
  and can cross-check the transaction that cut a version. Manual batched builds
  verify a pinned Parquet input's schema hash when they are created and again
  before scanning.
- A snapshot of one NDJSON file answers the versioned schema its keyed
  `outputs:commit` declared, read from the immutable receipt of its transaction.
- A snapshot of one CSV file answers the versioned schema its keyed
  `outputs:commit` declared, read from the immutable receipt of its transaction,
  as a snapshot of one NDJSON file does.
- A Pipeline graph input pinned by `dataset_snapshot` can carry the fields that
  `expected_schema_hash` covers with `expected_schema`. A refused schema then
  names at most eight differences from the committed schema of the pinned
  version, and a changed field order.

### Changed
- **BREAKING:** The Data Connection Iceberg `LoadTable` route answers a table only by its
  exact registered name. A source with a single registration used to answer any table
  name with that one table, handing out its registration id and `foundry-vended` query
  route under a name that was never registered. An unknown name is now the existing 404
  for every source; callers that loaded a single-table source under another name must
  request the registered name.
- **BREAKING:** Data Connection virtual table queries answer HTTP 501 with
  `{"error":"registration query has no readable inline data"}` for a registered table
  whose source config carries no readable inline rows (no rows key, a non-array or
  null rows value, or a selector the config does not list). They used to answer 200
  with made-up `selector`/`row_number` rows; callers that treated that 200 as data
  must handle the 501. No code in this repository calls these endpoints; the Iceberg
  `LoadTable` config still advertises the JSON one as `foundry-vended`.
- **BREAKING:** The bundled Iceberg catalog returns HTTP 503 for valid row appends
  because it cannot persist Parquet data. Before resuming audit or AI consumers,
  configure a durable OpenFoundry table writer as described in the
  [audit](docs/migration/audit-sink-iceberg.md) and [AI](docs/migration/ai-sink-iceberg.md) cutovers.

### Deprecated
- _(add entries here)_

### Removed
- _(add entries here)_

### Fixed
- Data Connection virtual table queries list the inferred columns of a non-empty result in ascending order, in the JSON `columns` and in the Arrow stream schema alike. The order used to follow Go map iteration, so the same rows could come back with a different field order on every read. The empty-table columns, the signature, the column types and the row data are unchanged.
- Data Connection's Iceberg `LoadTable` answers a missing table in an existing namespace with `NoSuchTableException`, as the Iceberg REST contract specifies; it answered `NoSuchNamespaceException`. A missing namespace keeps `NoSuchNamespaceException` on `GetNamespace`, `ListTables` and `LoadTable`.
- Data Connection virtual table queries no longer fabricate rows for an empty table. A registered table whose source config holds an explicitly empty rows array answers `rows: []` and `row_count: 0` on the JSON endpoint, and an Arrow IPC stream that decodes to 0 rows on the Arrow endpoint. Unregistered ids still answer 404.
- Agent-runtime records a purpose decision before chat and copilot inference. Pipeline Builder supplies its configured workload purpose and checks generated transforms against the current graph.
- Composed LLM previews account for downstream joins, filters, and ordering.
  A preview that needs more rows than the model preview budget fails before
  invoking that model. Row-preserving previews infer only the requested prefix.
- Manual and forced builds reject selected ontology targets before reserving
  dataset outputs. A mixed pipeline can still publish an independent dataset.
  Executing a resolved build uses its saved JobSpec even after the graph changes.
- Geospatial joins and positional unions execute in the declared input order.
  Short geospatial previews include matches outside the display sample.
- By-name Union reads its bounded inputs before serving a short preview.
- Published lightweight NDJSON datasets retain the logical type of whole-column casts after filtering or renaming, including empty results.
- Manual canonical dataset builds now publish through their own output reservation.
  After publication, retrying a build can reconcile its recorded output without
  creating another dataset version.
- Lightweight equality joins preserve 64-bit integer keys and leave rows with
  missing or null keys unmatched.
  Joins reject duplicate output column names. Join previews read inputs up to
  the build limits and show the first requested rows of the result. A join
  that exceeds the preview's output row limit returns an error.

### Security
- _(add entries here)_

---

## [0.2.0-foundry-pattern] - 2026-05-04

Cutover release for the **Foundry-pattern orchestration substrate**
(ADR-0037, supersedes ADR-0021). Apache Temporal and the Go workers
in `workers-go/` are gone; orchestration state now lives in Postgres
state machines + `libs/saga` + `libs/state-machine` + transactional
outbox + Debezium + Kafka, with pipeline runs materialised as
`SparkApplication` CRs and cron-driven dispatch owned by k8s
`CronJob`s. See
[`docs/architecture/foundry-pattern-orchestration.md`](docs/architecture/foundry-pattern-orchestration.md)
for the design and
[`docs/architecture/foundry-pattern-migration-closing-audit.md`](docs/architecture/foundry-pattern-migration-closing-audit.md)
for the close-out evidence (six green grep gates).

### Added
- ADR-0037 (Foundry-pattern orchestration) and ADR-0038 (event
  contract + idempotency).
- `libs/saga` (LIFO compensation runner with typed `saga.*.v1`
  events).
- `libs/state-machine` (`PgStore` with optimistic concurrency).
- `libs/idempotency` (`PgIdempotencyStore`, record-before-process
  invariant).
- `libs/outbox` (INSERT+DELETE same-TX pattern + Debezium
  `EventRouter` SMT).
- `services/workflow-automation-service` Postgres state machine +
  Kafka consumer + HTTP retries (Automate pattern, FASE 5).
- `services/automation-operations-service` saga substrate with
  `cleanup_workspace` (3-step) and `retention_sweep` (1-step) sagas
  plus a chaos test suite (FASE 6).
- `services/approvals-service` 5-state machine + dedicated
  `approvals-timeout-sweep` `CronJob` binary (FASE 7).
- `services/reindex-coordinator-service` Rust Kafka-driven
  coordinator replacing the Go `workers-go/reindex` worker (FASE 4).
- `schedules-tick` `CronJob` (Rust binary in `libs/event-scheduler`)
  driving cron dispatch from `schedules.definitions` rows.
- End-to-end smoke scenario
  [`smoke/scenarios/foundry-pattern-full-flow.json`](smoke/scenarios/foundry-pattern-full-flow.json),
  k6 latency bench at
  [`benchmarks/foundry-pattern/`](benchmarks/foundry-pattern/) and
  ChaosMesh SPOF-kill suite at
  [`infra/test-tools/chaos/foundry-pattern/`](infra/test-tools/chaos/foundry-pattern/)
  covering the four orchestration-plane SPOFs.
- Substantive [`CONTRIBUTING.md`](CONTRIBUTING.md) covering workflow,
  Conventional Commits, RFC process, PR checklist, review SLAs and
  service-creation guidelines.
- Substantive [`SECURITY.md`](SECURITY.md) with private reporting channels,
  triage SLAs, severity guidance, scope and safe-harbour terms.
- Domain-based [`.github/CODEOWNERS`](.github/CODEOWNERS) routing reviews
  across the 85+ services, shared libraries, protos, SDKs, infra and docs.
- This `CHANGELOG.md` with Keep a Changelog conventions.

### Changed
- **BREAKING:** Pipeline runs are now submitted as Spark Operator
  `SparkApplication` CRs by `pipeline-build-service`, replacing the
  Temporal `PipelineRun` workflow + `ExecutePipeline` activity pair.
  `restartPolicy.onFailureRetries` and `spec.timeToLiveSeconds` mirror
  the previous Temporal retry budget. Operators must install the
  Spark Operator chart (`infra/helm/operators/spark-operator/`).
- **BREAKING:** Cron / Time triggers are now dispatched by the
  `schedules-tick` Kubernetes `CronJob`, not by Temporal Schedules.
  `services/pipeline-schedule-service` continues to own the
  declarative `schedules.definitions` rows but no longer runs an
  in-process tick loop or a Temporal Schedules adapter.
- **BREAKING:** Replaced the Redis container image with **Valkey 8** (OSS,
  BSD-3-Clause fork hosted by the Linux Foundation) across the Compose stack.
  The Compose service is renamed `redis` → `valkey`, the volume `redis_data` →
  `valkey_data`, the image variable `OPENFOUNDRY_REDIS_IMAGE` →
  `OPENFOUNDRY_VALKEY_IMAGE` (default `valkey/valkey:8-alpine`), and the
  intra-cluster `REDIS_URL` now points to `redis://valkey:6379`. The Rust
  `redis-rs` client is unchanged; Valkey speaks the same wire protocol.
  Migration: `docker compose down` then `docker compose up -d` (the old
  `redis_data` volume is no longer referenced; recreate state if needed).

### Deprecated
- ADR-0021 (Temporal on Cassandra). Marked **Superseded by ADR-0037**;
  retained for historical context only.

### Removed
- **BREAKING:** `libs/temporal-client` Rust crate.
- **BREAKING:** `workers-go/` Go worker workspace (pipeline,
  workflow-automation, approvals, reindex). Run-time replacements
  ship as Rust services consuming Kafka events.
- **BREAKING:** `infra/helm/infra/temporal/` Helm chart and the
  Temporal frontend / history / matching / worker Deployments.
  `temporal-workers.yaml`, the Temporal devserver + UI services in
  `infra/compose/docker-compose.yml`, and the
  `temporal-history-kill.yaml` ChaosMesh schedule are also gone.
- **BREAKING:** Cassandra keyspaces `temporal_persistence` and
  `temporal_visibility`. New clusters never create them; brownfield
  clusters drop them via [`infra/runbooks/temporal.md`](infra/runbooks/temporal.md).
- `TEMPORAL_HOST_PORT`, `TEMPORAL_NAMESPACE`,
  `TEMPORAL_REQUIRE_REAL_CLIENT` and `TEMPORAL_TASK_QUEUE_*`
  environment variables are no longer injected by the
  `services.yaml` templates of `of-platform`, `of-data-engine` or
  `of-apps-ops`.
- `libs/testing/src/temporal.rs` and `libs/testing/src/go_workers.rs`
  testcontainer harnesses, plus the `.github/workflows/go-workers.yml`
  CI matrix.
- Qdrant se retira por restricción de licencia OSS; sustituto futuro: Vespa
  (Apache-2.0). Por ahora pgvector cubre el caso embebido. Se eliminan el
  servicio `qdrant` del compose, los volúmenes y variables
  `OPENFOUNDRY_QDRANT_*` / `QDRANT_URL`, las referencias en helm/terraform y
  el módulo vacío `libs/vector-store/src/qdrant.rs`.

### Fixed
- _(add entries here)_

### Security
- _(add entries here)_

---

<!--
Release template — copy under a new heading on every release:

## [X.Y.Z] - YYYY-MM-DD

### Added
### Changed
### Deprecated
### Removed
### Fixed
### Security

[X.Y.Z]: https://github.com/open-foundry/open-foundry/releases/tag/vX.Y.Z
-->

[Unreleased]: https://github.com/open-foundry/open-foundry/compare/v0.2.0-foundry-pattern...HEAD
[0.2.0-foundry-pattern]: https://github.com/open-foundry/open-foundry/releases/tag/v0.2.0-foundry-pattern
