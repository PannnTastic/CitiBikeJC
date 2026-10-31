# Decisions

## ADR-001 — JC pipeline pilot (31 October 2026)
Status: ACCEPTED_SCOPE_REQUEST; implementation NOT_STARTED.
User requested shifting the plan to Jersey City to test the full pipeline first.
Active scope is Jersey City only, using JC-prefixed source archives 2025–Sep2026 and
shared GBFS filtered to JC District. Hoboken/other endpoints are audited separately.
Smoke Jan2025 first, then full 21 months; preserve all stack components and reporting.
Reference/train/validation/test intervals are explicit in configs/jc_pilot.json.
Existing PDF and PNG are preserved as original architecture/course references; active
scope addendum supersedes their NYC scope and old split for this pilot. No claim of
instructor approval, model performance, engineering success or submission completion.
Reason: lighter input and practical full integration before any later NYC expansion.
Consequences: research conclusions apply to the selected JC cohort, not all NYC; verify
minimum course volume on actual scoped data. Kafka/JVM resource costs remain.

Use templates/DECISION_TEMPLATE.md for subsequent decisions; preserve this history.

## ADR-002 — Runtime host: annarbor, user-local Colima VM, 4 vCPU / 10 GiB / 40 GiB

Date / owner / phase: 2026-10-31 / user decision, agent implementation / Phase 1
Status: IMPLEMENTED
Context: user asked to use lab server annarbor and to be careful because the account has sudo. annarbor is a shared
macOS arm64 Mac (Apple M4, 24 GiB) with other active users; no Docker/Java (BLK-002).
Options: Colima/Lima user-local VM; Docker Desktop (needs admin helper); native macOS tarballs.
Chosen: Colima v0.10.3 + Lima 2.2.1 + docker CLI 29.9.2 + compose v5.6.1 installed in `~/citibike/tools` and
`~/.docker/cli-plugins` (checksums verified), profile `citibike`, vz + virtiofs, only `~/citibike` mounted,
budget 4 vCPU / 10 GiB RAM / 40 GiB disk (user-approved). Explanation given to user: Docker on macOS always needs a
Linux VM; the VM also isolates the project from the shared host.
Rules: no sudo; no changes to /opt/homebrew, Docker Desktop, system settings, other users' processes; services bind
only to annarbor 127.0.0.1 (BLK-004); `docker compose down -v` never used routinely.
Consequence: single-host prototype — distribution of processes, not multi-host scalability or HA.
Rollback: `colima delete citibike` + remove `~/citibike/tools` (user-local only).

## ADR-003 — Pinned versions and custom HDFS image (arm64 native)

Date: 2026-10-31 / Phase 1 / Status: IMPLEMENTED
Chosen (all native arm64): Spark 3.5.9 (`apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`; same 3.5 line as the
plan's 3.5.7 documentation references), spark-sql-kafka-0-10_2.12 3.5.9 + kafka-clients 3.4.1 + commons-pool2 2.11.1
+ PostgreSQL JDBC 42.7.14 (SHA-1 verified), Hadoop 3.4.3 built from the official aarch64 tarball (BLK-003),
Kafka 4.2.2 KRaft (`apache/kafka:4.2.2`, single broker; 4.4.0 was 9 days old so not chosen), PostgreSQL 17.11,
Python 3.12.16-slim for collector/web. Spark 4.x was available but 3.5.9 keeps the documented API surface.
Python libs pinned in infra/*/requirements*.txt; resolved `pip freeze` is stored inside each image.
Image digests are recorded in configs/dependencies.lock.

## ADR-004 — Code layout: one code base, mode as runtime parameter

Date: 2026-10-31 / Phase 1 / Status: ACCEPTED
ULTRA_PLAN §05 sketches `src/citibike/jersey_city_only/<mode>/...`. Duplicating code per mode would let smoke and
full diverge silently. Code lives once in `src/citibike/{common,ingest,batch,features,models,streaming,serving,web}`;
`scope_id` and `mode` come from configs/jc_pilot.json + CLI and determine every namespace (HDFS root, Kafka topic,
checkpoint, PG schema, model/run IDs). Isolation requirement is unchanged; only the source tree differs from the sketch.

## ADR-005 — Infra split: shared heavy services, per-mode application stack

Date: 2026-10-31 / Phase 1 / Status: IMPLEMENTED (infra part)
`infra/compose.infra.yaml` (project `citibike-infra`): NameNode, DataNode, Kafka, PostgreSQL, Spark master/worker,
shared by both modes (SCOPE §4: same services, isolated namespaces). Application services (collector, streaming
driver, web) run per mode in a separate compose project on the external network `citibike-net`.
Only the web port is published (to annarbor loopback); HDFS/Spark/Kafka/PG admin ports are not published.
Memory caps: NN 768m, DN 768m, Kafka 900m, PG 512m, Spark master 640m, worker 3.7g (3g for executors),
spark-client driver 2g.
