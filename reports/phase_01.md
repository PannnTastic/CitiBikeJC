# Phase 01 report — Environment preflight and resource budget

Status: PASS
Run IDs: 20261031T104421Z_doctor, 20261031T104632Z_build_images, 20261031T104948Z_infra_up,
20261031T105038Z_hdfs_init_jc_smoke, 20261031T105051Z_health_jc_smoke
Started/finished at: 2026-10-31T10:24Z / 2026-10-31T10:51Z
Owner: agent
Requirement IDs: J01 (partial: infra services), R09/R10 groundwork

## Objective and input
Runtime chosen by user: annarbor (shared lab Mac), careful use because the account has sudo.

## Process and actual commands
1. Read-only inspection over SSH (BLK-001 for access). Host facts (doctor run): macOS 27.0.1, Apple M4, 10 cores
   (4P+6E), 25,769,803,776 B RAM, 63% memory free, 249 GiB free disk, other user logged in; no Docker/Java;
   egress to GBFS (HTTP 200, 0.73 s) and S3 listing (HTTP 200, 0.58 s).
2. User-local tools without sudo (ADR-002): Colima v0.10.3, Lima 2.2.1, docker 29.9.2 (sha256 ea8a2ce5…),
   compose v5.6.1 — Colima/Lima/compose checksums verified against published sums.
3. `colima start citibike --cpu 4 --memory 10 --disk 40 --vm-type vz --arch aarch64 --mount ~/citibike:w`.
   Engine: Docker 29.5.2 on Ubuntu 24.04.4, aarch64, 4 CPU, 10,405,429,248 B RAM, 40 GiB disk.
4. Port exposure fixed (BLK-004): only annarbor 127.0.0.1 forwards; LAN access refused.
5. Image build (ADR-003, BLK-003): `make build` exit 0, 117 s. Jars SHA-1 OK; Hadoop tarball SHA-512 checked.
6. `make infra-up` exit 0, 38 s: namenode, datanode, kafka, postgres, spark-master, spark-worker healthy.
7. `make hdfs-init MODE=jc_smoke` exit 0: /citibike/jersey_city_only/jc_smoke/{bronze,silver,gold,models,checkpoints,quarantine,manifests}.
8. `make health MODE=jc_smoke` exit 0: 9/9 PASS (NameNode active, safemode OFF, 1 live DataNode, HDFS put/cat/rm,
   Kafka API, topic list, PostgreSQL 17.11 query, Spark master ALIVE 1 worker 4 cores 3072 MB, Spark job on
   executor wrote+read Parquet on HDFS and loaded KafkaSourceProvider).

## Outputs
infra/compose.infra.yaml, infra/{hadoop,spark,python}/, scripts/{doctor,health,hdfs_init,run_logged,sync_annarbor}.sh,
scripts/container/{spark-submit.sh,spark_smoke_job.py}, Makefile, .env.example, .gitignore,
infra/.env on annarbor only (mode 600, random passwords, never printed or copied back).

## Resource budget (declared; measured usage recorded per run)
| Item | Budget |
|---|---|
| VM | 4 vCPU, 10 GiB RAM, 40 GiB disk (sparse; 1.1 GiB used on host after setup) |
| Container caps | NN 768m, DN 768m, Kafka 900m (heap 512m), PG 512m, Spark master 640m, worker 3.7g (executors 3g), driver 2g |
| HDFS | replication 1 (one DataNode), 2 GiB reserved |
| Kafka | 1 broker, 1 partition/topic, retention 72 h |
| Training | 1 job at a time |
| NMF matrix | set in Phase 7 from measured E×168 dimension |
Disk estimate given to user: total ≈15–25 GB incl. images; dominant non-data items are images (~4–6 GB) and raw GBFS
archive (~1.55 GB/day raw, ~0.11 GB/day gzip at 60 s polling — measured single-feed size).

## Validation and acceptance gate
Environment checks have actual results; resources/ports satisfiable; no secret in repo; versions pinned (no `latest`).
G1: PASS. Image digests to be written to configs/dependencies.lock (done after pilot, same session).

## Obstacles
BLK-001..004, all RESOLVED with evidence.

## Next action
Phase 2 source pilot (`make pilot`).
