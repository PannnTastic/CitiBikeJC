# Blockers

Append each actual blocker using templates/BLOCKER_TEMPLATE.md. Keep resolved entries and
link the evidence showing their resolution. Redact secrets from logs.

---

## BLK-001 — Cloudflare short-lived SSH certificate rejected by annarbor

First seen / last updated: 2026-10-31T10:24Z / 2026-10-31T10:26Z
Phase / run ID / owner: 1 / (interactive inspection) / agent
Severity: P2 | Status: RESOLVED
Requirement or gate affected: G1 (access to runtime host)

Symptom: `ssh annarbor.ai-vnv.net` (ProxyCommand cloudflared) → `Permission denied (publickey,password,keyboard-interactive)`.
Evidence: `~/.cloudflared/annarbor...-cf_key-cert.pub` had expired (valid 2026-10-12T20:26–20:30); after
`cloudflared access ssh-gen` a fresh cert (17:25–17:29 local) was offered and still rejected. Cert principal is
`alfanalfian622`, login user is `alfan` — server likely has no principal mapping. (Hypothesis, not verified server-side.)
Options: A) ask admin to map principal (touches shared server config — not done); B) use the user's existing
personal key `~/.ssh/id_ed25519`, already authorised for `alfan`.
Resolution: B. `ssh -o IdentityFile=~/.ssh/id_ed25519 -o CertificateFile=none annarbor.ai-vnv.net` → `CONNECTED annarbor alfan`.
Residual: scripts/sync_annarbor.sh hard-codes these options. Resolved at 2026-10-31T10:26Z.

## BLK-002 — annarbor is a shared macOS (arm64) host without Docker/Java; user has sudo

First seen: 2026-10-31T10:26Z | Phase 1 | Severity: P1 | Status: RESOLVED (ADR-002)
Symptom: plan assumes Linux container/VM + Docker Compose. Inspection (evidence/runs/20261031T104421Z_doctor):
macOS 27.0.1, Apple M4 10 cores, 24 GiB RAM, ~249 GiB free; `docker`/`java` not found; Docker.app present but
never set up (no privileged helper, no docker.sock); /opt/homebrew owned by another user; another user active at console.
Impact: no container runtime → G1/G3 blocked. Any sudo/system change would affect other lab users.
Options: A) Colima/Lima VM installed user-locally (no sudo); B) Docker Desktop (needs admin helper install = system
change); C) native tarballs on macOS (deviates from Compose, weaker reproducibility).
Decision: user chose A with budget 4 vCPU / 10 GiB / 40 GiB (2026-10-31). No sudo used at any point.
Validation: `docker run alpine` in VM → aarch64, 4 CPU, 9.9 GiB, 40 GiB /var/lib/docker; health 9/9 PASS
(evidence/runs/20261031T105051Z_health_jc_smoke). Resolved at 2026-10-31T10:51Z.

## BLK-003 — Official apache/hadoop images are amd64-only

First seen: 2026-10-31T10:38Z | Phase 1 | Severity: P2 | Status: RESOLVED (ADR-003)
Symptom: Docker Hub tags apache/hadoop 3.4.x/3.5.0 list only `amd64`. Running them would need QEMU emulation
(plan: do not default to amd64 emulation without measured reason).
Resolution: build `citibike/hadoop:3.4.3` from `eclipse-temurin:17-jre-noble` (arm64) + official
`hadoop-3.4.3-aarch64.tar.gz` (SHA-512 checked against Apache .sha512 in the Dockerfile; 3.4.2 aarch64 tarball does not exist).
Validation: build exit 0 (evidence/runs/20261031T104632Z_build_images); NameNode/DataNode healthy, HDFS write/read PASS.

## BLK-004 — Lima forwarded VM DNS port to `*:53` on the shared host

First seen: 2026-10-31T10:44Z | Phase 1 | Severity: P2 | Status: RESOLVED
Symptom: doctor showed `limactl *:53` (IPv6, all interfaces) on annarbor — VM dnsmasq auto-forwarded.
Impact: an unneeded listener reachable beyond loopback on a shared machine.
Resolution: user-local `~/.colima/_lima/_config/override.yaml`: ignore guest port 53; force all other forwards
to hostIP 127.0.0.1; VM restarted (empty at the time).
Validation: after restart only `limactl 127.0.0.1:<port>`; test container `-p 18999` bound `127.0.0.1:18999`,
request via LAN IP 192.168.8.4 refused (curl rc=7). Resolved at 2026-10-31T10:47Z.
