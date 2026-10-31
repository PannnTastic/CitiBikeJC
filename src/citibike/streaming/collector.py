"""Phase 10: real GBFS polling collector -> durable outbox -> Kafka (JC station events).

  python -m citibike.streaming.collector --mode jc_smoke

Semantics (ULTRA_PLAN Phase 10 / SCOPE §3):
* Poll station_status at max(poll_seconds, feed ttl); bounded backoff on 429/5xx via http_get.
* Metadata (system_regions + station_information) refreshed every --metadata-refresh-s or when
  unknown station_ids appear; region is resolved by name each refresh (never hard-coded).
* Scope: station_status.station_id joined to JC-region station_information; unknown/no-region
  stations are counted and quarantined, never published as JC.
* poll_id is assigned once per observation and persisted with the payload in the outbox BEFORE
  publishing. event_id = sha256(poll_id|station_id): a retry re-sends the same id; a new poll gets new
  ids even if counts are identical (identical stock is still a valid observation).
* observed_at_utc = collector observation time (event time for windows); source last_updated /
  last_reported are kept separately for freshness. Missing optional fields stay null, never 0.
* Raw full-feed polls are archived (gzip JSONL, one file per UTC hour) to HDFS Bronze for audit.
* GBFS has no trip origin/destination: these events are station state, NOT trips.
"""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import json
import os
import signal
import time
from pathlib import Path

from confluent_kafka import Producer

from citibike.common import webhdfs
from citibike.common.config import load_config, namespace
from citibike.common.io_utils import FetchError, iso, utc_now
from citibike.ingest import gbfs
from citibike.ingest.gbfs_snapshot import allowlist_version

SCHEMA_VERSION = 1
STATUS_FIELDS = ["num_bikes_available", "num_ebikes_available", "num_docks_available", "num_bikes_disabled",
                 "num_docks_disabled", "is_installed", "is_renting", "is_returning", "last_reported"]
RUNNING = True


def log(msg: str) -> None:
    print(f"[{iso(utc_now())}] {msg}", flush=True)


def _stop(*_):
    global RUNNING
    RUNNING = False
    log("stop signal received; finishing current poll")


class Metadata:
    def __init__(self, cfg):
        self.cfg = cfg
        self.loaded_at = 0.0
        self.version = None
        self.in_scope = {}
        self.known_ids = set()
        self.region_id = None
        self.feeds = None

    def refresh(self):
        disc = gbfs.discover(self.cfg["gbfs"]["discovery_url"])
        self.feeds = disc["feeds"]
        regions = gbfs.fetch_json(self.feeds["system_regions"])
        info = gbfs.fetch_json(self.feeds["station_information"])
        reg = gbfs.resolve_region(regions["doc"], self.cfg["gbfs"]["target_region_name"])
        scoped = gbfs.scope_stations(info["doc"], reg["region_id"])
        self.region_id = reg["region_id"]
        self.in_scope = scoped["in_scope"]
        self.known_ids = {str(s["station_id"]) for s in info["doc"]["data"]["stations"]}
        self.no_region_ids = {str(s["station_id"]) for s in scoped["no_region"]}
        self.version = allowlist_version(self.region_id, list(self.in_scope), info["last_updated"])
        self.loaded_at = time.monotonic()
        log(f"metadata refreshed: region={reg['name']}({self.region_id}) jc_stations={len(self.in_scope)} "
            f"no_region={len(scoped['no_region'])} allowlist_version={self.version}")


def build_events(poll_id: str, observed_at: str, status_doc: dict, md: Metadata) -> tuple[list[dict], dict]:
    events, unknown, no_region, out_of_scope, rejected = [], 0, 0, 0, 0
    stations = status_doc["data"]["stations"]
    for s in stations:
        sid = str(s.get("station_id"))
        if sid not in md.in_scope:
            if sid not in md.known_ids:
                unknown += 1
            elif sid in md.no_region_ids:
                no_region += 1
            else:
                out_of_scope += 1
            continue
        meta = md.in_scope[sid]
        payload = {k: s.get(k) for k in STATUS_FIELDS}
        # GBFS 2.3 flags arrive as 1/0 (or true/false) from this provider; normalise to boolean,
        # anything else -> None (unknown), never a guessed value (BLK-006).
        for flag in ("is_installed", "is_renting", "is_returning"):
            v = payload[flag]
            payload[flag] = bool(v) if v in (0, 1, True, False) else None
        payload["vehicle_types_available"] = s.get("vehicle_types_available")
        ints_ok = all(payload[k] is None or (isinstance(payload[k], int) and payload[k] >= 0)
                      for k in ("num_bikes_available", "num_ebikes_available", "num_docks_available",
                                "num_bikes_disabled", "num_docks_disabled"))
        if not ints_ok:
            rejected += 1
        lr = s.get("last_reported")
        ev = {
            "schema_version": SCHEMA_VERSION,
            "poll_id": poll_id,
            "event_id": hashlib.sha256(f"{poll_id}|{sid}".encode()).hexdigest()[:32],
            "station_id": sid,
            "short_name": meta.get("short_name"),
            "station_name": meta.get("name"),
            "lat": meta.get("lat"), "lon": meta.get("lon"), "capacity": meta.get("capacity"),
            "region_id": md.region_id,
            "allowlist_version": md.version,
            "observed_at_utc": observed_at,
            "source_last_updated_utc": iso_epoch(status_doc.get("last_updated")),
            "source_last_reported_utc": iso_epoch(lr),
            "source_ttl": status_doc.get("ttl"),
            "valid_counts": ints_ok,
            **{k: payload[k] for k in STATUS_FIELDS if k != "last_reported"},
            "vehicle_types_available": json.dumps(payload["vehicle_types_available"]) if payload["vehicle_types_available"] is not None else None,
        }
        ev["payload_hash"] = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
        events.append(ev)
    stats = {"raw_total": len(stations), "scoped": len(events), "unknown_station_id": unknown,
             "no_region": no_region, "other_region": out_of_scope, "rejected_invalid_counts": rejected}
    return events, stats


def iso_epoch(v):
    if v is None:
        return None
    from datetime import datetime, timezone
    return iso(datetime.fromtimestamp(int(v), tz=timezone.utc))


class Outbox:
    """Directory of poll files; a poll is written atomically before publishing and moved to sent/ after ack."""

    def __init__(self, root: Path):
        self.pending = root / "pending"
        self.sent = root / "sent"
        self.pending.mkdir(parents=True, exist_ok=True)
        self.sent.mkdir(parents=True, exist_ok=True)

    def put(self, poll_id: str, record: dict) -> Path:
        p = self.pending / f"{poll_id}.json"
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(record))
        os.replace(tmp, p)
        return p

    def pending_files(self):
        return sorted(self.pending.glob("*.json"))

    def mark_sent(self, p: Path):
        os.replace(p, self.sent / p.name)


class RawHourlyArchive:
    """Append raw polls (base64 gzip of the original bytes + provenance) to a local hourly file;
    upload closed hours to HDFS bronze/gbfs/feed=station_status_raw/date=/hour=/."""

    def __init__(self, root: Path, ns):
        self.root = root
        self.ns = ns
        root.mkdir(parents=True, exist_ok=True)

    def append(self, observed_at: str, rec: dict):
        hour = observed_at[:13].replace("T", "_")
        with gzip.open(self.root / f"station_status_raw_{hour}.jsonl.gz", "at") as fh:
            fh.write(json.dumps(rec) + "\n")

    def flush_closed_hours(self, now_iso: str):
        current = now_iso[:13].replace("T", "_")
        for f in sorted(self.root.glob("station_status_raw_*.jsonl.gz")):
            hour = f.name[len("station_status_raw_"):-len(".jsonl.gz")]
            if hour >= current:
                continue
            date, hh = hour.split("_")
            dest = self.ns.hdfs("bronze/gbfs", "feed=station_status_raw", f"date={date}", f"hour={hh}", f.name)
            try:
                if webhdfs.status(dest) is None:
                    webhdfs.mkdirs(dest.rsplit("/", 1)[0])
                    webhdfs.upload(str(f), dest)
                f.rename(f.with_suffix(".uploaded"))
                log(f"raw hour archived to HDFS: {dest}")
            except Exception as e:  # keep local file; retry next hour
                log(f"WARN raw archive upload failed for {f.name}: {e}")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--state-dir", default=os.environ.get("COLLECTOR_STATE_DIR", "/var/lib/collector"))
    ap.add_argument("--metadata-refresh-s", type=int, default=1800)
    ap.add_argument("--max-polls", type=int, default=0, help="0 = run until stopped")
    args = ap.parse_args(argv)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    cfg = load_config()
    ns = namespace(cfg, args.mode)
    state = Path(args.state_dir) / args.mode
    outbox = Outbox(state / "outbox")
    raw = RawHourlyArchive(state / "raw_hourly", ns)
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "acks": "all",
                         "linger.ms": 50, "compression.type": "gzip", "client.id": f"gbfs-collector-{args.mode}"})
    md = Metadata(cfg)
    log(f"collector start mode={args.mode} topic={ns.kafka_topic} poll_seconds>={cfg['gbfs']['poll_seconds_initial']}")

    def publish(path: Path) -> int:
        rec = json.loads(path.read_text())
        errors = []

        def cb(err, _msg):
            if err is not None:
                errors.append(str(err))
        for ev in rec["events"]:
            producer.produce(ns.kafka_topic, key=ev["station_id"].encode(), value=json.dumps(ev).encode(), on_delivery=cb)
        remaining = producer.flush(30)
        if remaining or errors:
            raise RuntimeError(f"publish incomplete remaining={remaining} errors={errors[:3]}")
        outbox.mark_sent(path)
        return len(rec["events"])

    # resend anything left from a previous crash with the SAME poll/event ids
    for p in outbox.pending_files():
        n = publish(p)
        log(f"recovered pending outbox poll {p.stem}: re-published {n} events with original event_ids")

    polls, consecutive_fail = 0, 0
    while RUNNING:
        loop_t0 = time.monotonic()
        ttl = cfg["gbfs"]["poll_seconds_initial"]
        try:
            if md.version is None or time.monotonic() - md.loaded_at > args.metadata_refresh_s:
                md.refresh()
            st = gbfs.fetch_json(md.feeds["station_status"])
            observed_at = st["fetched_at_utc"]
            ttl = max(cfg["gbfs"]["poll_seconds_initial"], int(st["ttl"] or 0))
            poll_id = f"{observed_at.replace('-', '').replace(':', '').replace('.', '')}_{st['sha256'][:8]}"
            events, stats = build_events(poll_id, observed_at, st["doc"], md)
            if stats["unknown_station_id"] and time.monotonic() - md.loaded_at > 300:
                md.loaded_at = 0  # force metadata refresh next loop; unknown ids stay excluded this poll
            rec = {"poll_id": poll_id, "observed_at_utc": observed_at, "source_last_updated": st["last_updated"],
                   "source_ttl": st["ttl"], "payload_sha256": st["sha256"], "raw_bytes": st["bytes"],
                   "allowlist_version": md.version, "stats": stats, "events": events}
            path = outbox.put(poll_id, rec)             # durable BEFORE publish
            raw.append(observed_at, {"poll_id": poll_id, "observed_at_utc": observed_at, "sha256": st["sha256"],
                                     "url": st["url"], "bytes": st["bytes"],
                                     "payload_gzip_b64": base64.b64encode(gzip.compress(st["raw"])).decode()})
            n = publish(path)
            polls += 1
            consecutive_fail = 0
            log(f"poll {poll_id}: published={n} stats={stats} ttl={st['ttl']} last_updated={st['last_updated']}")
            raw.flush_closed_hours(observed_at)
        except (FetchError, RuntimeError, KeyError, ValueError) as e:
            consecutive_fail += 1
            backoff = min(600, ttl * 2 ** min(consecutive_fail, 4))
            log(f"ERROR poll failed ({consecutive_fail} consecutive): {type(e).__name__}: {e}; backoff {backoff}s; UI will show stale")
            _sleep(backoff)
            continue
        if args.max_polls and polls >= args.max_polls:
            break
        _sleep(max(0.0, ttl - (time.monotonic() - loop_t0)))
    producer.flush(30)
    log(f"collector stopped after {polls} polls")


def _sleep(seconds: float):
    end = time.monotonic() + seconds
    while RUNNING and time.monotonic() < end:
        time.sleep(min(1.0, end - time.monotonic()))


if __name__ == "__main__":
    main()
