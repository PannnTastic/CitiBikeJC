"""Phase 10: Spark Structured Streaming over JC station events from Kafka.

  spark-submit .../stream_job.py --mode jc_smoke

Three independent queries, each with its own persistent checkpoint under the mode root:
  raw_archive : every Kafka record (incl. malformed/late) -> HDFS bronze/gbfs_events (Parquet, date/hour)
  latest      : validate -> HDFS silver/gbfs/snapshots (batch-idempotent path) + PostgreSQL station_latest
                upsert guarded by (source_last_reported, observed_at) so an old event never replaces newer state
  windows     : event time = observed_at_utc; watermark 10 min; dedup event_id within watermark;
                sliding window 15 min / 5 min; append (final windows only) -> HDFS gold/windows + PG station_window
Retries of a poll re-send the same event_id and are de-duplicated; a new poll with identical stock is
a new observation. These are station-state snapshots, never trips."""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

import psycopg
from pyspark.sql import functions as F, types as T

from citibike.common.config import load_config, namespace
from citibike.common.spark_utils import get_spark

AGG_VERSION = "w1"
EVENT_SCHEMA = T.StructType([
    T.StructField("schema_version", T.IntegerType()), T.StructField("poll_id", T.StringType()),
    T.StructField("event_id", T.StringType()), T.StructField("station_id", T.StringType()),
    T.StructField("short_name", T.StringType()), T.StructField("station_name", T.StringType()),
    T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType()), T.StructField("capacity", T.IntegerType()),
    T.StructField("region_id", T.StringType()), T.StructField("allowlist_version", T.StringType()),
    T.StructField("observed_at_utc", T.StringType()), T.StructField("source_last_updated_utc", T.StringType()),
    T.StructField("source_last_reported_utc", T.StringType()), T.StructField("source_ttl", T.IntegerType()),
    T.StructField("valid_counts", T.BooleanType()),
    T.StructField("num_bikes_available", T.IntegerType()), T.StructField("num_ebikes_available", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()), T.StructField("num_bikes_disabled", T.IntegerType()),
    T.StructField("num_docks_disabled", T.IntegerType()), T.StructField("is_installed", T.BooleanType()),
    T.StructField("is_renting", T.BooleanType()), T.StructField("is_returning", T.BooleanType()),
    T.StructField("vehicle_types_available", T.StringType()), T.StructField("payload_hash", T.StringType()),
])
MIN_VALID_SOURCE_TS = "2020-01-01"


def pg_dsn():
    return (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=citibike user=citibike_admin "
            f"password={os.environ['PG_ADMIN_PASSWORD']}")


def parse(kdf):
    ts = lambda c: F.to_timestamp(F.regexp_replace(F.col(c), "Z$", ""), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
    p = (kdf.select(F.col("value").cast("string").alias("json"), "partition", "offset", F.col("timestamp").alias("kafka_ts"))
            .withColumn("e", F.from_json("json", EVENT_SCHEMA)).select("e.*", "json", "partition", "offset", "kafka_ts"))
    p = (p.withColumn("observed_at_ts", ts("observed_at_utc"))
          .withColumn("src_reported_ts", ts("source_last_reported_utc"))
          .withColumn("src_updated_ts", ts("source_last_updated_utc"))
          .withColumn("src_reported_valid", F.col("src_reported_ts") >= F.lit(MIN_VALID_SOURCE_TS).cast("timestamp"))
          .withColumn("quality_status",
                      F.when(F.col("event_id").isNull() | F.col("station_id").isNull() | F.col("observed_at_ts").isNull(), "malformed")
                       .when(~F.coalesce("valid_counts", F.lit(False)), "invalid_counts")
                       .when(~F.coalesce("src_reported_valid", F.lit(False)), "invalid_source_timestamp")
                       .when(F.col("src_reported_ts") > F.col("observed_at_ts") + F.expr("INTERVAL 5 MINUTES"), "source_clock_ahead")
                       .otherwise("ok")))
    return p


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--kafka-data-loss", choices=("fail", "continue"), default="fail",
                    help="Continue from retained Kafka offsets and log gaps when older offsets are unavailable.")
    ap.add_argument("--trigger-seconds", type=int, default=60)
    ap.add_argument("--freshness-seconds", type=int, default=None)
    # latest_batch collects the micro-batch on the driver (768m); 200k offsets after a multi-day outage was OOM-killed
    # (exit 137, 2026-11-24). 20k keeps a catch-up batch small; normal batches are a few hundred records.
    ap.add_argument("--max-offsets-per-trigger", type=int, default=20000)
    args = ap.parse_args(argv)
    cfg = load_config()
    ns = namespace(cfg, args.mode)
    g = cfg["gbfs"]
    fresh_s = args.freshness_seconds or g["freshness_seconds_initial"]
    spark = get_spark(f"citibike_stream_{args.mode}")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    schema = ns.pg_schema

    # crosswalk: GBFS station_id -> canonical historical id (static per start; reloaded on restart; documented)
    xw = (spark.read.parquet(ns.hdfs("silver/stations/crosswalk"))
               .filter("scope = 'jersey_city' AND gbfs_station_id IS NOT NULL")
               .select(F.col("gbfs_station_id").alias("station_id"), "canonical_station_id"))
    xw_map = {r["station_id"]: r["canonical_station_id"] for r in xw.collect()}
    xw_b = spark.sparkContext.broadcast(xw_map)

    if args.kafka_data_loss == "continue":
        print("Kafka recovery policy: continue from retained offsets; unavailable records are not replayed.", flush=True)
    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", ns.kafka_topic).option("startingOffsets", "earliest")
           .option("failOnDataLoss", args.kafka_data_loss == "fail")
           .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger).load())
    trig = f"{args.trigger_seconds} seconds"

    # ---- 1. raw archive (all records, audit) ----
    raw = (src.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                      "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
              .withColumn("date", F.date_format("kafka_ts", "yyyy-MM-dd")).withColumn("hour", F.date_format("kafka_ts", "HH")))
    q_raw = (raw.writeStream.format("parquet").option("path", ns.hdfs("bronze/gbfs_events"))
             .option("checkpointLocation", ns.checkpoint("raw_archive")).partitionBy("date", "hour")
             .trigger(processingTime="2 minutes").queryName(f"raw_archive_{args.mode}").start())

    # ---- 2. validated snapshots + latest state ----
    parsed = parse(src)

    def latest_batch(df, batch_id):
        rows = df.dropDuplicates(["event_id"]).collect()          # small: ~78 stations per poll
        n_all = df.count()
        snap_path = ns.hdfs("silver/gbfs/snapshots", f"batch_id={batch_id}")
        (df.dropDuplicates(["event_id"]).drop("json").withColumn("canonical_station_id",
            F.udf(lambda s: xw_b.value.get(s), T.StringType())("station_id"))
           .write.mode("overwrite").parquet(snap_path))              # idempotent on batch replay
        ok = [r for r in rows if r["quality_status"] in ("ok", "invalid_source_timestamp", "source_clock_ahead")
              and r["event_id"] and r["observed_at_ts"]]
        upserted = 0
        with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
            for r in ok:
                rep = r["src_reported_ts"] if r["src_reported_valid"] else None
                cur.execute(f"""
                  INSERT INTO {schema}.station_latest AS t (station_id, canonical_station_id, short_name, station_name, lat, lon, capacity,
                    num_bikes_available, num_ebikes_available, num_docks_available, num_bikes_disabled, num_docks_disabled,
                    is_installed, is_renting, is_returning, valid_counts, quality_status, source_last_reported_utc,
                    source_last_updated_utc, observed_at_utc, poll_id, event_id, allowlist_version, kafka_partition, kafka_offset, processed_at_utc)
                  VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())
                  ON CONFLICT (station_id) DO UPDATE SET
                    canonical_station_id=EXCLUDED.canonical_station_id, short_name=EXCLUDED.short_name, station_name=EXCLUDED.station_name,
                    lat=EXCLUDED.lat, lon=EXCLUDED.lon, capacity=EXCLUDED.capacity,
                    num_bikes_available=EXCLUDED.num_bikes_available, num_ebikes_available=EXCLUDED.num_ebikes_available,
                    num_docks_available=EXCLUDED.num_docks_available, num_bikes_disabled=EXCLUDED.num_bikes_disabled,
                    num_docks_disabled=EXCLUDED.num_docks_disabled, is_installed=EXCLUDED.is_installed, is_renting=EXCLUDED.is_renting,
                    is_returning=EXCLUDED.is_returning, valid_counts=EXCLUDED.valid_counts, quality_status=EXCLUDED.quality_status,
                    source_last_reported_utc=EXCLUDED.source_last_reported_utc, source_last_updated_utc=EXCLUDED.source_last_updated_utc,
                    observed_at_utc=EXCLUDED.observed_at_utc, poll_id=EXCLUDED.poll_id, event_id=EXCLUDED.event_id,
                    allowlist_version=EXCLUDED.allowlist_version, kafka_partition=EXCLUDED.kafka_partition,
                    kafka_offset=EXCLUDED.kafka_offset, processed_at_utc=now()
                  WHERE (COALESCE(EXCLUDED.source_last_reported_utc, 'epoch'::timestamptz), EXCLUDED.observed_at_utc)
                      > (COALESCE(t.source_last_reported_utc, 'epoch'::timestamptz), t.observed_at_utc)""",
                    (r["station_id"], xw_b.value.get(r["station_id"]), r["short_name"], r["station_name"], r["lat"], r["lon"], r["capacity"],
                     r["num_bikes_available"], r["num_ebikes_available"], r["num_docks_available"], r["num_bikes_disabled"],
                     r["num_docks_disabled"], r["is_installed"], r["is_renting"], r["is_returning"], r["valid_counts"], r["quality_status"],
                     _utc(rep), _utc(r["src_updated_ts"]), _utc(r["observed_at_ts"]), r["poll_id"], r["event_id"], r["allowlist_version"],
                     r["partition"], r["offset"]))
                upserted += cur.rowcount
            offs = [r["offset"] for r in rows] or [None]
            obs = [r["observed_at_ts"] for r in rows if r["observed_at_ts"]] or [None]
            cur.execute(f"""INSERT INTO {schema}.stream_batches (query_name, batch_id, n_rows, n_distinct_events, n_upserted,
                              min_offset, max_offset, min_observed_at_utc, max_observed_at_utc)
                            VALUES ('latest', %s, %s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (query_name, batch_id) DO UPDATE SET n_rows=EXCLUDED.n_rows, n_distinct_events=EXCLUDED.n_distinct_events,
                              n_upserted=EXCLUDED.n_upserted, processed_at_utc=now()""",
                        (batch_id, n_all, len(rows), upserted, min(o for o in offs if o is not None) if rows else None,
                         max(o for o in offs if o is not None) if rows else None,
                         _utc(min(o for o in obs if o is not None)) if rows else None, _utc(max(o for o in obs if o is not None)) if rows else None))
            conn.commit()
        print(f"[latest] batch={batch_id} rows={n_all} distinct_events={len(rows)} upserted={upserted}", flush=True)

    q_latest = (parsed.writeStream.foreachBatch(latest_batch).option("checkpointLocation", ns.checkpoint("latest"))
                .trigger(processingTime=trig).queryName(f"latest_{args.mode}").start())

    # ---- 3. event-time windows ----
    valid = parsed.filter(F.col("quality_status").isin("ok", "invalid_source_timestamp", "source_clock_ahead"))
    fresh = (F.col("quality_status") == "ok") & \
            ((F.col("observed_at_ts").cast("long") - F.col("src_reported_ts").cast("long")) <= fresh_s) & \
            F.coalesce(F.col("is_installed"), F.lit(False))
    expected = int(g["window_minutes"] * 60 / g["poll_seconds_initial"])
    win = (valid.withWatermark("observed_at_ts", f"{g['watermark_minutes']} minutes")
                .dropDuplicatesWithinWatermark(["event_id"])
                .groupBy(F.window("observed_at_ts", f"{g['window_minutes']} minutes", f"{g['slide_minutes']} minutes"), "station_id")
                .agg(F.count(F.lit(1)).alias("n_observations"),
                     F.sum(fresh.cast("int")).alias("n_fresh_valid"),
                     F.avg((F.col("num_bikes_available") == 0).cast("double")).alias("empty_obs_ratio"),
                     F.avg((F.col("num_docks_available") == 0).cast("double")).alias("full_obs_ratio"),
                     F.min("num_bikes_available").alias("min_bikes"), F.avg("num_bikes_available").alias("mean_bikes"),
                     F.min("num_docks_available").alias("min_docks"), F.max("observed_at_ts").alias("last_observed_at"))
                .select("station_id", F.col("window.start").alias("window_start_utc"), F.col("window.end").alias("window_end_utc"),
                        "n_observations", "n_fresh_valid", "empty_obs_ratio", "full_obs_ratio", "min_bikes", "mean_bikes",
                        "min_docks", "last_observed_at"))

    def window_batch(df, batch_id):
        df = df.withColumn("aggregate_version", F.lit(AGG_VERSION)).withColumn("expected_observations", F.lit(expected)) \
               .withColumn("complete", F.col("n_observations") >= F.lit(int(expected * 0.8)))
        df.write.mode("overwrite").parquet(ns.hdfs("gold/windows", f"batch_id={batch_id}"))
        rows = df.collect()
        with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
            for r in rows:
                cur.execute(f"""INSERT INTO {schema}.station_window (station_id, window_start_utc, window_end_utc, aggregate_version,
                        n_observations, n_fresh_valid, empty_obs_ratio, full_obs_ratio, min_bikes, mean_bikes, min_docks,
                        expected_observations, complete, last_observed_at_utc, batch_id, processed_at_utc)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())
                    ON CONFLICT (station_id, window_start_utc, window_end_utc, aggregate_version) DO UPDATE SET
                        n_observations=EXCLUDED.n_observations, n_fresh_valid=EXCLUDED.n_fresh_valid, empty_obs_ratio=EXCLUDED.empty_obs_ratio,
                        full_obs_ratio=EXCLUDED.full_obs_ratio, min_bikes=EXCLUDED.min_bikes, mean_bikes=EXCLUDED.mean_bikes,
                        min_docks=EXCLUDED.min_docks, expected_observations=EXCLUDED.expected_observations, complete=EXCLUDED.complete,
                        last_observed_at_utc=EXCLUDED.last_observed_at_utc, batch_id=EXCLUDED.batch_id, processed_at_utc=now()""",
                            (r["station_id"], _utc(r["window_start_utc"]), _utc(r["window_end_utc"]), AGG_VERSION, r["n_observations"],
                             r["n_fresh_valid"], r["empty_obs_ratio"], r["full_obs_ratio"], r["min_bikes"], r["mean_bikes"], r["min_docks"],
                             expected, r["complete"], _utc(r["last_observed_at"]), batch_id))
            cur.execute(f"""INSERT INTO {schema}.stream_batches (query_name, batch_id, n_rows) VALUES ('windows', %s, %s)
                            ON CONFLICT (query_name, batch_id) DO UPDATE SET n_rows=EXCLUDED.n_rows, processed_at_utc=now()""",
                        (batch_id, len(rows)))
            conn.commit()
        print(f"[windows] batch={batch_id} finalized_windows={len(rows)}", flush=True)

    q_win = (win.writeStream.outputMode("append").foreachBatch(window_batch)
             .option("checkpointLocation", ns.checkpoint("windows")).trigger(processingTime=trig)
             .queryName(f"windows_{args.mode}").start())

    print(json.dumps({"started": [q.name for q in (q_raw, q_latest, q_win)], "topic": ns.kafka_topic,
                      "checkpoints": [ns.checkpoint(n) for n in ("raw_archive", "latest", "windows")],
                      "xw_mapped_stations": len(xw_map), "freshness_seconds": fresh_s}), flush=True)
    spark.streams.awaitAnyTermination()   # keep the driver alive; any query failure exits non-zero


def _utc(ts):
    if ts is None:
        return None
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts


if __name__ == "__main__":
    main()
