"""Apply serving migrations for one mode and (re)grant the read-only web role.

  python -m citibike.serving.migrate --mode jc_smoke
Idempotent: tracks applied files in <schema>.schema_migrations; never drops data."""
from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path

import psycopg
from psycopg import sql

from citibike.common.config import load_config, namespace

MIG_DIR = Path(__file__).parent / "migrations"


def admin_dsn():
    return (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=citibike user=citibike_admin "
            f"password={os.environ['PG_ADMIN_PASSWORD']}")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True)
    args = ap.parse_args(argv)
    cfg = load_config()
    schema = namespace(cfg, args.mode).pg_schema
    with psycopg.connect(admin_dsn(), autocommit=False) as conn, conn.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {}.schema_migrations (name text PRIMARY KEY, sha256 text, applied_at timestamptz DEFAULT now())").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("SELECT name, sha256 FROM {}.schema_migrations").format(sql.Identifier(schema)))
        done = dict(cur.fetchall())
        for f in sorted(MIG_DIR.glob("*.sql")):
            text = f.read_text()
            sha = hashlib.sha256(text.encode()).hexdigest()
            if f.name in done:
                if done[f.name] != sha:
                    raise SystemExit(f"migration {f.name} changed after being applied; add a new migration instead")
                print(f"skip {f.name} (applied)")
                continue
            cur.execute(text.replace("{schema}", schema))
            cur.execute(sql.SQL("INSERT INTO {}.schema_migrations (name, sha256) VALUES (%s, %s)").format(sql.Identifier(schema)), (f.name, sha))
            print(f"applied {f.name}")
        # read-only web role (password from env, never logged)
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'citibike_web'")
        if cur.fetchone() is None:
            cur.execute(sql.SQL("CREATE ROLE citibike_web LOGIN PASSWORD {}").format(sql.Literal(os.environ["PG_WEB_PASSWORD"])))
        cur.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO citibike_web").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO citibike_web").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO citibike_web").format(sql.Identifier(schema)))
        conn.commit()
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s ORDER BY 1", (schema,))
        print(f"schema {schema}: tables={[r[0] for r in cur.fetchall()]}")


if __name__ == "__main__":
    main()
