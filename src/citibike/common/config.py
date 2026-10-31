"""Load the active project configuration and resolve mode-isolated namespaces."""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("CITIBIKE_PROJECT_ROOT", Path(__file__).resolve().parents[3]))
CONFIG_PATH = PROJECT_ROOT / "configs" / "jc_pilot.json"
VALID_MODES = ("jc_smoke", "jc_full")


def load_config(path: Path = CONFIG_PATH) -> dict:
    with open(path, "rb") as fh:
        raw = fh.read()
    cfg = json.loads(raw)
    cfg["_config_sha256"] = hashlib.sha256(raw).hexdigest()
    cfg["_config_path"] = str(path)
    return cfg


@dataclass(frozen=True)
class Namespace:
    scope_id: str
    mode: str
    hdfs_root: str
    kafka_topic: str
    pg_schema: str

    def checkpoint(self, query: str, version: str = "v1") -> str:
        return f"{self.hdfs_root}/checkpoints/{query}/{version}"

    def hdfs(self, *parts: str) -> str:
        return "/".join([self.hdfs_root, *[p.strip("/") for p in parts]])


def namespace(cfg: dict, mode: str) -> Namespace:
    if mode not in VALID_MODES or mode not in cfg["modes"]:
        raise ValueError(f"unknown mode {mode!r}; expected one of {VALID_MODES}")
    ns = cfg["namespace"]
    fmt = {"scope_id": cfg["scope_id"], "mode": mode}
    return Namespace(
        scope_id=cfg["scope_id"],
        mode=mode,
        hdfs_root=ns["hdfs"].format(**fmt),
        kafka_topic=ns["kafka_topic"].format(**fmt),
        pg_schema=ns["postgres_schema"].format(**fmt),
    )


def mode_months(cfg: dict, mode: str) -> list[str]:
    return list(cfg["modes"][mode]["months"])
