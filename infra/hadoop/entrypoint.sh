#!/usr/bin/env bash
# HDFS role entrypoint. Formats the NameNode ONLY when its metadata volume is new/empty.
# An existing volume is never reformatted (ULTRA_PLAN Phase 3: no destructive init on start).
set -euo pipefail
role="${1:?usage: hdfs-entrypoint.sh namenode|datanode}"

case "$role" in
  namenode)
    if [ ! -f /hadoop/dfs/name/current/VERSION ]; then
      echo "[entrypoint] no NameNode metadata at /hadoop/dfs/name -> first-start format"
      # -nonInteractive aborts instead of overwriting if a name dir already exists.
      hdfs namenode -format -nonInteractive -clusterId "${HDFS_CLUSTER_ID:-citibike-jc}"
    else
      echo "[entrypoint] existing NameNode metadata found; not formatting"
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  *)
    exec "$@"
    ;;
esac
