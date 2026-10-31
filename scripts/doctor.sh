#!/usr/bin/env bash
# Read-only environment report (Phase 1 / J01). Does not start, stop or modify anything.
set -uo pipefail
source "$HOME/citibike/env.sh" 2>/dev/null || true
sec() { echo; echo "== $*"; }

sec "host"
hostname; whoami; uname -srm; date -u +%Y-%m-%dT%H:%M:%SZ
if command -v sw_vers >/dev/null; then
  sw_vers | tr '\n' ' '; echo
  echo "cpu=$(sysctl -n machdep.cpu.brand_string) ncpu=$(sysctl -n hw.ncpu) mem_bytes=$(sysctl -n hw.memsize)"
  memory_pressure 2>/dev/null | tail -1
  df -h /System/Volumes/Data | tail -1
else
  nproc; free -b | head -2; df -h / | tail -1
fi
echo "logged_in_users: $(who | awk '{print $1}' | sort -u | tr '\n' ' ')"

sec "user-local tools"
colima version 2>&1 | head -1; limactl --version; docker --version; docker compose version
echo "DOCKER_HOST=$DOCKER_HOST"

sec "VM (colima profile citibike)"
colima list 2>&1
colima status -p citibike 2>&1 | tail -6
du -sh "$HOME/.colima" 2>/dev/null

sec "docker engine"
docker info --format 'server={{.ServerVersion}} os={{.OperatingSystem}} arch={{.Architecture}} cpus={{.NCPU}} mem_bytes={{.MemTotal}} storage={{.Driver}}'
docker system df

sec "VM disk"
colima ssh -p citibike -- df -h /var/lib/docker 2>/dev/null | tail -1

sec "images (pinned digests)"
docker image ls --digests --format '{{.Repository}}:{{.Tag}} {{.Digest}} {{.Size}}' | grep -E 'citibike|apache|postgres|python|eclipse|alpine' || true

sec "containers"
docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Ports}}'

sec "host listening ports of interest (127.0.0.1 forwards from VM)"
if command -v lsof >/dev/null; then lsof -nP -iTCP -sTCP:LISTEN 2>/dev/null | awk 'NR>1 && $3==ENVIRON["USER"] {print $1, $9}' | sort -u; fi

sec "egress to sources"
curl -s -o /dev/null -w 'gbfs_discovery http=%{http_code} t=%{time_total}s\n' --max-time 20 https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json
curl -s -o /dev/null -w 's3_listing http=%{http_code} t=%{time_total}s\n' --max-time 20 'https://s3.amazonaws.com/tripdata?list-type=2&prefix=JC-2025'
echo; echo "doctor: done"
