#!/bin/bash
# Called by model_snapshot.py. Mount only its recorded, newly created model disk.
set -euo pipefail
: "${MODEL_VOLUME_ID:?launcher must supply its managed volume ID}"
MODEL_ROOT=/opt/open-binder-design-models
DEV=/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${MODEL_VOLUME_ID//-/}
for attempt in {1..60}; do [ -b "$DEV" ] && break; sleep 1; done
[ -b "$DEV" ]
if ! blkid "$DEV" >/dev/null; then
    [ "${FORMAT_MODEL_VOLUME:-0}" = 1 ] || { echo 'Unformatted disk; refusing to format outside prepare'; exit 1; }
    mkfs.ext4 -m 0 -L obd-model "$DEV"
fi
mkdir -p "$MODEL_ROOT"
if mountpoint -q "$MODEL_ROOT"; then
    [ "$(readlink -f "$DEV")" = "$(findmnt -n -o SOURCE "$MODEL_ROOT")" ] || { echo 'Another disk is mounted'; exit 1; }
else
    systemctl stop docker docker.socket
    mount "$DEV" "$MODEL_ROOT"
fi
# A restored snapshot can be placed on a larger EBS volume for additional tools.
resize2fs "$DEV"
# Snapshot-backed sequential reads otherwise repeatedly wait for cold EBS blocks.
blockdev --setra 16384 "$DEV"
mkdir -p "$MODEL_ROOT/docker" "$MODEL_ROOT/logs"
# Do not overwrite unrelated Docker daemon settings.
if ! python3 -c 'import json; assert json.load(open("/etc/docker/daemon.json")).get("data-root") == "/opt/open-binder-design-models/docker"' 2>/dev/null; then
    systemctl stop docker docker.socket
    python3 - <<'PY'
import json
from pathlib import Path
p=Path('/etc/docker/daemon.json')
d=json.loads(p.read_text()) if p.exists() else {}
d['data-root']='/opt/open-binder-design-models/docker'
p.write_text(json.dumps(d)+'\n')
PY
fi
systemctl start docker
