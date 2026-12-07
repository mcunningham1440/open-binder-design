#!/bin/bash
# Run after all builds and jobs are quiescent. Preserve portable image exports.
set -euo pipefail
cd /opt/open-binder-design-models
mkdir -p images
# Preserve baseline images alongside the added suite, with their tags intact.
for entry in esmfold2:open-binder-design-esmfold2:pinned protenix:open-binder-design-protenix-v2:pinned; do
    name=${entry%%:*}; image=${entry#*:}
    identity=$(docker image inspect --format '{{.Id}}' "$image")
    if [ ! -f "images/$name.tar" ] || [ "$(cat "images/$name.image-id" 2>/dev/null || true)" != "$identity" ]; then
        docker save -o "images/$name.tmp" "$image"
        mv "images/$name.tmp" "images/$name.tar"
        printf '%s\n' "$identity" > "images/$name.image-id"
    fi
done
python3 - <<'PY'
import json,subprocess
from pathlib import Path
root=Path('/opt/open-binder-design-models')
images={'analysis':'open-binder-design-analysis:pinned'}
for p in (root/'suite').glob('*.json'):
 d=json.loads(p.read_text())
 if isinstance(d,dict) and d.get('build')=='passed':images[d['model']]=d['image_id']
for name,image in images.items():
 p=root/'images'/('suite-'+name+'.tar')
 image_id=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',image],text=True).strip()
 metadata=p.with_suffix('.image-id')
 if p.exists() and metadata.exists() and metadata.read_text().strip()==image_id:continue
 temp=p.with_suffix('.tmp')
 print('Exporting:',name,flush=True)
 subprocess.run(['docker','save','-o',str(temp),image],check=True,timeout=3600)
 temp.replace(p);metadata.write_text(image_id+'\n')
PY
# The runtime manifest is produced on the separate clean payload volume by
# infra/image/snapshot/runtime_assets.py. Builder contents are never its manifest scope.
sync
