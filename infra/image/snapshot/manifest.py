"""Verify pinned CPU-prepared assets and provenance, independently of GPU readiness."""
import hashlib
import json
from pathlib import Path
import subprocess

root = Path('/opt/open-binder-design-models')
pins = json.loads((root / 'build/pins.json').read_text())
rows = []


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def check(relative, expected, size):
    path = root / relative
    assert path.stat().st_size == size, f'Wrong size: {relative}'
    digest = sha256(path)
    assert digest == expected, f'Wrong digest: {relative}'
    rows.append(f'{digest}  {relative}')


for repo, pin in pins['esmfold2'].items():
    reference = root / f"weights/esmfold2/hub/models--{repo.replace('/', '--')}/refs/main"
    assert reference.read_text().strip() == pin['snapshot_commit']
    rows.append(f'{sha256(reference)}  {reference.relative_to(root)}')
    for filename, item in pin['files'].items():
        relative = f"weights/esmfold2/hub/models--{repo.replace('/', '--')}/snapshots/{pin['snapshot_commit']}/{filename}"
        check(relative, item['sha256'], item['size_bytes'])

protenix = pins['protenix_v2']
checkpoint = root / 'weights/protenix' / protenix['checkpoint']['file']
if checkpoint.exists():
    item = protenix['checkpoint']
    check('weights/protenix/' + item['file'], item['sha256'], item['bytes'])
    for filename, item in protenix['data_caches'].items():
        check('weights/protenix/' + filename, item['sha256'], item['bytes'])

revision = subprocess.check_output(['git','-C',str(root/'upstream'),'rev-parse','HEAD'], text=True).strip()
assert revision == pins['upstream']['commit']
subprocess.run(['git','-C',str(root/'upstream'),'diff','--exit-code','HEAD'], check=True, capture_output=True)
names=['open-binder-design-esmfold2:pinned']
if checkpoint.exists():
    names.append('open-binder-design-protenix-v2:pinned')
images = json.loads(subprocess.check_output(['docker','image','inspect',*names], text=True))
assert all(i['Config']['Labels']['open-binder-design.upstream'] == revision for i in images)
# Runtime payload hashes are produced on the clean snapshot volume. This builder
# record covers only pinned inputs and provenance, never mutable results/caches.
rows.append(f"{sha256(root/'build/pins.json')}  build/pins.json")
manifest = {'scope':'cpu_preparation', 'upstream':revision,
    'esmfold2_files_verified':sum(len(pin['files']) for pin in pins['esmfold2'].values()),
    'protenix_checkpoint_verified':checkpoint.exists(),
    'protenix_source':(root/'logs/protenix-source.txt').read_text().strip() if checkpoint.exists() else None,
    'image_ids':{i['RepoTags'][0]:i['Id'] for i in images},
    'limits':'Pinned assets, source and image provenance only; GPU readiness is acquisition-specific.'}
(root/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
rows.append(f"{sha256(root/'manifest.json')}  manifest.json")
(root/'manifest.sha256').write_text('\n'.join(rows)+'\n')
print(json.dumps(manifest,indent=2))
