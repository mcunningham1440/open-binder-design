"""Verify restored assets with bounded parallel reads of cold EBS blocks."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
import json
from pathlib import Path

root = Path(os.environ.get('SNAPSHOT_ROOT','/opt/open-binder-design-models')).resolve()
rows = (root / os.environ.get('SNAPSHOT_MANIFEST','manifest.sha256')).read_text().splitlines()
assert rows, 'Empty snapshot manifest'
if (root/'suite/symlinks.json').exists():
    for name,target in json.loads((root/'suite/symlinks.json').read_text()).items():
        path=root/name
        assert path.is_symlink() and os.readlink(path)==target,f'Symlink mismatch: {name}'
chunk_bytes = 8 * 1024 * 1024
readers = 8


def read_chunk(item):
    path, offset = item
    with path.open('rb') as handle:
        handle.seek(offset)
        return handle.read(chunk_bytes)


with ThreadPoolExecutor(max_workers=readers) as pool:
    for row in rows:
        expected, name = row.split('  ', 1)
        path = root / name
        assert path.resolve().is_relative_to(root), f'Path outside model disk: {name}'
        digest = hashlib.sha256()
        size = path.stat().st_size
        # Only one batch is outstanding: at most 64 MiB of chunk data in memory.
        # Ordered map results preserve byte order for the ordinary file SHA-256.
        for start in range(0, size, readers * chunk_bytes):
            offsets = range(start, min(size, start + readers * chunk_bytes), chunk_bytes)
            for chunk in pool.map(read_chunk, ((path, offset) for offset in offsets)):
                digest.update(chunk)
        assert digest.hexdigest() == expected, f'Snapshot digest mismatch: {name}'
        print(name + ': OK', flush=True)
print(f'Verified {len(rows)} manifest entries', flush=True)
