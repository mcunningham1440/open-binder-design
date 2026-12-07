"""Pinned ESMFold2 rollout graph fix, mounted over the restored image read-only.

Source: anthropics/uplifting-biomolecular-modeling at
f4f62fa6592ae4938d49b1757bea0cfeff9f468e. Each independently evicted roll must own
its graph pool. No model arithmetic, weights, seeds or settings are changed.
"""
import argparse
import hashlib
from pathlib import Path
import subprocess


DRIVER = '/kit/esmfold2/opt/forward/fast_inference/driver/ef2_dit.py'
OVERRIDE = Path('/opt/open-binder-design/model-patches/esmfold2/ef2_dit.py')
SOURCE_SHA256 = '66d6e0cce765b3baaea9901580e0858083e4b02b3afd356ee9a7efba49ffd3db'
PATCHED_SHA256 = 'fcc76cf91a29f6abc965abd39e31e692fe4f93fa8ffd0e5383553863f57bb691'
REPLACEMENTS = (
    ('(one stream, one pool).', '(one replay stream, a private pool per roll).'),
    ('        if new_roll:\n            while len(rolls)',
     '        if new_roll:\n'
     '            if len(rolls) >= max(1, int(cfg.get("lru", 2))):\n'
     '                torch.cuda.synchronize()  # Finish GPU work before releasing any roll.\n'
     '            while len(rolls)'),
    ('            roll.pool = torch.cuda.graph_pool_handle() if _CFG.get("_pool") is None else _CFG["_pool"]\n'
     '            _CFG["_pool"] = roll.pool\n',
     '            # Rolls are evicted independently; never share their allocation pools.\n'
     '            roll.pool = torch.cuda.graph_pool_handle()\n'
     '            STATS["roll_private_pools"] += 1\n'),
    ('    _CFG["_pool"] = None\n', ''),
)


def patched_source(source):
    if hashlib.sha256(source).hexdigest() != SOURCE_SHA256:
        raise ValueError('Unexpected ESMFold2 driver; review the source pin before patching')
    text = source.decode()
    for before, after in REPLACEMENTS:
        if text.count(before) != 1:
            raise ValueError('ESMFold2 patch context is not unique')
        text = text.replace(before, after, 1)
    result = text.encode()
    if hashlib.sha256(result).hexdigest() != PATCHED_SHA256:
        raise ValueError('ESMFold2 patch digest mismatch')
    compile(result, DRIVER, 'exec')
    return result


def install(source=None, destination=OVERRIDE):
    if source is None:
        # Inspect the actual image, without a GPU, network, weights or host mounts.
        source = subprocess.check_output([
            'docker', 'run', '--rm', '--network', 'none', '--runtime', 'runc',
            '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
            '-e', 'NVIDIA_VISIBLE_DEVICES=void', '--entrypoint', 'python',
            'open-binder-design-esmfold2:pinned', '-c',
            f'from pathlib import Path; import sys; sys.stdout.buffer.write(Path({DRIVER!r}).read_bytes())',
        ], timeout=120)
    result = patched_source(source)
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists() or destination.read_bytes() != result:
        temporary = destination.with_suffix('.tmp')
        temporary.write_bytes(result)
        temporary.chmod(0o644)
        temporary.replace(destination)
    return destination


def mount(path=OVERRIDE):
    path = Path(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != PATCHED_SHA256:
        raise ValueError('ESMFold2 override missing or changed; rerun host installation')
    return f'type=bind,src={path},dst={DRIVER},readonly'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mount', action='store_true', help='Verify and print the Docker bind mount')
    args = parser.parse_args()
    print(mount() if args.mount else install())
