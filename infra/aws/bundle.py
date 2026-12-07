"""One explicit source set for deployment archives and frozen run fingerprints."""
import gzip
import hashlib
import io
from pathlib import Path
import tarfile

from infra.inputs.config import ROOT, load_plan


def source_files(plan=None):
    plan = load_plan() if plan is None else plan
    files = [ROOT / 'pyproject.toml', ROOT / '.dockerignore', ROOT / 'LICENSE']
    targets = {plan['target'], *(item['target'] for item in plan.get('evaluation_queue', []))}
    for directory in ('agent', 'evaluation', 'infra', 'config', 'campaign-literature',
                      *('targets/' + target for target in sorted(targets))):
        for path in (ROOT / directory).rglob('*'):
            relative = path.relative_to(ROOT)
            if relative.is_relative_to('infra/checks/offline') or relative == Path('infra/checks/__main__.py'):
                continue
            if any(part.startswith('.') or part == '__pycache__' for part in relative.parts):
                continue
            if path.is_symlink():
                raise ValueError('Source bundle cannot follow symlinks: ' + str(relative))
            if path.is_file() and path.suffix not in ('.pyc', '.pyo'):
                files.append(path)
    return sorted(set(files))


def fingerprint(plan=None):
    digest = hashlib.sha256()
    for path in source_files(plan):
        digest.update(path.relative_to(ROOT).as_posix().encode() + b'\0')
        digest.update(path.read_bytes())
    return digest.hexdigest()


def source_archive(plan=None):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as archive:
        for path in source_files(plan):
            data = path.read_bytes()
            info = tarfile.TarInfo(path.relative_to(ROOT).as_posix())
            info.size, info.mode, info.mtime = len(data), 0o644, 0
            archive.addfile(info, io.BytesIO(data))
    return gzip.compress(buffer.getvalue(), mtime=0)
