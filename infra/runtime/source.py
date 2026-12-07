"""Reconcile an extracted deployment with its canonical source bundle."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tarfile

from infra.aws.bundle import ROOT, fingerprint, source_files


def reconcile(archive, bucket=None):
    with tarfile.open(archive, 'r:gz') as bundle:
        expected = {item.name: bundle.extractfile(item).read() for item in bundle.getmembers()}
    actual = {p.relative_to(ROOT).as_posix(): p for p in source_files()}
    # Old source bundles used literature/; archive it through the same upgrade path.
    retired = ROOT / 'literature'
    for path in [retired, *retired.rglob('*')]:
        if path.is_symlink():
            raise ValueError('Retired literature source cannot contain symlinks')
        if path.is_file():
            actual[path.relative_to(ROOT).as_posix()] = path
    if not expected.keys() <= actual.keys():
        raise ValueError('Extracted deployment is missing bundled source files')
    for name, content in expected.items():
        if actual[name].read_bytes() != content:
            raise ValueError('Extracted source differs from bundle: ' + name)
    obsolete = sorted(actual.keys() - expected.keys())
    backup = None
    if obsolete:
        data = io.BytesIO()
        with tarfile.open(fileobj=data, mode='w:gz') as saved:
            for name in obsolete:
                saved.add(actual[name], arcname=name, recursive=False)
        payload = data.getvalue()
        digest = hashlib.sha256(payload).hexdigest()
        backup = ROOT / '.open-binder-design/source-history' / (digest + '.tar.gz')
        backup.parent.mkdir(parents=True, exist_ok=True)
        backup.write_bytes(payload)
        if bucket:
            uri = 's3://' + bucket + '/jobs/obsolete-source/' + backup.name
            subprocess.run(['aws', 's3', 'cp', '--only-show-errors', str(backup), uri], check=True)
            restored = subprocess.check_output(['aws', 's3', 'cp', '--only-show-errors', uri, '-'])
            if hashlib.sha256(restored).hexdigest() != digest:
                raise ValueError('Obsolete source archive checksum mismatch; original files retained')
        for name in obsolete:
            actual[name].unlink()
        if retired.is_dir():
            for directory in sorted(retired.rglob('*'), reverse=True):
                directory.rmdir()
            retired.rmdir()
    if {p.relative_to(ROOT).as_posix() for p in source_files()} != expected.keys():
        raise ValueError('Deployment source set still differs from bundle')
    result = {'source_sha256': fingerprint(), 'obsolete': obsolete,
              'backup': str(backup) if backup else None}
    print(json.dumps(result, indent=2))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    parser.add_argument('--bucket', help='Verify a durable backup before removing obsolete source')
    args = parser.parse_args()
    reconcile(args.archive, args.bucket)
