"""Verify and preserve the complete selected reference package on the host."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import shutil

SOURCE = Path(__file__).resolve().parents[2] / 'campaign-literature'


def verify(source):
    source = source.resolve()
    expected = {}
    for line in (source / 'SHA256SUMS').read_text().splitlines():
        digest, name = line.split('  ', 1)
        path = source / name
        if not path.resolve().is_relative_to(source) or name in expected:
            raise ValueError('Invalid literature checksum path')
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError('Literature checksum mismatch: ' + name)
        expected[name] = digest
    actual = {p.relative_to(source).as_posix() for p in source.rglob('*')
              if p.is_file() and p.name != 'SHA256SUMS'}
    if actual != set(expected):
        raise ValueError('Literature folder contains missing or unlisted files')
    manifest = json.loads((source / 'manifest.json').read_text())
    entries = manifest['entries']
    catalogue = list(csv.DictReader((source / 'sources.csv').open()))
    if (len(entries) != 45 or len(catalogue) != 45
            or {r['category'] for r in catalogue} != {'prompt_cited_paper'}
            or {e['id'] for e in entries} != {r['source_id'] for r in catalogue}):
        raise ValueError('Literature selection must be exactly the released 45 entries')
    texts = {e['text_file'] for e in entries}
    if {p.relative_to(source).as_posix() for p in (source / 'corpus').glob('*')} != texts:
        raise ValueError('Literature content differs from the selected 45 texts')
    for entry in entries:
        data = (source / entry['text_file']).read_bytes()
        text = data.decode('utf-8')
        if any(ord(char) < 32 and char not in '\n\r\t' for char in text):
            raise ValueError('Unescaped control glyph in literature text: ' + entry['id'])
        if (not data.strip() or len(data) != entry['text_bytes']
                or hashlib.sha256(data).hexdigest() != entry['text_sha256']):
            raise ValueError('Literature text metadata mismatch: ' + entry['id'])
    return manifest


def stage(source, destination):
    verify(source)
    if source.resolve() == destination.resolve() or destination.is_symlink():
        raise ValueError('Literature destination must be a separate managed directory')
    if destination.exists() and (destination / 'SHA256SUMS').exists():
        try:
            verify(destination)
            if (source / 'SHA256SUMS').read_bytes() == (destination / 'SHA256SUMS').read_bytes():
                return
        except (ValueError, FileNotFoundError):
            pass
    temporary = destination.with_name(destination.name + '.new')
    shutil.copytree(source, temporary)
    for path in [temporary, *temporary.rglob('*')]:
        path.chmod(0o755 if path.is_dir() else 0o644)
    verify(temporary)
    # Replacement removes the old broader corpus; merging would leave it readable.
    if destination.exists():
        shutil.rmtree(destination)
    temporary.replace(destination)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=SOURCE)
    parser.add_argument('--destination', type=Path, default=Path('/opt/open-binder-design-models/literature'))
    parser.add_argument('--verify-only', action='store_true')
    args = parser.parse_args()
    verify(args.source)
    if not args.verify_only:
        stage(args.source, args.destination)
    print('Verified selected references' +
          ('' if args.verify_only else '; staged at ' + str(args.destination)))
