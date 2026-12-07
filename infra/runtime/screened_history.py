"""Conservative screened-only compaction over a complete set of capture manifests."""
import csv
import gzip
import io
import json
from pathlib import Path, PurePosixPath
import re
import tempfile
from collections import Counter

from evaluation.screened_retention import chains, matrix_metadata, summarize
from infra.runtime.retention import encoded, file_bytes, manifest, sha256


def text_candidate(name):
    path = PurePosixPath(name)
    return path.suffix in ('.json', '.csv') and '_full_data_' not in name and not path.name.endswith('_confidence.json')


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from strings(item)


def selection(files):
    """Union selections over all captures; conflicting candidate identities stay raw.

    Only the measured explicit screen/candidates*.json layout authorizes lossy
    compaction. Unknown layouts keep every byte and still receive deduplication.
    """
    candidates, selected_ids, selected_sequences, source_poses = {}, set(), set(), {}
    selected_paths = set()
    documents = []
    for name, payload in files:
        path = PurePosixPath(name)
        try:
            if path.suffix == '.csv':
                for row in csv.DictReader(io.StringIO(payload.decode())):
                    seq = (row.get('binder_sequence') or '').strip()
                    if seq:
                        selected_sequences.add(seq)
                    if row.get('complex_pdb'):
                        selected_paths.add(row['complex_pdb'].removeprefix('/workspace/'))
                continue
            value = json.loads(payload)
        except (ValueError, UnicodeDecodeError, csv.Error):
            # Unparseable candidate/selection evidence cannot justify deletion.
            if any(token in path.name.lower() for token in ('select', 'final', 'binder', 'candidate', 'portfolio')):
                raise ValueError('Unparseable selection evidence: ' + name)
            continue
        if path.name.startswith('candidates') and path.parent.name == 'screen':
            if not isinstance(value, list) or any(not isinstance(r, dict) or
                    not all(k in r for k in ('backbone', 'binder', 'pose_pdb')) for r in value):
                raise ValueError('Unknown candidate registry schema')
            for row in value:
                ident, seq = row['backbone'], row['binder']
                if not isinstance(ident, str) or not isinstance(seq, str) or not re.fullmatch('[ACDEFGHIKLMNPQRSTVWY]+', seq):
                    raise ValueError('Invalid candidate identity/sequence')
                candidates.setdefault(ident, set()).add(seq)
                pose = row['pose_pdb'].removeprefix('/workspace/')
                source_poses.setdefault(pose, set()).add(ident)
            continue
        # Native input JSON under screen describes the entire screened pool.
        # Other JSON lists/records, including intermediate analysis portfolios,
        # conservatively protect every candidate ID they mention.
        if 'screen' not in path.parts or any(t in path.name.lower() for t in ('select', 'final', 'top', 'best', 'portfolio')):
            documents.append(value)
    for value in documents:
        selected_ids.update(s for s in strings(value) if s in candidates)
    # A selected path protects its pose even if a partially written/invalid CSV
    # has no usable sequence. Such evidence must never authorize raw deletion.
    for name in selected_paths:
        stem = PurePosixPath(name).stem
        selected_ids.update(ident for ident in candidates if stem == ident or stem.endswith('_' + ident))
        for pose, identifiers in source_poses.items():
            if pose == name or PurePosixPath(pose).name == PurePosixPath(name).name:
                selected_ids.update(identifiers)
    for ident, seqs in candidates.items():
        if ident in selected_ids or len(seqs) != 1:
            selected_sequences.update(seqs)
    protected = {ident for ident, seqs in candidates.items() if seqs & selected_sequences}
    return dict(candidates={k: next(iter(v)) for k, v in candidates.items() if len(v) == 1},
                protected=sorted(protected), selected_sequences=sorted(selected_sequences),
                source_poses={k: next(iter(v)) for k, v in source_poses.items() if len(v) == 1})


def screen_path(name):
    parts = PurePosixPath(name).parts
    if 'screen' not in parts:
        return None, None
    offset = parts.index('screen')
    p = PurePosixPath(*parts[offset:])
    if len(p.parts) < 3:
        return None, None
    if p.parts[1].startswith('ef2') and p.suffix in ('.cif', '.npz'):
        candidate = p.name.split('__')[0]
        paired = str(PurePosixPath(name).with_name(PurePosixPath(name).name.replace('_pae.npz', '.cif')))
        return candidate, paired if p.suffix == '.npz' else None
    if p.parts[1].startswith('protenix') and p.suffix in ('.cif', '.json'):
        paired = name.replace('_full_data_sample_', '_sample_').removesuffix('.json') + '.cif'
        return p.parts[2], paired if '_full_data_sample_' in p.name else None
    return None, None


def target_definitions(root):
    targets = []
    for folder in sorted((Path(root) / 'targets').iterdir()):
        if not (folder / 'manifest.json').exists():
            continue
        metadata = json.loads((folder / 'manifest.json').read_text())
        construct = metadata.get('scoring_construct', {})
        bounds = construct.get('residues_one_based_inclusive')
        if not isinstance(bounds, list) or len(bounds) != 2 or not all(isinstance(x, int) for x in bounds):
            continue
        sequence = ''.join((folder / construct['file']).read_text().splitlines()[1:])
        if len(sequence) != bounds[1] - bounds[0] + 1:
            continue
        targets.append((sequence, bounds[0], metadata['uniprot_accession']))
    return targets


def compact(store, ref, protected, targets, cache):
    data = manifest(store, ref)
    original_rows = {r['name']: r for r in data['members']}
    counts = Counter(r['name'] for r in data['members'])
    linked = {r['linkname'] for r in data['members'] if r['type'] in ('1', '2')}
    known, keep = protected['candidates'], set(protected['protected'])
    replacement, originals = {}, []
    with tempfile.TemporaryDirectory(prefix='screened-retention-') as temporary:
        temporary = Path(temporary)

        def local(row):
            path = temporary / ('source' + PurePosixPath(row['name']).suffix)
            with path.open('wb') as out:
                for part in file_bytes(store, row):
                    out.write(part)
            return path

        def save(row, summary, kind):
            name = row['name'] + '.retained.json'
            if name in original_rows:
                return
            value = dict(summary, original_path=row['name'], original_sha256=row['sha256'],
                         original_mtime=row['mtime'], kind=kind,
                         limitations='Original all-atom coordinates/matrices intentionally discarded; see retained fields.')
            payload = encoded(value)
            copied = {**row, 'name': name, 'size': len(payload), 'sha256': sha256(payload),
                      'chunks': [store.blob(payload)]}
            replacement[row['name']] = copied
            originals.append({k: v for k, v in row.items() if k != 'chunks'})

        # Structure summaries must succeed before their paired confidence matrix
        # can be compacted. Failure retains both original files for that capture.
        for row in data['members']:
            if (counts[row['name']] != 1 or row['name'] in linked or 'chunks' not in row
                    or PurePosixPath(row['name']).suffix not in ('.cif', '.pdb')):
                continue
            candidate, _ = screen_path(row['name'])
            if not candidate:
                parts = PurePosixPath(row['name']).parts
                relative = row['name']
                if 'workspaces' in parts:
                    relative = PurePosixPath(*parts[parts.index('workspaces') + 2:]).as_posix()
                candidate = protected['source_poses'].get(relative)
                if not candidate and PurePosixPath(relative).parent.name == 'analysis':
                    candidate = PurePosixPath(relative).stem
            if candidate not in known or candidate in keep:
                continue
            identity = (row['sha256'], known[candidate])
            if identity not in cache:
                try:
                    path = local(row)
                    seqs = [''.join(r['aa'] for r in rs.values()) for rs in chains(path).values()]
                    matches = [(target, start, accession) for target, start, accession in targets
                               if any(len(s) >= 20 and target.count(s) == 1 and s != known[candidate] for s in seqs)]
                    if len(matches) != 1:
                        raise ValueError('Ambiguous target mapping')
                    cache[identity] = summarize(path, known[candidate], *matches[0])
                except (ValueError, KeyError, TypeError, IndexError, AssertionError):
                    cache[identity] = None
            if cache[identity] is not None:
                save(row, cache[identity], 'screened_structure' if row['name'].endswith('.cif') else 'source_pose')
        for row in data['members']:
            candidate, paired = screen_path(row['name'])
            if 'chunks' not in row or not paired or paired not in replacement:
                continue
            identity = ('matrix', row['sha256'], PurePosixPath(row['name']).suffix)
            if identity not in cache:
                try:
                    cache[identity] = matrix_metadata(local(row))
                except (ValueError, KeyError, TypeError, IndexError, AssertionError):
                    cache[identity] = None
            if cache[identity] is not None:
                save(row, cache[identity], 'screened_native_metadata')
    if not replacement:
        return ref, 0
    result = dict(data, members=[replacement.get(row['name'], row) for row in data['members']], compacted=True,
                  summarized_originals=originals, protection_sha256=sha256(encoded(protected)),
                  policy='Exact selected outputs retained; screened-only sequence, mapped contacts, CA coordinates and native nonmatrix metadata.')
    payload = encoded(result)
    key = 'manifests/' + sha256(payload) + '.json.gz'
    store.write(key, gzip.compress(payload, compresslevel=6, mtime=0))
    return {**ref, 'key': key, 'sha256': sha256(payload)}, len(replacement)
