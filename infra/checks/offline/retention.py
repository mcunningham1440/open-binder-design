"""CPU archive-history integration controls; no AWS or model calls."""
import gzip
import io
import json
from pathlib import Path
import tarfile
import tempfile

from infra.runtime.retention import HistoryStore, capture, file_bytes, manifest, restore, sha256, verify
from infra.runtime.screened_history import compact, selection, text_candidate


def scientific_round_trip(root, store):
    """Labelled protein control: early selection stays raw after a later revision."""
    registry = [dict(backbone=k, binder=v, pose_pdb='/workspace/analysis/' + k + '.pdb')
                for k, v in [('early', 'GG'), ('final', 'SS'), ('screened', 'VV'), ('path_only', 'TT')]]
    files = {'screen/candidates.json': json.dumps(registry).encode()}
    for item in registry:
        lines, atom = [], 0
        for chain, residues, y in [('A', ['ALA'] * 20, 0), ('B', [{'G':'GLY','S':'SER','V':'VAL','T':'THR'}[a] for a in item['binder']], 3)]:
            for residue, aa in enumerate(residues, 1):
                atom += 1
                lines.append(f'ATOM  {atom:5d}  CA  {aa:3s} {chain}{residue:4d}    {float(residue):8.3f}{float(y):8.3f}{0.:8.3f}  1.00 90.00           C  ')
        files['analysis/' + item['backbone'] + '.pdb'] = ('\n'.join(lines) + '\nEND\n').encode()
    early = capture(io.BytesIO(archive({**files, 'analysis/final_names.json': b'["early"]'})), store, {'control': 'early'})
    final = capture(io.BytesIO(archive({**files, 'outputs/binders.csv':
        b'binder_sequence,complex_pdb\nSS,analysis/final.pdb\n,outputs/04_path_only.pdb\n'})), store, {'control': 'final'})
    evidence = [(r['name'], b''.join(file_bytes(store, r))) for ref in (early, final)
                for r in manifest(store, ref)['members'] if text_candidate(r['name'])]
    protected = selection(evidence)
    assert set(protected['protected']) == {'early', 'final', 'path_only'}
    ref, number = compact(store, final, protected, [('A' * 20, 11, 'LABELLED_CONTROL')], {})
    assert number == 1
    verify(store, ref)
    destination = root / 'scientific-control'
    restore(store, ref, destination)
    assert (destination / 'analysis/early.pdb').read_bytes() == files['analysis/early.pdb']
    assert (destination / 'analysis/final.pdb').read_bytes() == files['analysis/final.pdb']
    assert (destination / 'analysis/path_only.pdb').read_bytes() == files['analysis/path_only.pdb']
    retained = json.loads((destination / 'analysis/screened.pdb.retained.json').read_text())
    assert retained['binder_sequence'] == 'VV' and retained['target_canonical_residues'] == list(range(11,31))
    assert retained['heavy_minimum_distance'][:2] == [3., 3.]
    assert retained['original_sha256'] == sha256(files['analysis/screened.pdb'])
    assert not (destination / 'analysis/screened.pdb').exists()


def archive(files):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w:gz') as tar:
        for name, data in files.items():
            entry = tarfile.TarInfo(name)
            entry.size, entry.mtime, entry.mode = len(data), 1234567, 0o640
            tar.addfile(entry, io.BytesIO(data))
    return buffer.getvalue()


def run():
    with tempfile.TemporaryDirectory(prefix='obd-history-control-') as temporary:
        root = Path(temporary)
        store = HistoryStore(root / 'history')
        shared = b'unchanged prediction control\n' * 10000
        large = b'multiple-chunk control\n' * 1000000
        original = {'workspaces/run/structure.cif': shared, 'workspaces/run/large.bin': large, 'workspaces/run/notes.txt': b'first state',
                    'workspaces/run/removed.txt': b'only in early capture'}
        changed = {'workspaces/run/structure.cif': shared, 'workspaces/run/large.bin': large, 'workspaces/run/notes.txt': b'changed state',
                   'workspaces/run/alias.cif': shared}
        data = archive(original)
        one = capture(io.BytesIO(data), store, {'capture': 1}, expected_sha256=sha256(data))
        before = set((root / 'history/blobs').rglob('*.gz'))
        two = capture(io.BytesIO(archive(changed)), store, {'capture': 2})
        after = set((root / 'history/blobs').rglob('*.gz'))
        assert len(after - before) == 1, 'Identical content and aliases must share one blob'
        for number, ref, expected in [(1, one, original), (2, two, changed)]:
            assert verify(store, ref)['files'] == len(expected)
            destination = root / str(number)
            restore(store, ref, destination)
            actual = {str(p.relative_to(destination)): p.read_bytes() for p in destination.rglob('*') if p.is_file()}
            assert actual == expected
            assert all(int((destination / p).stat().st_mtime) == 1234567 for p in expected)
        a, b = root / '2/workspaces/run/structure.cif', root / '2/workspaces/run/alias.cif'
        a.write_bytes(b'edited independently')
        assert b.read_bytes() == shared, 'Restoration must not create mutable hard-link aliases'
        corrupt = next(iter(after))
        saved = corrupt.read_bytes()
        corrupt.write_bytes(gzip.compress(b'corrupt'))
        try:
            verify(store, one)
            verify(store, two)
        except ValueError:
            pass
        else:
            raise AssertionError('Independent readback accepted corrupt contents')
        corrupt.write_bytes(saved)
        for bad in ['../outside', '/absolute']:
            try:
                capture(io.BytesIO(archive({bad: b'control'})), store, {})
            except ValueError:
                pass
            else:
                raise AssertionError('Unsafe member accepted')
        assert not (root / 'outside').exists()
        scientific_round_trip(root, store)
        store.close()
        print('PASS history round trip: two captures, deleted/overwritten files, aliases, corruption and unsafe paths')


if __name__ == '__main__':
    run()
