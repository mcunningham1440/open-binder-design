"""Public submission rules shared by grading and the voluntary-termination gate."""
import csv
import hashlib
import json
from pathlib import Path
import stat
import tempfile
import time

COLUMNS = ['binder_sequence', 'design_method', 'target_region', 'confidence', 'complex_pdb']
AA = frozenset('ACDEFGHIKLMNPQRSTVWY')
FILE_LIMIT = 16 * 1024**2
TOTAL_LIMIT = 128 * 1024**2


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def public_contract(num_designs, target):
    """Freeze only public target/count metadata; no inference policy or seeds."""
    if type(num_designs) is not int or num_designs < 1:
        raise ValueError('num_designs must be a positive integer')
    target = Path(target)
    sequence = ''.join(line.strip() for line in (target / 'scoring_construct.fasta').read_text().splitlines()
                       if not line.startswith('>'))
    if not sequence or set(sequence) - AA:
        raise ValueError('Invalid public target sequence')
    assembly = target / 'scoring_assembly.json'
    assembly = json.loads(assembly.read_text()) if assembly.exists() else {'target_copies': 1}
    copies, reference = assembly['target_copies'], assembly.get('reference')
    if type(copies) is not int or copies not in (1, 2, 3):
        raise ValueError('Invalid public target copy count')
    if copies > 1:
        if not reference or len(reference['chains']) != copies:
            raise ValueError('Missing public target reference assembly')
        path = (target / reference['file']).resolve()
        if not path.is_relative_to(target.resolve()) or digest(path) != reference['sha256']:
            raise ValueError('Public target reference checksum mismatch')
    return dict(num_designs=num_designs, target_sequence=sequence,
                target_copies=copies, target_reference=reference)


def output_file(root, source):
    """Resolve CSV paths from the workspace root, exactly as frozen grading does."""
    root = Path(root).resolve()
    relative = source.removeprefix('/workspace/')
    path = root / relative
    if not relative.startswith('outputs/') or '..' in Path(relative).parts:
        raise ValueError('Path must start with outputs/ or /workspace/outputs/ (relative to workspace root)')
    current = root
    for part in Path(relative).parts:
        current /= part
        if current.is_symlink():
            raise ValueError('Submission paths must not contain symlinks')
    if not path.resolve().is_relative_to(root / 'outputs'):
        raise ValueError('Path is outside submission outputs')
    if not stat.S_ISREG(path.stat().st_mode):
        raise ValueError('Submission path must be a regular file')
    if path.stat().st_size > FILE_LIMIT:
        raise ValueError('Submission file exceeds 16 MiB')
    return path


def read_rows(root, count):
    with output_file(root, 'outputs/binders.csv').open(newline='') as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != COLUMNS:
            raise ValueError('Submission CSV has the wrong columns; expected ' + ','.join(COLUMNS))
        rows = []
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f'CSV row {len(rows) + 1} does not have exactly five cells')
            rows.append(row)
            if len(rows) > count:
                raise ValueError('Submission exceeds the configured design count; do not choose a subset after the deadline')
    return rows


def sequence_error(sequence, seen, target):
    if not 50 <= len(sequence) <= 120 or set(sequence) - AA or sequence in seen or sequence in target:
        return 'Invalid length/residues, duplicate, or copied target sequence'


def audit(root, contract, target):
    """Bounded CPU audit; inspect data only, never execute submitted code."""
    from evaluation import poses
    started = time.monotonic()
    root, target = Path(root).resolve(), Path(target).resolve()
    errors, hashes, total = [], {}, 0

    def remember(path):
        nonlocal total
        relative = str(path.relative_to(root))
        if relative not in hashes:
            total += path.stat().st_size
            if total > TOTAL_LIMIT:
                raise ValueError('Selected submission files exceed 128 MiB')
            hashes[relative] = digest(path)

    try:
        rows = read_rows(root, contract['num_designs'])
        remember(output_file(root, 'outputs/binders.csv'))
    except (ValueError, OSError, UnicodeError, csv.Error) as exc:
        rows = []
        errors.append('binders.csv: ' + str(exc)[:500])
    if len(rows) != contract['num_designs']:
        errors.append(f"Expected {contract['num_designs']} designs; found {len(rows)} rows.")
    for name in ('report.md', 'friction_log.md'):
        try:
            path = output_file(root, 'outputs/' + name)
            if not path.read_text().strip():
                raise ValueError('Required document is empty')
            remember(path)
        except (ValueError, OSError, UnicodeError) as exc:
            errors.append(name + ': ' + str(exc)[:500])
    seen = set()
    # The evaluator transfers all document/coordinate outputs, including stale
    # poses. An unused symlink, special file or oversized archive can break it.
    try:
        outputs = root / 'outputs'
        if outputs.is_symlink():
            raise ValueError('outputs must not be a symlink')
        archive_bytes = 0
        inodes = set()
        for number, path in enumerate(outputs.rglob('*'), 1):
            if number > 10000:
                raise ValueError('More than 10000 output entries; remove unused submission files')
            if path.is_symlink() or not (path.is_dir() or stat.S_ISREG(path.stat().st_mode)):
                raise ValueError('Outputs contain a link or special file: ' + str(path.relative_to(root)))
            if path.is_file():
                info = path.stat()
                inode = (info.st_dev, info.st_ino)
                if inode in inodes:
                    raise ValueError('Outputs contain hard-linked files; copy each as a separate regular file: ' + str(path.relative_to(root)))
                inodes.add(inode)
            if path.is_file() and path.suffix.lower() in ('.csv', '.md', '.pdb', '.cif', '.mmcif'):
                size = path.stat().st_size
                archive_bytes += size
                if size > FILE_LIMIT or archive_bytes > TOTAL_LIMIT:
                    raise ValueError('Archived outputs exceed the 16 MiB/file or 128 MiB total transfer limit')
    except (ValueError, OSError) as exc:
        errors.append(str(exc)[:500])
    with tempfile.TemporaryDirectory(prefix='submission-audit-') as temporary:
        for number, row in enumerate(rows, 1):
            try:
                sequence = row['binder_sequence']
                error = sequence_error(sequence, seen, contract['target_sequence'])
                seen.add(sequence)
                if error:
                    raise ValueError(error)
                if any(not row[name].strip() for name in COLUMNS[1:]):
                    raise ValueError('All required CSV cells must be nonempty')
                source = row['complex_pdb']
                try:
                    path = output_file(root, source)
                except (ValueError, OSError) as exc:
                    hint = ''
                    if source.startswith('poses/') and (root / 'outputs' / source).is_file():
                        hint = ' Found outputs/' + source + '; use that workspace-relative path in the CSV.'
                    raise ValueError(f'complex_pdb={source[:200]!r}: {exc}.{hint}') from exc
                if path.suffix.lower() not in ('.pdb', '.cif', '.mmcif'):
                    raise ValueError('complex_pdb must be a PDB or mmCIF file')
                remember(path)
                reference = contract.get('target_reference')
                _, evidence = poses.prepare_designed(
                    {'designed_complex': str(path), 'row': row}, contract['target_sequence'],
                    contract['target_copies'], reference,
                    target / reference['file'] if reference else None,
                    Path(temporary) / 'designed.pdb')
                if evidence['atom_pairs_lt_5A'] == 0:
                    raise ValueError('No binder-backbone/target-heavy contact below 5 A; DockQ would be undefined')
            except (ValueError, OSError, KeyError, IndexError, TypeError, RuntimeError) as exc:
                errors.append(f'Row {number}: ' + str(exc)[:700])
    return dict(ok=not errors, error_count=len(errors), errors=errors[:8],
                checked_rows=len(rows), files=hashes, elapsed_seconds=round(time.monotonic() - started, 6))
