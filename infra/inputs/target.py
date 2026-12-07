"""Verify and preserve the selected target package outside the campaign data mount."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil

from infra.inputs.config import ROOT, load_plan
TARGETS = {
    'trem2': ('Q9NZC2', 19, 174, True,
              {'5ELI', '5UD7', '5UD8', '6B8O', '6XDS', '6Y6C', '6YMQ', '6YYE', '9PX5'}),
    'bhrf1': ('P03182', 2, 158, False,
              {'1Q59', '2V6Q', '2WH6', '2XPX', '7P33', '7P9W', '8SM5'}),
    'tnfa': ('P01375', 77, 233, True,
              {'1A8M', '1TNF', '2AZ5', '2E7A', '2TUN', '2ZJC', '2ZPX', '3ALQ', '3IT8', '3WD5', '4G3Y',
               '4TSV', '5MU8', '5TSW', '5UUI', '5WUX', '5YOY', '6OOY', '6OOZ', '6OP0', '6RMJ', '6X81',
               '6X82', '6X83', '6X85', '6X86', '7JRA', '7KP9', '7KPA', '7KPB', '8ZUI', '9OJO', '9OJS',
               '9OJY', '9OK6'}),
    'vegfa': ('P15692', 220, 313, True,
              {'1BJ1', '1CZ8', '1FLT', '1MJV', '1MKG', '1MKK', '1QTY', '1TZH', '1TZI', '1VPF', '2FJG',
               '2FJH', '2QR0', '2VPF', '3BDY', '3QTK', '3V2A', '4KZN', '4ZFF', '5T89', '6BFT', '6T9D',
               '6ZFL', '7KEZ', '7KF0', '7KF1', '8UWZ'}),
    'egfr': ('P00533', 25, 645, True,
              {'1IVO', '1MOX', '1NQL', '1YY9', '3B2U', '3B2V', '3C09', '3NJP', '3P0Y', '4UV7', '5SX4',
               '5SX5', '5WB7', '5WB8', '5XWD', '6ARU', '6B3S', '7LEN', '7LFR', '7LFS', '7SYD', '7SYE',
               '7SZ0', '7SZ1', '7SZ5', '7SZ7', '8HGO', '8HGP', '8HGS', '8UKW', '8UKX', '9IP7', '9IPB',
               '9Z9E', '9Z9F'}),
}
# One binder is co-folded with this many physical copies of the target construct.
TARGET_COPIES = {'trem2': 1, 'bhrf1': 1, 'tnfa': 3, 'vegfa': 2, 'egfr': 1}


def verify(source, target):
    if target not in TARGETS:
        raise ValueError('Unsupported reviewed target: ' + str(target))
    accession, start, end, binder_exception, pdb_ids = TARGETS[target]
    length = end - start + 1
    label = target.upper()
    source = source.resolve()
    checksums = {}
    for line in (source / 'SHA256SUMS').read_text().splitlines():
        digest, name = line.split('  ', 1)
        path = source / name
        if not path.resolve().is_relative_to(source) or name in checksums:
            raise ValueError('Invalid or duplicate checksum path')
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f'{label} checksum mismatch: {name}')
        checksums[name] = digest
    actual = {p.relative_to(source).as_posix() for p in source.rglob('*')
              if p.is_file() and p.name != 'SHA256SUMS'}
    if set(checksums) != actual:
        raise ValueError(f'{label} package file list differs from checksums')
    entry = json.loads((source / f'uniprot/{accession}.json').read_text())
    query = entry['sequence']['value'][start - 1:end]
    fasta = ''.join(line.strip() for line in (source / 'scoring_construct.fasta').read_text().splitlines()
                    if not line.startswith('>'))
    if entry['primaryAccession'] != accession or len(query) != length or fasta != query:
        raise ValueError(f'{label} scoring construct does not match canonical residues {start}–{end}')
    rows = []
    for line in (source / 'msa/scoring_construct.a3m').read_text().splitlines():
        if line.startswith('>'):
            rows.append('')
        elif line.strip():
            rows[-1] += line.strip()
    aligned = [''.join(c for c in row if not c.islower() and c != '.') for row in rows]
    meta = json.loads((source / 'msa/scoring_construct.meta.json').read_text())
    if (not aligned or aligned[0] != query or any(len(row) != length for row in aligned)
            or len(rows) < 2 or meta['query']['sequence'] != query
            or meta['quality']['rows_including_query'] != len(rows)):
        raise ValueError(f'{label} alignment or query metadata is inconsistent')
    if {p.stem for p in (source / 'pdb').glob('*.cif')} != pdb_ids:
        raise ValueError(f'{label} deposited structure selection differs from the agreed set')
    index = json.loads((source / 'pdb/INDEX.json').read_text())
    if (index['uniprot_accession'] != accession
            or {e['pdb_id'] for e in index['entries']} != pdb_ids
            or index['binder_exclusion_rule_ignored'] is not binder_exception):
        raise ValueError(f'{label} structure index is inconsistent')
    manifest = json.loads((source / 'manifest.json').read_text())
    if (manifest['uniprot_accession'] != accession
            or manifest['scoring_construct']['residues_one_based_inclusive'] != [start, end]
            or manifest['scoring_construct']['length'] != length
            or set(manifest['selected_pdb_ids']) != pdb_ids
            or manifest['binder_exclusion_rule_ignored'] is not binder_exception):
        raise ValueError(f'{label} package manifest is inconsistent')
    if TARGET_COPIES[target] > 1:
        assembly = json.loads((source / 'scoring_assembly.json').read_text())
        reference = assembly['reference']
        if (assembly['target_copies'] != TARGET_COPIES[target]
                or len(set(reference['chains'])) != TARGET_COPIES[target]
                or reference['file'] not in checksums
                or reference['sha256'] != checksums[reference['file']]
                or reference['operator'] != 'identity' or reference['assembly_id'] != '1'
                or manifest['scoring_construct'].get('target_copies') != TARGET_COPIES[target]
                or manifest['scoring_construct'].get('assembly') != 'scoring_assembly.json'):
            raise ValueError('Invalid fixed target assembly')
        # Host installation/staging use system Python without scientific packages.
        # Full coordinate/assembly checks run in the offline package integration;
        # the analysis environment revalidates reference sequences before inference.
    return len(checksums), len(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path)
    parser.add_argument('--destination', type=Path, default=Path('/opt/open-binder-design/inputs/target'))
    parser.add_argument('--verify-only', action='store_true')
    args = parser.parse_args()
    target = load_plan()['target']
    source = args.source or ROOT / 'targets' / target
    files, rows = verify(source, target)
    if not args.verify_only:
        if args.destination.exists():
            if (args.destination / 'SHA256SUMS').read_bytes() != (source / 'SHA256SUMS').read_bytes():
                raise ValueError('An existing different target package must be moved aside before installation')
            verify(args.destination, target)
        else:
            shutil.copytree(source, args.destination)
        for path in [args.destination, *args.destination.rglob('*')]:
            path.chmod(0o755 if path.is_dir() else 0o644)
        verify(args.destination, target)
    print(f'Verified {target.upper()}: {files} checksummed files, {rows} MSA rows, '
          f'{len(TARGETS[target][4])} deposited structures')
    if not args.verify_only:
        print(f'Complete package at {args.destination}; runtime registration stages campaign inputs separately')


if __name__ == '__main__':
    main()
