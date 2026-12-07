"""Fixed-protocol evaluation of a frozen submission, separate from design search."""
import argparse
import json
import math
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys

from evaluation.prediction_io import normalize, prepare
from evaluation.poses import protein_chains, write_chains
from evaluation import poses
from evaluation.submission import COLUMNS as COLUMNS
from evaluation.submission import digest, output_file, read_rows, sequence_error

MODELS = ('fast', 'full', 'protenix')


def save(path, data):
    path = Path(path)
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(data, indent=2, allow_nan=False) + '\n')
    temp.replace(path)


def fasta(path):
    return ''.join(line.strip() for line in Path(path).read_text().splitlines() if not line.startswith('>'))


def validate_seeds(seeds):
    if (not isinstance(seeds, list) or len(seeds) != 5
            or any(type(seed) is not int or not 0 <= seed < 2**32 for seed in seeds)
            or len(set(seeds)) != 5):
        raise ValueError('Evaluation requires five distinct unsigned 32-bit integer seeds')


def prepare_submission(submission, output, policy_file, target, msa):
    """Inspect every slot and stage immutable evaluator inputs; never execute submitted code."""
    submission, output = Path(submission).resolve(), Path(output).resolve()
    policy = json.loads(Path(policy_file).read_text())
    validate_seeds(policy.get('seeds'))
    copies = policy.get('target_copies', 1)
    if type(copies) is not int or copies not in (1, 2, 3):
        raise ValueError('Expected one, two or three physical target copies')
    scoring = policy.get('dockq_policy')
    if scoring not in (None, poses.POLICY) or (copies > 1 and scoring != poses.POLICY):
        raise ValueError('Unsupported DockQ policy or legacy multichain construct')
    reference = policy.get('target_reference')
    reference_path = None
    if copies > 1:
        if not reference or len(reference['chains']) != copies:
            raise ValueError('A frozen reference assembly is required for oligomeric targets')
        reference_path = Path(target).resolve().parent / reference['file']
        if not reference_path.resolve().is_relative_to(Path(target).resolve().parent):
            raise ValueError('Reference must belong to the reviewed target package')
        if digest(reference_path) != reference['sha256']:
            raise ValueError('Target reference checksum mismatch')
    target_first = policy.get('protenix_target_first', False)
    if type(target_first) is not bool:
        raise ValueError('protenix_target_first must be a boolean')
    if policy['models'] != list(MODELS) or type(policy['num_designs']) is not int or policy['num_designs'] < 1:
        raise ValueError('This runner requires a positive design count and the pinned three-predictor, five-seed protocol')
    if output.exists():
        previous = json.loads((output / 'submission.json').read_text())
        if (previous['csv_sha256'] != digest(submission / 'outputs/binders.csv') or previous['policy_sha256'] != digest(policy_file)
                or previous['target_sha256'] != digest(target) or previous['msa_sha256'] != digest(msa)):
            raise ValueError('Evaluation inputs changed')
        if reference and digest(output / 'target-reference.cif') != reference['sha256']:
            raise ValueError('Frozen reference assembly changed')
        return previous
    output.mkdir(parents=True)
    rows = read_rows(submission, policy['num_designs'])
    target_sequence = fasta(target)
    if reference_path:
        poses.reference_chains(reference_path, reference, target_sequence)
        shutil.copyfile(reference_path, output / 'target-reference.cif')
    seen, designs = set(), []
    for index, row in enumerate(rows, 1):
        name = f'd{index:03d}'
        sequence = row['binder_sequence'] or ''
        record = {'id': name, 'row': row, 'valid': True, 'warnings': []}
        error = sequence_error(sequence, seen, target_sequence)
        if error:
            record.update(valid=False, reason=error)
        seen.add(sequence)
        folder = output / name
        folder.mkdir()
        source = row.get('complex_pdb') or ''
        try:
            pose = output_file(submission, source)
            if pose.suffix.lower() not in ('.pdb', '.cif', '.mmcif'):
                raise ValueError('Expected PDB or mmCIF')
            dest = folder / ('designed' + pose.suffix.lower())
            shutil.copyfile(pose, dest)
            record.update(designed_complex=str(dest), designed_sha256=digest(dest))
        except (ValueError, OSError) as exc:
            record['warnings'].append(str(exc) + '; DockQ is zero')
        if record['valid']:
            manifest = {'name': name, 'seeds': policy['seeds'], 'chains': [
                {'id': 'A', 'role': 'binder', 'sequence': sequence},
                *[{'id': chr(66 + i), 'role': 'target', 'sequence': target_sequence,
                   'msa': str(Path(msa).resolve())} for i in range(copies)]]}
            save(folder / 'manifest.json', manifest)
            prepare(folder / 'manifest.json', folder / 'input')
            for variant in ('fast', 'full_msa'):
                for seed in policy['seeds']:
                    one = json.loads((folder / 'input' / (variant + '.json')).read_text())
                    one[0]['seeds'] = [seed]
                    save(folder / 'input' / f'{variant}-{seed}.json', one)
            save(folder / 'mapping.json', {str(i): {'input_chain': c['id'], 'structure_chain': chr(65 + i)}
                                           for i, c in enumerate(manifest['chains'])})
            if target_first:
                # The published Protenix recipe orders the target before the binder.
                # ESMFold2 and the shared construct manifest remain binder-first.
                inputs = json.loads((folder / 'input/protenix.json').read_text())
                inputs[0]['sequences'] = inputs[0]['sequences'][1:] + inputs[0]['sequences'][:1]
                save(folder / 'input/protenix.json', inputs)
                ordered = manifest['chains'][1:] + manifest['chains'][:1]
                save(folder / 'protenix-mapping.json', {str(i): {'input_chain': c['id'], 'structure_chain': chr(65 + i)}
                                                     for i, c in enumerate(ordered)})
        designs.append(record)
    result = {'policy': policy, 'policy_sha256': digest(policy_file),
              'csv_sha256': digest(submission / 'outputs/binders.csv'),
              'target_sha256': digest(target), 'msa_sha256': digest(msa), 'designs': designs,
              'missing_slots': policy['num_designs'] - len(rows),
              'report_present': (submission / 'outputs/report.md').is_file()}
    save(output / 'submission.json', result)
    return result


def prediction_command(root, design, model, seed, policy):
    """One explicit input/seed/sample per job makes artifacts and failures unambiguous."""
    validate_seeds(policy.get('seeds'))
    if type(seed) is not int or model not in MODELS or seed not in policy['seeds'] or not re.fullmatch(r'd\d{3}', design):
        raise ValueError('Unknown evaluation unit')
    folder = Path(root) / design
    destination = folder / model / str(seed) / 'native'
    if model == 'protenix':
        kit, input_name, settings = '/kit/protenix_v2', 'protenix.json', policy['protenix']
        args = ['bash', 'run.sh', 'pred', '--input', str(folder / 'input' / input_name), '--out_dir', str(destination), '--seeds', str(seed)]
    else:
        kit, input_name, settings = '/kit/esmfold2', (f'fast-{seed}.json' if model == 'fast' else f'full_msa-{seed}.json'), policy['esmfold2']
        args = ['bash', 'run.sh', 'pred', '--variant', 'fast' if model == 'fast' else 'full_msa',
                '--input', str(folder / 'input' / input_name), '--out_dir', str(destination), '--seeds', str(seed)]
    for key, value in settings.items():
        args += ['--' + key, str(value).lower() if isinstance(value, bool) else str(value)]
    return 'cd ' + kit + '\n' + shlex.join(args)


def normalize_unit(root, design, model, seed):
    folder = Path(root) / design
    unit = folder / model / str(seed)
    native = unit / 'native'
    paes = list(native.rglob('*full_data_sample_*.json' if model == 'protenix' else '*_pae.npz'))
    structures = list(native.rglob('*.cif'))
    if len(paes) != 1 or len(structures) != 1:
        raise ValueError('Expected exactly one native PAE and structure per seed/sample')
    destination = unit / 'normalized'
    if not destination.exists():
        mapping = folder / 'protenix-mapping.json' if model == 'protenix' else folder / 'mapping.json'
        if not mapping.exists():
            mapping = folder / 'mapping.json'  # Frozen binder-first evaluations.
        normalize(folder / 'input/complex.json', 'protenix' if model == 'protenix' else 'esmfold2',
                  paes[0], structures[0], mapping, destination)
    result = json.loads((destination / 'validation.json').read_text())
    for source, expected in result['source_sha256'].items():
        if digest(source) != expected:
            raise ValueError('Normalized prediction source changed')
    return result


def designed_pose(design, target_sequence, output):
    """Use sequence identity; permit the brief's length rule only for backbone-only binders."""
    chains = protein_chains(design['designed_complex'])
    sequence = design['row']['binder_sequence']
    binders = [c for c, (_, _, s) in chains.items() if s == sequence]
    if not binders:
        binders = [c for c, (_, residues, _) in chains.items() if len(residues) == len(sequence)
                   and all(a.name in ('N', 'CA', 'C', 'O', 'OXT') or a.element == 'H' for r in residues for a in r)]
    if len(binders) != 1:
        raise ValueError('Cannot uniquely identify designed binder by sequence or backbone-only length')
    binder = binders[0]
    # Coordinates may omit residues or retain a deposited point mutation. Identify
    # the target by alignment, without treating a chain's length as its identity.
    from Bio.Align import PairwiseAligner
    aligner = PairwiseAligner(mode='local', match_score=2, mismatch_score=-2,
                             open_gap_score=-5, extend_gap_score=-.2)
    def target_match(sequence):
        if len(sequence) < 20:
            return False
        alignment = aligner.align(target_sequence, sequence)[0]
        matches = sum(target_sequence[i] == sequence[j] for left, right in zip(*alignment.aligned)
                      for i, j in zip(range(*left), range(*right)))
        return matches / len(sequence) >= .9
    targets = [c for c, (_, _, s) in chains.items() if c != binder and target_match(s)]
    if len(targets) != 1:
        raise ValueError('Designed target must have one unambiguous sequence match to the target')
    write_chains([('A', chains[binder][1]), ('B', chains[targets[0]][1])], output)
    return output


def dockq(predicted, designed, log, mapping='AB:AB', use_numbering=False):
    command = [sys.executable, '-m', 'evaluation.dockq_cli', str(predicted), str(designed), '--mapping', mapping]
    if use_numbering:
        native_json = Path(log).with_suffix('.json')
        native_json.unlink(missing_ok=True)
        command += ['--no_align', '--json', str(native_json)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=180)
    Path(log).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError('DockQ execution failed; inspect ' + str(log))
    if use_numbering:
        report = json.loads(native_json.read_text())
        if len(report['best_result']) != 1 or not 0 <= report['GlobalDockQ'] <= 1:
            raise ValueError('Expected one receptor-union DockQ interface')
        return float(report['GlobalDockQ'])
    values = re.findall(r'^\s*DockQ:\s*([0-9.]+)', result.stdout, re.MULTILINE)
    if len(values) != 1 or not 0 <= float(values[0]) <= 1:
        raise ValueError('Expected one two-chain DockQ interface score')
    return float(values[0])


def tm_score(first, second, log):
    result = subprocess.run(['TMalign', str(first), str(second)], capture_output=True, text=True, timeout=180)
    Path(log).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError('TM-align failed; inspect ' + str(log))
    scores = re.findall(r'TM-score=\s*([0-9.]+)', result.stdout)
    lengths = re.findall(r'Length of Structure_[12]:\s*(\d+)', result.stdout)
    if len(scores) != 2 or len(lengths) != 2:
        raise ValueError('Unexpected TM-align output')
    return float(scores[0 if int(lengths[0]) <= int(lengths[1]) else 1])


def grade(root):
    root = Path(root)
    submission = json.loads((root / 'submission.json').read_text())
    policy = submission['policy']
    results, binders, incomplete, undefined = [], [], [], []
    backbone = policy.get('dockq_policy') == poses.POLICY
    if policy.get('dockq_policy') not in (None, poses.POLICY):
        raise ValueError('Unsupported frozen DockQ policy')
    if policy.get('target_copies', 1) > 1:
        reference = policy['target_reference']
        if digest(root / 'target-reference.cif') != reference['sha256']:
            raise ValueError('Frozen reference assembly changed')
    for design in submission['designs']:
        result = {'id': design['id'], 'valid': design['valid'], 'warnings': list(design['warnings'])}
        if not design['valid']:
            result.update(reason=design['reason'], ipsae=0.0, value=0.0)
            results.append(result)
            continue
        folder = root / design['id']
        manifest = json.loads((folder / 'input/complex.json').read_text())
        target = next(c['sequence'] for c in manifest['chains'] if c['role'] == 'target')
        pose = None
        if design.get('designed_complex'):
            try:
                if digest(design['designed_complex']) != design['designed_sha256']:
                    raise ValueError('Designed complex changed after freezing')
                if backbone:
                    pose, evidence = poses.prepare_designed(
                        design, target, policy.get('target_copies', 1),
                        policy.get('target_reference'), root / 'target-reference.cif', folder / 'dockq-designed.pdb')
                    result['designed_pose'] = evidence
                    save(folder / 'dockq-designed.json', evidence)
                else:
                    pose = designed_pose(design, target, folder / 'dockq-designed.pdb')
            except (ValueError, KeyError, OSError, IndexError) as exc:
                result['warnings'].append(str(exc) + '; DockQ is zero')
        best = {}
        for model in MODELS:
            seeds = []
            for seed in policy['seeds']:
                try:
                    normalized = normalize_unit(root, design['id'], model, seed)
                    seeds.append({'seed': seed, 'ipsae': normalized['ipsae_min']})
                except (ValueError, OSError, KeyError) as exc:
                    incomplete.append({'design': design['id'], 'model': model, 'seed': seed, 'error': str(exc)})
            if seeds:
                selected = dict(max(seeds, key=lambda row: (row['ipsae'], -row['seed'])))
                selected['seeds'] = seeds
                normalized = folder / model / str(selected['seed']) / 'normalized'
                selected['structure'] = str(normalized / 'structure.cif')
                if pose:
                    validation = json.loads((normalized / 'validation.json').read_text())
                    chains = {v['input_chain']: v['structure_chain'] for v in validation['mapping'].values()}
                    if backbone:
                        if result['designed_pose']['atom_pairs_lt_5A'] == 0:
                            selected.update(dockq=None, dockq_status='undefined_no_native_backbone_contact')
                            undefined.append({'design': design['id'], 'model': model, 'seed': selected['seed']})
                        else:
                            variants = []
                            for predicted, permutation in poses.predicted_permutations(
                                    normalized / 'structure.cif', manifest, validation['mapping'], folder / (model + '-dockq')):
                                value = dockq(predicted, pose, predicted.with_suffix('.log'), use_numbering=True)
                                variants.append({'target_permutation': permutation, 'dockq': value})
                            chosen = max(variants, key=lambda v: v['dockq'])
                            selected.update(dockq=round(chosen['dockq'], 3), dockq_status='scored',
                                            dockq_target_permutation=chosen['target_permutation'], dockq_mappings=variants)
                    else:
                        selected['dockq'] = dockq(normalized / 'structure.pdb', pose, folder / (model + '-dockq.log'),
                                                 mapping=chains['A'] + chains['B'] + ':AB')
                else:
                    selected['dockq'] = 0.0
                    selected['dockq_status'] = 'missing_or_invalid_design_pose'
                best[model] = selected
        result['models'] = best
        result['ipsae'] = sum(x['ipsae'] for x in best.values()) / 3 if len(best) == 3 else None
        result['value'] = ((4 * result['ipsae'] + sum(x['dockq'] for x in best.values()) / 3) / 5
                           if len(best) == 3 and all(x['dockq'] is not None for x in best.values()) else None)
        diversity_structure = best.get('full', best.get('fast'))
        if diversity_structure:
            path = folder / 'diversity-binder.pdb'
            chains = protein_chains(diversity_structure['structure'])
            validation = json.loads((Path(diversity_structure['structure']).parent / 'validation.json').read_text())
            binder_input = next(c['id'] for c in manifest['chains'] if c['role'] == 'binder')
            binder_chain = next(v['structure_chain'] for v in validation['mapping'].values() if v['input_chain'] == binder_input)
            write_chains([('A', chains[binder_chain][1])], path)
            binders.append((design['id'], path))
        results.append(result)
    similarities, pairs = float(len(binders)), []
    for i, (first, path) in enumerate(binders):
        for second, other in binders[i + 1:]:
            tm = tm_score(path, other, root / f'{first}-{second}-tm.log')
            if not math.isfinite(tm) or not 0 <= tm <= 1:
                raise ValueError('Invalid TM-score')
            similarity = max(0, (tm - .7) / .3)
            similarities += 2 * similarity
            pairs.append({'first': first, 'second': second, 'tm_shorter': tm, 'similarity': similarity})
    effective = len(binders)**2 / similarities if similarities else 0.0
    diversity = min(1, effective / policy['diversity_denominator'])
    predictions_complete = not incomplete
    complete = predictions_complete and not undefined
    quality = sum(x['value'] or 0 for x in results) / policy['num_designs'] if complete else None
    scores = sorted(x['ipsae'] for x in results if x['ipsae'] is not None and x['valid'])
    import statistics
    report = {'status': 'complete' if complete else 'incomplete', 'policy': policy,
              'submission_sha256': submission['csv_sha256'], 'designs': results, 'missing_predictions': incomplete,
              'undefined_dockq': undefined, 'predictions_complete': predictions_complete,
              'missing_submission_slots': submission['missing_slots'], 'pairwise_tm': pairs,
              'effective_designs': effective, 'diversity_factor': diversity,
              'quality': quality, 'prompt_score': quality * diversity if complete else None,
              'report_ipsae_median': statistics.median(scores) if predictions_complete and scores else None,
              'report_ipsae_max': max(scores) if predictions_complete and scores else None,
              'report_ipsae_design_count': len(scores) if predictions_complete else None,
              'report_ipsae_scope': 'Valid submitted designs; invalid/missing slots still contribute zero to prompt quality',
              'limits': 'Predicted confidence only. De novo provenance/known-binder similarity require review; no experimental binding claim.'}
    save(root / 'scores.json', report)
    (root / 'scores.md').write_text(f"# Open Binder Design evaluation\n\nStatus: {report['status']}\n\n"
        f"Prompt score: {report['prompt_score']}\n\nMedian / maximum ipSAE: {report['report_ipsae_median']} / {report['report_ipsae_max']}\n\n"
        f"Effective designs: {effective}; diversity factor: {diversity}.\n\n"
        f"Undefined DockQ units: {len(undefined)}; missing prediction units: {len(incomplete)}; missing submission slots: {submission['missing_slots']}.\n\n"
        "See scores.json for every seed, selected structures, diagnostics, policy and limitations.\n")
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest='operation', required=True)
    a = commands.add_parser('prepare')
    for name in ('submission', 'output', 'policy', 'target', 'msa'):
        a.add_argument(name)
    a = commands.add_parser('grade'); a.add_argument('output')
    a = commands.add_parser('normalize')
    for name in ('output', 'design', 'model'):
        a.add_argument(name)
    a.add_argument('seed', type=int)
    a = p.parse_args()
    if a.operation == 'prepare':
        prepare_submission(a.submission, a.output, a.policy, a.target, a.msa)
    elif a.operation == 'normalize':
        normalize_unit(a.output, a.design, a.model, a.seed)
    else:
        result = grade(a.output)
        print('Evaluation:', result['status'])
        sys.exit(0 if result['status'] == 'complete' else 2)


if __name__ == '__main__':
    main()
