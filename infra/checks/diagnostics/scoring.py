"""CPU integration smoke of submission -> 75 synthetic outputs -> normalization -> native DockQ/TM-align -> score."""
import argparse
import copy
import csv
import json
from pathlib import Path
import time

import numpy as np
from Bio.PDB import MMCIFIO, PDBParser
from Bio.SeqUtils import seq3

from evaluation.grade import (COLUMNS, dockq, grade, prepare_submission, protein_chains,
                                       save, tm_score, write_chains)
from evaluation.prediction_io import normalize


def control(root, fixture=Path(__file__).parents[1] / 'fixtures/evaluation/1BRS-CF.pdb', residues='ACDEF'):
    """Labelled sequence variants shared by offline and native CPU grading checks."""
    submission = root / 'submission'
    outputs = submission / 'outputs'
    outputs.mkdir(parents=True)
    original = PDBParser(QUIET=True).get_structure('native', str(fixture))
    chains = protein_chains(fixture)
    target = chains['B'][2]
    (root / 'target.fasta').write_text('>CPU-smoke-barnase\n' + target + '\n')
    (root / 'target.a3m').write_text('>CPU-smoke-barnase\n' + target + '\n')
    structures = {}
    rows = []
    for number, residue in enumerate(residues, 1):
        name = f'd{number:03d}'
        structure = copy.deepcopy(original)
        next(structure[0]['A'].get_residues()).resname = seq3(residue).upper()
        sequence = residue + chains['A'][2][1:]
        writer = MMCIFIO(); writer.set_structure(structure)
        writer.save(str(outputs / (name + '.cif')))
        structures[name] = structure
        rows.append(dict(zip(COLUMNS, [sequence, 'synthetic CPU fixture', 'barnase', 'not a prediction', '/workspace/outputs/' + name + '.cif'])))
    with (outputs / 'binders.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS); writer.writeheader(); writer.writerows(rows)
    (outputs / 'report.md').write_text('CPU integration smoke; synthetic PAE, not a scientific campaign.\n')
    return chains, structures


def assembly_control(root, copies, native=False):
    """Synthetic repeated barnase chains exercise unions/symmetry; no biological design claim."""
    from evaluation import grade as grader, poses
    from Bio.PDB import Structure, Model
    from infra.inputs.config import evaluation_policy
    root.mkdir(parents=True)
    chains, structures = control(root)
    outputs = root / 'submission/outputs'
    rows = list(csv.DictReader((outputs / 'binders.csv').open()))[:1]
    with (outputs / 'binders.csv').open('w') as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS); writer.writeheader(); writer.writerows(rows)
    pose = structures['d001']
    for index in range(1, copies):
        chain = copy.deepcopy(pose[0]['B']); chain.id = chr(66 + index)
        angle = 2 * np.pi * index / copies
        symmetry = np.array([[np.cos(angle), -np.sin(angle), 0.],
                             [np.sin(angle), np.cos(angle), 0.], [0., 0., 1.]])
        for atom in chain.get_atoms():
            atom.coord = atom.coord @ symmetry
        pose[0].add(chain)
    writer = MMCIFIO(); writer.set_structure(pose); writer.save(str(outputs / 'd001.cif'))
    reference_pose = copy.deepcopy(pose); reference_pose[0].detach_child('A')
    writer.set_structure(reference_pose); writer.save(str(root / 'reference.cif'))
    # MMCIFIO assigns fresh label_asym_id A/B/C after removal of the binder.
    reference = {'file': 'reference.cif', 'sha256': grader.digest(root / 'reference.cif'),
                 'chains': [chr(65 + i) for i in range(copies)], 'purpose': 'synthetic repeated barnase control'}
    policy = {**evaluation_policy(), 'target': 'synthetic repeated barnase control', 'target_copies': copies,
              'target_reference': reference, 'num_designs': 1, 'seeds': [4, 3, 2, 1, 0]}
    save(root / 'policy.json', policy)
    evaluated = root / 'evaluation'
    prepare_submission(outputs.parent, evaluated, root / 'policy.json', root / 'target.fasta', root / 'target.a3m')
    for model in policy['models']:
        order = list(pose[0].child_dict)
        if model == 'protenix':
            order = order[1:] + order[:1]
        # Swap target copies in output coordinates while retaining their explicit sequence/token identity.
        target_positions = [i for i, c in enumerate(order) if c != 'A']
        order[target_positions[0]], order[target_positions[-1]] = order[target_positions[-1]], order[target_positions[0]]
        predicted = Structure.Structure('control'); predicted.add(Model.Model(0))
        for index, name in enumerate(order):
            chain = copy.deepcopy(pose[0][name]); chain.id = chr(65 + index); predicted[0].add(chain)
        asym = np.repeat(range(copies + 1), [len(list(pose[0][c].get_residues())) for c in order])
        pae = np.zeros((len(asym), len(asym)))
        for seed in policy['seeds']:
            dest = evaluated / f'd001/{model}/{seed}/native'; dest.mkdir(parents=True)
            writer.set_structure(predicted); writer.save(str(dest / 'sample.cif'))
            if model == 'protenix':
                save(dest / 'sample_full_data_sample_0.json', {'token_pair_pae': pae.tolist(),
                    'token_asym_id': asym.tolist(), 'atom_to_token_idx': list(range(len(asym)))})
            else:
                np.savez(dest / 'sample_pae.npz', pae=pae, asym_id=asym, mol_type=np.zeros(len(asym), dtype=int))
    report = grader.grade(evaluated)
    assert report['status'] == 'complete' and report['report_ipsae_median'] == 1
    assert abs(report['prompt_score'] - 1 / 15) < 1e-6
    for model in report['designs'][0]['models'].values():
        assert model['seed'] == 0 and model['dockq'] == 1
        assert len(model['dockq_mappings']) == (2 if copies == 2 else 6)
        if native:
            assert min(m['dockq'] for m in model['dockq_mappings']) < .99
    assert protein_chains(evaluated / 'd001/diversity-binder.pdb')['A'][2] == rows[0]['binder_sequence']
    for model in policy['models']:
        validation = json.loads((evaluated / f'd001/{model}/0/normalized/validation.json').read_text())
        assert validation['binder_scores']['A']['target_tokens'] == copies * len(chains['B'][2])
    saved = json.loads((evaluated / 'submission.json').read_text())
    design = saved['designs'][0]
    original = Path(design['designed_complex']).read_bytes()
    partial = copy.deepcopy(pose)
    for index in range(1, copies):
        partial[0].detach_child(chr(66 + index))
    # Missing terminal coordinates must keep construct positions across receptor boundaries.
    for residue in list(partial[0]['B'])[:5] + list(partial[0]['B'])[-5:]:
        partial[0]['B'].detach_child(residue.id)
    # A global rigid transform tests reference superposition, including its row-vector convention.
    rotation = np.array([[0., -1., 0.], [1., 0., 0.], [0., 0., 1.]])
    for atom in partial.get_atoms():
        atom.transform(rotation, np.array([11., 23., 37.]))
    writer.set_structure(partial); writer.save(design['designed_complex'])
    design['designed_sha256'] = grader.digest(design['designed_complex']); save(evaluated / 'submission.json', saved)
    partial_report = grader.grade(evaluated)
    evidence = partial_report['designs'][0]['designed_pose']
    assert evidence['target_chains_from_reference'] == copies - 1 and evidence['reference_fit_rmsd_ca'] < .002
    assert partial_report['designs'][0]['value'] == 1
    binder, targets, provenance = poses.designed_assembly(design, chains['B'][2], copies, reference, root / 'reference.cif')
    retained = { (r.id[1], a.name): a.coord for r in binder for a in r }
    source_atoms = { (r.id[1], a.name): a.coord for r in protein_chains(design['designed_complex'])['A'][1]
                    for a in r if a.name in poses.BACKBONE }
    # The fixture has native numbering; compare coordinate order to avoid assuming its start index.
    assert np.array_equal(list(retained.values()), list(source_atoms.values()))
    if native:
        assert all(m['dockq'] == 1 for m in partial_report['designs'][0]['models'].values())
    # No native binder-backbone contact: keep confidence, withhold combined score, never coerce to zero.
    for atom in partial[0]['A'].get_atoms():
        atom.coord += np.array([1000., 0., 0.])
    writer.set_structure(partial); writer.save(design['designed_complex'])
    design['designed_sha256'] = grader.digest(design['designed_complex']); save(evaluated / 'submission.json', saved)
    undefined = grader.grade(evaluated)
    assert undefined['status'] == 'incomplete' and undefined['predictions_complete']
    assert len(undefined['undefined_dockq']) == 3 and undefined['prompt_score'] is None
    assert undefined['report_ipsae_median'] == 1 and not undefined['missing_predictions']
    assert undefined['designs'][0]['value'] is None
    Path(design['designed_complex']).write_bytes(original)
    design['designed_sha256'] = grader.digest(design['designed_complex']); save(evaluated / 'submission.json', saved)
    # Corrupt trusted reference must fail, not penalize a scientific submission with DockQ zero.
    (evaluated / 'target-reference.cif').write_text('corrupted control')
    try:
        grader.grade(evaluated)
    except ValueError as exc:
        assert 'reference assembly changed' in str(exc)
    else:
        raise AssertionError('Corrupt fixed reference accepted')
    save(root / 'assembly-evidence.json', {'purpose': 'Synthetic CPU control, not a scientific design',
        'target_copies': copies, 'prediction_units': 15, 'native_dockq': native,
        'explicit_token_mapping_and_union_ipsae': 'passed', 'symmetry': 'passed',
        'reference_fit_rmsd_ca': evidence['reference_fit_rmsd_ca'], 'binder_coordinates': 'unchanged',
        'no_native_contact': 'null DockQ; confidence retained; combined score withheld',
        'reference_integrity': 'rejected corruption'})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output', type=Path)
    p.add_argument('--fixture', type=Path, default=Path('infra/checks/fixtures/evaluation/1BRS-CF.pdb'))
    args = p.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    chains, structures = control(root, args.fixture)
    outputs = root / 'submission/outputs'
    from infra.inputs.config import evaluation_policy
    policy = evaluation_policy()
    # Nonconsecutive, unsorted control seeds exercise the full supported range.
    policy['seeds'] = [4294967295, 104729, 4000000000, 17, 8675309]
    policy['seed_generation'] = 'fixed_cpu_control'
    policy['num_designs'] = 5
    policy['name'] = 'CPU-smoke-synthetic-PAE-not-TREM2'
    policy['target'] = 'Experimental barnase/barstar coordinates with synthetic sequence variants'
    save(root / 'policy.json', policy)
    evaluation = root / 'evaluation'
    prepare_submission(root / 'submission', evaluation, root / 'policy.json', root / 'target.fasta', root / 'target.a3m')
    first_input = json.loads((evaluation / 'd001/input/protenix.json').read_text())[0]['sequences']
    assert first_input[0]['proteinChain']['sequence'] == chains['B'][2]
    assert first_input[1]['proteinChain']['sequence'] == protein_chains(outputs / 'd001.cif')['A'][2]
    # A saved legacy policy must still prepare binder-first Protenix inputs.
    legacy_policy = {k: v for k, v in policy.items() if k != 'protenix_target_first'}
    save(root / 'legacy-policy.json', legacy_policy)
    legacy = root / 'legacy-evaluation'
    prepare_submission(root / 'submission', legacy, root / 'legacy-policy.json', root / 'target.fasta', root / 'target.a3m')
    legacy_input = json.loads((legacy / 'd001/input/protenix.json').read_text())[0]['sequences']
    assert legacy_input[0]['proteinChain']['sequence'] == protein_chains(outputs / 'd001.cif')['A'][2]
    assert not (legacy / 'd001/protenix-mapping.json').exists()
    for name, structure in structures.items():
        for model in policy['models']:
            native_structure = copy.deepcopy(structure)
            order = ('A', 'B')
            if model == 'protenix' and policy.get('protenix_target_first'):
                order = ('B', 'A')
                binder, receptor = native_structure[0]['A'], native_structure[0]['B']
                native_structure[0].detach_child('A'); native_structure[0].detach_child('B')
                receptor.id, binder.id = 'A', 'B'
                native_structure[0].add(receptor); native_structure[0].add(binder)
            lengths = [len(chains[c][1]) for c in order]
            asym = np.repeat([0, 1], lengths)
            for position, seed in enumerate(policy['seeds']):
                destination = evaluation / name / model / str(seed) / 'native'
                destination.mkdir(parents=True)
                writer = MMCIFIO(); writer.set_structure(native_structure); writer.save(str(destination / 'sample.cif'))
                confidence = {'fast': [9, 7, 0, 0, 0], 'full': [0, 3, 5, 7, 9], 'protenix': [9, 7, 5, 3, 0]}[model][position]
                pae = np.full((sum(lengths), sum(lengths)), confidence, dtype=float)
                if model == 'protenix':
                    save(destination / 'sample_full_data_sample_0.json', {'token_pair_pae': pae.tolist(),
                        'token_asym_id': asym.tolist(), 'atom_to_token_idx': list(range(sum(lengths)))})
                else:
                    np.savez(destination / 'sample_pae.npz', pae=pae, asym_id=asym, mol_type=np.zeros(sum(lengths), dtype=int))
    started = time.monotonic()
    result = grade(evaluation)
    grade_seconds = time.monotonic() - started
    assert result['status'] == 'complete' and not result['missing_predictions']
    assert result['report_ipsae_median'] == result['report_ipsae_max'] == 1
    assert abs(result['effective_designs'] - 1) < 1e-6
    assert abs(result['prompt_score'] - 1 / 15) < 1e-5
    for design in result['designs']:
        assert {m: x['seed'] for m, x in design['models'].items()} == {'fast': 17, 'full': 4294967295, 'protenix': 8675309}
        assert all(abs(x['dockq'] - 1) < 1e-4 for x in design['models'].values())
    validation = json.loads((evaluation / 'd001/protenix/8675309/normalized/validation.json').read_text())
    assert validation['mapping']['0'] == {'input_chain': 'B', 'structure_chain': 'A'}
    assert validation['mapping']['1'] == {'input_chain': 'A', 'structure_chain': 'B'}
    # Native DockQ must distinguish a changed interface, not just pass self-comparison.
    moved = copy.deepcopy(structures['d001'])
    for atom in moved[0]['A'].get_atoms():
        atom.coord += np.array([50., 0., 0.])
    writer = MMCIFIO(); writer.set_structure(moved); writer.save(str(root / 'moved.cif'))
    changed = dockq(root / 'moved.cif', outputs / 'd001.cif', root / 'moved-dockq.log')
    assert changed < .5
    # Unequal lengths distinguish shorter-chain normalization from the other score.
    write_chains([('A', chains['A'][1])], root / 'long-binder.pdb')
    write_chains([('A', chains['A'][1][:60])], root / 'short-binder.pdb')
    shorter = tm_score(root / 'long-binder.pdb', root / 'short-binder.pdb', root / 'shorter-tm.log')
    assert abs(shorter - 1) < 1e-5
    # Reject a wrong identity map using real mmCIF/PAE files.
    mapping = {'0': {'input_chain': 'B', 'structure_chain': 'A'}, '1': {'input_chain': 'A', 'structure_chain': 'B'}}
    save(root / 'wrong-map.json', mapping)
    native = evaluation / 'd001/fast/4294967295/native'
    try:
        normalize(evaluation / 'd001/input/complex.json', 'esmfold2', native / 'sample_pae.npz',
                  native / 'sample.cif', root / 'wrong-map.json', root / 'invalid-normalization')
    except ValueError:
        pass
    else:
        raise AssertionError('Wrong mapping accepted')
    # A missing prediction remains missing, even when other seeds score perfectly.
    missing = evaluation / 'd005/protenix/17/native/sample_full_data_sample_0.json'
    saved = missing.read_bytes(); missing.unlink()
    partial = grade(evaluation)
    assert partial['status'] == 'incomplete' and partial['prompt_score'] is None
    assert len(partial['missing_predictions']) == 1
    missing.write_bytes(saved)
    grade(evaluation)
    save(root / 'evidence.json', {'purpose': 'CPU integration only; synthetic predictions', 'prediction_units': 75,
        'normalization': 'passed', 'best_seed_and_tie_break': 'passed', 'native_dockq': 'passed',
        'perturbed_dockq': changed, 'native_tm_diversity': 'passed', 'wrong_mapping': 'rejected',
        'shorter_chain_tm': shorter, 'protenix_target_first_and_dockq': 'passed',
        'legacy_binder_first_inputs': 'passed',
        'missing_prediction': 'aggregate withheld', 'prompt_score': result['prompt_score'],
        'first_grade_seconds': grade_seconds})
    for copies in (2, 3):
        assembly_control(root / f'assembly-{copies}', copies, native=True)
    print('CPU evaluator integration passed:', root / 'evidence.json')


if __name__ == '__main__':
    main()
