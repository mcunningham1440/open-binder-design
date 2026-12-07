"""Protein pose preparation for binder-backbone DockQ against a target assembly."""
import copy
import hashlib
import itertools
from pathlib import Path

import numpy as np

BACKBONE = {"N", "CA", "C", "O"}
POLICY = "binder_backbone_target_union_v1"


def protein_chains(path):
    from Bio.PDB import MMCIFParser, PDBParser
    from Bio.PDB.PDBExceptions import PDBConstructionException, PDBException
    from Bio.SeqUtils import seq1
    parser = PDBParser(QUIET=True) if Path(path).suffix.lower() == '.pdb' else MMCIFParser(QUIET=True, auth_chains=False)
    try:
        structure = parser.get_structure('pose', str(path))
    except (PDBConstructionException, PDBException) as exc:
        raise ValueError('Unreadable protein coordinates: ' + str(path)) from exc
    chains = {}
    for chain in structure[0]:
        residues = [r for r in chain if r.id[0] == ' ' and 'CA' in r]
        if residues:
            chains[chain.id] = (chain, residues, ''.join(seq1(r.resname, undef_code='X') for r in residues))
    return chains


def write_chains(chains, path):
    from Bio.PDB import PDBIO, Structure, Model, Chain
    result = Structure.Structure('graded')
    result.add(Model.Model(0))
    for name, residues in chains:
        chain = Chain.Chain(name)
        result[0].add(chain)
        for index, original in enumerate(residues, 1):
            residue = original.copy()
            residue.detach_parent()
            residue.id = (' ', index, ' ')
            chain.add(residue)
    writer = PDBIO()
    writer.set_structure(result)
    writer.save(str(path))


def residue_map(sequence, observed):
    """Map observed residues to one-based construct positions, tolerating mutations."""
    from Bio.Align import PairwiseAligner
    if sequence == observed:
        return list(range(1, len(sequence) + 1))
    if len(observed) < 20:
        raise ValueError('Target coordinate fragment is too short to identify')
    aligner = PairwiseAligner(mode='local', match_score=2, mismatch_score=-2,
                             open_gap_score=-5, extend_gap_score=-.2)
    alignments = aligner.align(sequence, observed)
    alignment = alignments[0]
    if len(alignments) > 1 and not np.array_equal(alignment.aligned, alignments[1].aligned):
        raise ValueError('Ambiguous target residue alignment')
    mapping = {}
    for left, right in zip(*alignment.aligned):
        mapping.update({j: i + 1 for i, j in zip(range(*left), range(*right))})
    matches = sum(sequence[i - 1] == observed[j] for j, i in mapping.items())
    if matches / len(observed) < .9:
        raise ValueError('Target coordinates do not match the canonical construct')
    # Tags outside the construct are discarded; never substitute positions by atom count.
    return [mapping.get(j) for j in range(len(observed))]


def numbered(residues, positions, backbone=False):
    result = []
    for original, position in zip(residues, positions):
        if position is None:
            continue
        residue = original.copy()
        residue.detach_parent()
        residue.id = (' ', position, ' ')
        for atom in list(residue):
            if atom.element in ('H', 'D') or (backbone and atom.name not in BACKBONE):
                residue.detach_child(atom.id)
        if any(not np.isfinite(atom.coord).all() for atom in residue):
            raise ValueError('Protein coordinates must be finite')
        if not len(residue) or 'CA' not in residue:
            raise ValueError('Each scored protein residue must contain a C-alpha atom')
        result.append(residue)
    return result


def write_numbered(chains, path):
    from Bio.PDB import PDBIO, Structure, Model, Chain
    structure = Structure.Structure('dockq')
    structure.add(Model.Model(0))
    for name, residues in chains:
        chain = Chain.Chain(name)
        structure[0].add(chain)
        for residue in residues:
            chain.add(copy.deepcopy(residue))
    writer = PDBIO(); writer.set_structure(structure); writer.save(str(path))


def reference_chains(path, reference, sequence):
    if hashlib.sha256(Path(path).read_bytes()).hexdigest() != reference['sha256']:
        raise ValueError('Fixed target reference checksum mismatch')
    chains = protein_chains(path)
    return [numbered(chains[c][1], residue_map(sequence, chains[c][2])) for c in reference['chains']]


def contact_counts(binder, targets):
    """Uniform heavy-atom diagnostic, not evidence of experimental binding."""
    receptor = np.array([a.coord for chain in targets for r in chain for a in r])
    contacts, clashes = 0, 0
    for residue in binder:
        distances = np.linalg.norm(np.array([a.coord for a in residue])[:, None] - receptor[None], axis=-1)
        contacts += int(np.count_nonzero(distances < 5.0))
        clashes += int(np.count_nonzero(distances < 2.2))
    return {'atom_pairs_lt_5A': contacts, 'atom_pairs_lt_2p2A': clashes}


def designed_assembly(design, sequence, copies, reference=None, reference_path=None):
    chains = protein_chains(design['designed_complex'])
    # Non-protein polymers/cofactors are outside this evaluator's reviewed scope.
    for chain, _, _ in chains.values():
        for residue in chain.get_parent().get_residues():
            if residue.id[0] != ' ' and residue.resname not in ('HOH', 'WAT', 'DOD'):
                raise ValueError('Designed complex contains non-protein components')
        break
    binder_sequence = design['row']['binder_sequence']
    candidates = [c for c, (_, _, s) in chains.items() if s == binder_sequence]
    if not candidates:
        candidates = [c for c, (_, rs, _) in chains.items() if len(rs) == len(binder_sequence)
                      and all(a.name in BACKBONE | {'OXT'} or a.element in ('H', 'D') for r in rs for a in r)]
    if len(candidates) != 1:
        raise ValueError('Cannot uniquely identify designed binder by sequence or backbone-only length')
    binder_id = candidates[0]
    binder = numbered(chains[binder_id][1], range(1, len(binder_sequence) + 1), backbone=True)
    # Thread the submitted sequence onto a same-length backbone without moving atoms.
    from Bio.SeqUtils import seq3
    for residue, aa in zip(binder, binder_sequence):
        residue.resname = seq3(aa).upper()
    targets, sources = [], []
    for chain, (_, residues, observed) in chains.items():
        if chain != binder_id:
            targets.append(numbered(residues, residue_map(sequence, observed)))
            sources.append({'source': 'design', 'chain': chain})
    if not 1 <= len(targets) <= copies:
        raise ValueError('Designed target has an invalid number of physical chains')
    evidence = {'binder_source_chain': binder_id, 'binder_coordinates': 'unchanged design backbone',
                'target_chains_from_design': len(targets), 'target_chains_from_reference': copies - len(targets)}
    if len(targets) < copies:
        if reference is None or reference_path is None:
            raise ValueError('Missing fixed reference for incomplete target assembly')
        refs = reference_chains(reference_path, reference, sequence)
        if len(refs) != copies:
            raise ValueError('Reference copy count differs from frozen construct')
        from Bio.SVDSuperimposer import SVDSuperimposer
        fits = []
        # Fit only target C-alpha atoms. Neither binder coordinates nor prediction scores choose the fit.
        for assignment in itertools.permutations(range(copies), len(targets)):
            fixed, moving = [], []
            for target, ref_index in zip(targets, assignment):
                reference_by_pos = {r.id[1]: r for r in refs[ref_index]}
                for r in target:
                    if r.id[1] in reference_by_pos:
                        fixed.append(r['CA'].coord)
                        moving.append(reference_by_pos[r.id[1]]['CA'].coord)
            if len(fixed) < 20 or np.linalg.matrix_rank(np.array(moving) - np.mean(moving, axis=0)) < 2:
                continue
            fit = SVDSuperimposer(); fit.set(np.array(fixed), np.array(moving)); fit.run()
            fits.append((fit.get_rms(), assignment, fit.get_rotran(), len(fixed)))
        if not fits:
            raise ValueError('Insufficient target coordinates for reference assembly fit')
        rms, assignment, (rotation, translation), count = min(fits, key=lambda x: (x[0], x[1]))
        for index in range(copies):
            if index not in assignment:
                added = copy.deepcopy(refs[index])
                for r in added:
                    for atom in r:
                        atom.transform(rotation, translation)
                targets.append(added)
                sources.append({'source': 'reference', 'chain': reference['chains'][index]})
        evidence.update(reference=reference, reference_fit_rmsd_ca=float(rms), reference_fit_atoms=count,
                        reference_assignment=list(assignment), rotation=rotation.tolist(), translation=translation.tolist())
    evidence.update(target_chain_sources=sources,
                    target_construct_positions=[[r.id[1] for r in rs] for rs in targets],
                    **contact_counts(binder, targets))
    return binder, targets, evidence


def union_pose(binder, targets, length, path):
    receptor = []
    for index, residues in enumerate(targets):
        for original in residues:
            residue = original.copy()
            residue.id = (' ', index * length + original.id[1], ' ')
            receptor.append(residue)
    write_numbered([('A', binder), ('B', receptor)], path)
    return path


def prepare_designed(design, sequence, copies, reference, reference_path, output):
    """Prepare and diagnose the exact rounded receptor-union PDB used by DockQ."""
    binder, targets, evidence = designed_assembly(design, sequence, copies, reference, reference_path)
    path = union_pose(binder, targets, len(sequence), output)
    chains = protein_chains(path)
    evidence.update(contact_counts(chains['A'][1], [chains['B'][1]]))
    evidence['contact_coordinate_precision'] = 'DockQ input PDB, 0.001 A'
    return path, evidence


def predicted_permutations(structure, manifest, mapping, output):
    """Use validated predictor chain identities, then enumerate equivalent target copies."""
    chains = protein_chains(structure)
    by_input = {v['input_chain']: v['structure_chain'] for v in mapping.values()}
    targets, binder = [], None
    for entry in manifest['chains']:
        _, residues, sequence = chains[by_input[entry['id']]]
        if sequence != entry['sequence']:
            raise ValueError('Validated prediction chain sequence changed')
        rs = numbered(residues, range(1, len(sequence) + 1), backbone=entry['role'] == 'binder')
        if entry['role'] == 'binder':
            if binder is not None:
                raise ValueError('Final evaluator requires exactly one binder')
            binder = rs
        else:
            targets.append(rs)
    if binder is None or not targets:
        raise ValueError('Missing binder or target in prediction')
    target_sequences = {c['sequence'] for c in manifest['chains'] if c['role'] == 'target'}
    if len(target_sequences) != 1:
        raise ValueError('Only reviewed homo-oligomer target symmetry is supported')
    for number, permutation in enumerate(itertools.permutations(range(len(targets)))):
        path = Path(str(output) + f'-{number}.pdb')
        union_pose(binder, [targets[i] for i in permutation], len(next(iter(target_sequences))), path)
        yield path, list(permutation)
