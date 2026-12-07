"""Sequence/contact records for explicitly unselected protein predictions.

Unsupported or ambiguous structures raise ValueError; callers must keep their
original bytes. This does not reconstruct PAE or discarded all-atom coordinates.
"""
import json

import numpy as np
from Bio.PDB import FastMMCIFParser, NeighborSearch, PDBParser
from Bio.PDB.MMCIF2Dict import MMCIF2Dict

AA = dict(zip('ALA ARG ASN ASP CYS GLN GLU GLY HIS ILE LEU LYS MET PHE PRO SER THR TRP TYR VAL'.split(),
              'ARNDCQEGHILKMFPSTWYV'))
BACKBONE = {'N', 'CA', 'C', 'O'}


def chains(path):
    result = {}
    if path.suffix.lower() == '.cif':
        data = MMCIF2Dict(str(path))
        fields = ['group_PDB', 'label_atom_id', 'label_alt_id', 'label_comp_id', 'label_asym_id',
                  'label_seq_id', 'Cartn_x', 'Cartn_y', 'Cartn_z', 'type_symbol', 'pdbx_PDB_model_num']
        rows = zip(*(data['_atom_site.' + k] for k in fields), strict=True)
        for group, atom, alt, aa, chain, residue, x, y, z, element, model in rows:
            if group != 'ATOM' or model != '1' or aa not in AA or alt not in ('.', '?'):
                raise ValueError('Unsupported CIF atom/residue/model/alternate location')
            if element in ('H', 'D'):
                continue
            entry = result.setdefault(chain, {}).setdefault(int(residue), {'aa': AA[aa], 'atoms': {}})
            if atom in entry['atoms'] or entry['aa'] != AA[aa]:
                raise ValueError('Ambiguous residue')
            entry['atoms'][atom] = [float(x), float(y), float(z)]
        if any(list(rs) != list(range(1, len(rs) + 1)) for rs in result.values()):
            raise ValueError('Noncontiguous predictor residue labels')
    else:
        for line in path.read_text().splitlines():
            if line.startswith('ENDMDL'):
                break
            if line.startswith('HETATM'):
                raise ValueError('Non-protein source pose')
            if not line.startswith('ATOM  '):
                continue
            aa, atom, alt = line[17:20], line[12:16].strip(), line[16]
            if aa not in AA or alt not in ' A':
                raise ValueError('Unsupported PDB residue/alternate location')
            element = line[76:78].strip() or atom[0]
            if element in ('H', 'D'):
                continue
            entry = result.setdefault(line[21], {}).setdefault(line[22:27], {'aa': AA[aa], 'atoms': {}})
            if atom in entry['atoms'] or entry['aa'] != AA[aa]:
                raise ValueError('Ambiguous residue')
            entry['atoms'][atom] = [float(line[i:i + 8]) for i in (30, 38, 46)]
    if any('CA' not in r['atoms'] for rs in result.values() for r in rs.values()):
        raise ValueError('Missing C-alpha')
    return result


def distances(target, binder, backbone=False):
    coordinates = np.array([v for r in binder for k, v in r['atoms'].items() if not backbone or k in BACKBONE])
    return [float(np.sqrt(np.min(np.sum((np.array(list(r['atoms'].values()))[:, None] - coordinates[None])**2,
                                       axis=2)))) for r in target]


def summarize(path, binder_sequence, target_sequence, canonical_start, accession):
    parsed = chains(path)
    sequences = {c: ''.join(r['aa'] for r in rs.values()) for c, rs in parsed.items()}
    binders = [c for c, seq in sequences.items() if seq == binder_sequence]
    targets = [c for c, seq in sequences.items() if len(seq) >= 20 and target_sequence.count(seq) == 1 and c not in binders]
    if len(parsed) != 2 or len(binders) != 1 or len(targets) != 1:
        raise ValueError('Sequences do not identify exactly one binder and target chain')
    bc, tc = binders[0], targets[0]
    tr, br = list(parsed[tc].values()), list(parsed[bc].values())
    start = canonical_start + target_sequence.index(sequences[tc])
    positions = list(range(start, start + len(tr)))
    tca, bca = (np.array([r['atoms']['CA'] for r in rs]) for rs in (tr, br))
    ca = np.sqrt(((tca[:, None] - bca[None])**2).sum(axis=2).min(axis=1)).tolist()
    heavy, backbone = distances(tr, br), distances(tr, br, backbone=True)
    result = dict(schema=1, binder_sequence=binder_sequence, target=accession,
                  target_sequence=sequences[tc], target_canonical_residues=positions,
                  target_chain=tc, binder_chain=bc, target_ca=tca.tolist(), binder_ca=bca.tolist(),
                  ca_minimum_distance=ca, heavy_minimum_distance=heavy,
                  binder_backbone_to_target_heavy_minimum_distance=backbone)
    # Verify independently against Bio.PDB's structure objects/neighbor search.
    parser = FastMMCIFParser(QUIET=True, auth_chains=False, auth_residues=False) if path.suffix.lower() == '.cif' else PDBParser(QUIET=True)
    model = parser.get_structure('retention', path)[0]
    if {c.id: ''.join(AA[r.resname] for r in c) for c in model} != sequences:
        raise ValueError('Independent sequence verification failed')
    atoms = [a for a in model[bc].get_atoms() if a.element not in ('H', 'D')]
    for selector, cutoff, ds in [('heavy', 5.0, heavy), ('backbone', 5.0, backbone), ('ca', 8.0, ca)]:
        selected = [a for a in atoms if selector == 'heavy' or (a.name in BACKBONE if selector == 'backbone' else a.name == 'CA')]
        search = NeighborSearch(selected)
        observed = []
        for position, residue in zip(positions, model[tc], strict=True):
            selected_target = [residue['CA']] if selector == 'ca' else [a for a in residue if a.element not in ('H', 'D')]
            if any(float(np.linalg.norm(a.coord - b.coord)) < cutoff
                   for a in selected_target for b in search.search(a.coord, cutoff + 1e-5)):
                observed.append(position)
        if observed != [p for p, distance in zip(positions, ds, strict=True) if distance < cutoff]:
            raise ValueError('Independent contact verification failed')
    return result


def matrix_metadata(path):
    discarded, kept = {}, {}
    if path.suffix.lower() == '.npz':
        with np.load(path, allow_pickle=False) as source:
            for name in source.files:
                a = source[name]
                if a.ndim >= 2:
                    discarded[name] = dict(shape=list(a.shape), dtype=str(a.dtype))
                else:
                    kept[name] = a.tolist()
    else:
        kept = json.loads(path.read_text())
        if not isinstance(kept, dict):
            raise ValueError('Unknown native confidence format')
        for name in list(kept):
            value = kept[name]
            if isinstance(value, list) and value and isinstance(value[0], list):
                a = np.asarray(value)
                discarded[name] = dict(shape=list(a.shape), dtype=str(a.dtype))
                del kept[name]
    if not discarded:
        raise ValueError('No recognized matrix')
    return dict(schema=1, retained_native_fields=kept, discarded_arrays=discarded)
