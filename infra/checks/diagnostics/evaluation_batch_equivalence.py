"""Compare live single-seed and batched native outputs; never relax exact-mode tolerances."""
import argparse
from contextlib import redirect_stdout
import io
import json
from pathlib import Path

import numpy as np
from Bio.PDB.MMCIF2Dict import MMCIF2Dict

from evaluation.batch import native_pair
from evaluation.grade import normalize_unit


def compare(first, second, design, policy):
    units = []
    for model in policy['models']:
        for seed in policy['seeds']:
            paths = [Path(root) / design / model / str(seed) / 'native' for root in (first, second)]
            pairs = [native_pair(path, model) for path in paths]
            coords = [MMCIF2Dict(str(pair[0])) for pair in pairs]
            keys = sorted(k for k in coords[0] if k.startswith('_atom_site.'))
            if not keys or any(coords[0][k] != coords[1].get(k) for k in keys):
                raise ValueError(f'Batched atom coordinates/identity differ: {design}/{model}/{seed}')
            if model == 'protenix':
                a, b = [json.loads(pair[1].read_text()) for pair in pairs]
                keys = ['token_pair_pae', 'token_asym_id', 'atom_to_token_idx']
                equal = all(np.array_equal(np.asarray(a[k]), np.asarray(b[k])) for k in keys)
            else:
                with np.load(pairs[0][1], allow_pickle=False) as a, np.load(pairs[1][1], allow_pickle=False) as b:
                    equal = set(a.files) == set(b.files) and all(np.array_equal(a[k], b[k]) for k in a.files)
            if not equal:
                raise ValueError(f'Batched native PAE/token metadata differ: {design}/{model}/{seed}')
            with redirect_stdout(io.StringIO()):
                normalized = [normalize_unit(root, design, model, seed) for root in (first, second)]
            if normalized[0]['ipsae_min'] != normalized[1]['ipsae_min']:
                raise ValueError('Normalized ipSAE differs')
            units.append({'design': design, 'model': model, 'seed': seed, 'exact': True,
                          'ipsae_min': normalized[0]['ipsae_min']})
    return {'passed': True, 'compared_units': len(units), 'units': units,
            'comparison': 'Exact native atom-site records, PAE/token arrays and normalized ipSAE'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('first'); parser.add_argument('second'); parser.add_argument('design')
    parser.add_argument('policy'); parser.add_argument('receipt')
    args = parser.parse_args()
    result = compare(args.first, args.second, args.design, json.loads(Path(args.policy).read_text()))
    Path(args.receipt).write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps({k:v for k,v in result.items() if k != 'units'}))
