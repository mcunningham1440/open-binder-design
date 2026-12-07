"""Normalize only the installed two-chain fixture's predictor outputs for scoring."""
import json
from pathlib import Path
import sys
import numpy as np

kind, directory = sys.argv[1:]
root = Path(directory)
if kind == 'esmfold2':
    files = list(root.rglob('*_pae.npz'))
    assert len(files) == 1, files
    with np.load(files[0]) as result:
        pae = result['pae']
        asym = result['asym_id']
        assert result['mol_type'].shape == (199,)
else:
    assert kind == 'protenix'
    files = list(root.rglob('*_full_data_sample_*.json'))
    assert len(files) == 1, files
    result = json.loads(files[0].read_text())
    pae, asym = np.asarray(result['token_pair_pae']), np.asarray(result['token_asym_id'])
assert pae.shape == (199, 199) and np.isfinite(pae).all(), pae.shape
assert asym.shape == (199,), asym.shape
ids = sorted(set(asym.tolist()))
assert len(ids) == 2, ids
structures = list(root.rglob('*.cif'))
assert any(p.stat().st_size > 1000 for p in structures), structures
chains = ['chain_' + str(i) for i in asym.tolist()]
np.save(root / 'pae.npy', pae)
(root / 'chains.json').write_text(json.dumps(chains))
summary = {'fixture_only': True, 'pae_shape': list(pae.shape), 'finite': True,
    'token_chain_ids': ids, 'binder_chain': 'chain_' + str(ids[0]),
    'target_chains': ['chain_' + str(ids[1])], 'structures': [str(p) for p in structures]}
(root / 'validation.json').write_text(json.dumps(summary, indent=2))
print(json.dumps(summary))
