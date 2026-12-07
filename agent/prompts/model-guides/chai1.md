# Chai-1

Co-fold binder and target sequences for an additional structure/confidence check.
GPU environment: `chai1`.

## Input

Prepare `/workspace/input/complex.json` and per-chain A3Ms using
`/data/PREDICTION_IO.md`. Chai needs a multi-record FASTA with headers such as
`>protein|name=Target1` and `>protein|name=Binder1`. Its MSA input is a directory
of sequence-hashed `.aligned.pqt` files, not raw A3Ms.

Create both inside the Chai job with its installed converter:

```sh
python - <<'PY'
import json
from pathlib import Path
from chai_lab.data.parsing.msas.aligned_pqt import (
    a3m_to_aligned_dataframe, expected_basename,
)
from chai_lab.data.parsing.msas.data_source import MSADataSource
chains = json.loads(Path('/workspace/input/complex.json').read_text())['chains']
root = Path('/workspace/chai')
msa = root / 'msa'
msa.mkdir(parents=True, exist_ok=True)
(root / 'complex.fasta').write_text(''.join(
    f">protein|name={c['id']}\n{c['sequence']}\n" for c in chains))
for c in chains:
    df = a3m_to_aligned_dataframe(
        Path(c['msa']), MSADataSource.UNIREF90, insert_pairing_key=False)
    df.loc[1:, 'source_database'] = [
        'uniref90' if h.startswith('UniRef') else 'bfd_uniclust'
        for h in df.loc[1:, 'comment']]
    df.to_parquet(msa / expected_basename(c['sequence']))
PY
```

The source labels follow Chai's convention for ColabFold UniRef/environmental
hits. Pairing keys stay empty because these alignments are unpaired. A designed
binder contributes only its query row.

## Run

Submit the conversion above followed by this command through
`submit_gpu_job(environment="chai1", ...)`:

```sh
cd /kit/chai1
bash run.sh pred --config h100 --mode fast \
  --input /workspace/chai/complex.fasta --msa_dir /workspace/chai/msa \
  --out_dir /workspace/chai/run_001 --seeds 0,1 \
  --num-trunk-recycles 3 --num-diffn-timesteps 200 --num-diffn-samples 5
```

Seeds are required for optimized modes. More recycles, diffusion steps, samples,
or seeds cost more time. Keep MSA/template servers disabled. A missing chain MSA
silently becomes a single-sequence alignment after a warning; check the load log.

For several candidates in one process, `--input` can be an items JSON:
`{"items": [{"fasta": "/workspace/chai/complex.fasta", "seeds": [0, 1]}]}`.
Add entries and provide the shared `--msa_dir`.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Matches stock under the same seed and `--det 1`. |
| `fast` | Throughput with numerical changes; compilation adds startup cost. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock Chai inference. |

`--det 1` is available in every mode. Multiple inputs or seeds in one call
amortize model loading. `--no-compile` disables the compiled denoiser in fast/big.

## Outputs and recovery

- Results: `<out_dir>/<mode>/<fasta_stem>/seed_<s>/`, containing
  `pred.model_idx_<k>.cif` and matching `scores.model_idx_<k>.npz`.
  `--tag` replaces the mode component of this path.
- Score files contain ranking/confidence summaries, not full PAE. Chai's Python
  `run_inference` returns PAE in `StructureCandidates.pae`; using it for ipSAE
  also requires exporting the same run's token mapping. ESMFold2/Protenix provide
  the documented file-based ipSAE route in `/data/PREDICTION_IO.md`.
- Exit 3 means mode activation was refused. Inspect the reason in the job log;
  the wrapper does not silently switch to stock.
