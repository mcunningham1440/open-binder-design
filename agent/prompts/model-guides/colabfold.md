# ColabFold / AlphaFold-Multimer

Predict a binder–target complex with AlphaFold-Multimer, or fold a binder alone
with AlphaFold2. GPU environment: `colabfold`.

## Input

Prepare `/workspace/input/complex.json` and its per-chain A3Ms using
`/data/PREDICTION_IO.md`. The manifest records chain order, sequences, and roles;
the target alignment must match the predicted target sequence. Designed binders
receive query-only alignments. No MSA or template server is available.

Convert the prepared alignments to a complex A3M inside the ColabFold job:

```sh
mkdir -p /workspace/colabfold
python - <<'PY'
import json
from pathlib import Path
from colabfold.input import msa_to_str
chains = json.loads(Path('/workspace/input/complex.json').read_text())['chains']
seqs = [c['sequence'] for c in chains]
msas = [Path(c['msa']).read_text() for c in chains]
text = msa_to_str(msas, None, seqs, [1] * len(chains))
Path('/workspace/colabfold/complex.a3m').write_text(text)
PY
```

This combines unpaired alignments, padding each chain's rows with gaps in the
other chains. Keep the manifest to interpret output chain identities.

## Run

Submit the conversion above followed by this command through
`submit_gpu_job(environment="colabfold", ...)`:

```sh
cd /kit/colabfold
bash run.sh pred --config h100 --mode fast \
  /workspace/colabfold/complex.a3m /workspace/colabfold/run_001 \
  --model-type alphafold2_multimer_v3 --num-models 1 \
  --num-recycle 3 --random-seed 0 --num-seeds 1
```

Increase `--num-models` (up to five), `--num-seeds`, or `--num-recycle` for more
work per candidate. Seeds run consecutively from `--random-seed`. A directory of
A3M inputs processes several candidates in one call.

For a binder-only fold, use a single-chain FASTA with
`--model-type alphafold2_ptm --msa-mode single_sequence`. Keep template search
disabled. The installed environment already configures GPU memory allocation.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Preserves stock arithmetic. |
| `fast` | Throughput with numerical changes. |
| `big` | Identical to `fast` on this single H100; offers no extra memory capacity here. |
| `off` | Stock ColabFold. |

There is no `--det` flag. For deterministic `exact`/`off` comparisons, export
`XLA_FLAGS="--xla_gpu_autotune_level=0 --xla_gpu_deterministic_ops=true"` before
the command and keep input, model, and seeds identical.

## Outputs and recovery

- The results directory contains ranked structure PDBs and matching score JSONs
  with PAE, pLDDT, and available pTM/ipTM values. Match model and seed identifiers;
  rank alone is not a chain mapping.
- For ipSAE, export the selected PAE matrix and explicit chain labels using the
  input/features' residue order, then verify them against structure sequences.
  The ESMFold2/Protenix normalization adapter does not accept ColabFold files.
- Startup and compilation at a new length can take minutes. Batch candidates or
  models to amortize that cost.
- Use a fresh results directory: completed inputs are skipped in existing ones.
  Exit 3 means the requested optimized mode was refused; inspect the log.
