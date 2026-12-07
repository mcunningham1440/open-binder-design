# Protenix v2

Co-fold binder and target with MSAs and obtain structures plus token-level PAE.
GPU environment: `protenix`; wrapper directory: `/kit/protenix_v2`.

## Input

Use `/data/PREDICTION_IO.md` to prepare `/workspace/input/protenix.json` from a
construct manifest. Each physical chain becomes a `proteinChain` entity with
`count: 1` and a precomputed MSA directory containing `non_pairing.a3m`.
The target alignment must match the target sequence; binder alignments contain
the designed sequence alone.

Keep the input and its directory writable under `/workspace`. Protenix writes
an `-update-msa.json` sidecar beside the input when converting MSA metadata.
The JSON can contain several named candidates; use distinct names.

## Run

Always include **`--need_atom_confidence true`**. Omitting it can produce a successful run with structures and summary confidence, but **without the full PAE matrix needed to calculate ipSAE**. Exit code 0 does not establish scoring readiness.

Submit through `submit_gpu_job(environment="protenix", ...)`:

```sh
cd /kit/protenix_v2
bash run.sh pred --config h100 --mode exact --det 1 \
  --input /workspace/input/protenix.json --out_dir /workspace/protenix/run_001 \
  --model_name protenix-v2 --seeds 0,1 \
  --cycle 10 --step 200 --sample 1 --use_msa true \
  --use_template false --need_atom_confidence true
```

`--seeds` lists independent seeds; `--sample` sets diffusion samples per seed.
`--cycle` and `--step` control recycling and diffusion work. More candidates
or seeds in one call amortize checkpoint loading. Keep MSA input local and
template search disabled.

During search, choose a mode below. The commands and seeds above are examples
for design-time assessment; choose settings to suit your search budget.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Same outputs as stock under the same settings and `--det 1`. |
| `fast` | Throughput with numerical changes. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock Protenix v2. |

`--det 1` works in every mode. Keep the default precision unless intentionally
changing the prediction recipe; numerical comparisons require identical settings.

## Outputs and recovery

- Results live under `<out_dir>/<name>/seed_<seed>/predictions/`, including
  per-sample structures, summary confidence JSON, and full-data JSON.
- Use `*_full_data_sample_*.json` for PAE: it contains `token_pair_pae`,
  `token_asym_id`, and `atom_to_token_idx`. Pair it with the same sample's mmCIF.
  Summary confidence is not a PAE matrix.
- Normalize using `/data/PREDICTION_IO.md`. For the prepared one-entity-per-chain
  input, the pinned predictor assigns zero-based asymmetry IDs and mmCIF label
  chain IDs `A`, `B`, … in entity order. Keep that input provenance and verify
  output sequences and tokens before scoring.
- Read per-item output and errors; a successful partial candidate set is not
  evidence that every requested seed/sample completed.
- Exit 3 means activation was refused; exit 1 includes incomplete outputs or
  unmet deterministic preconditions. `NAMED_FALLBACK:transition` messages in a
  successful `exact` run are informational. Use fresh output directories when
  changing inputs, seeds, or settings.
