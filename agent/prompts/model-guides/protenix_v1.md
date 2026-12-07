# Protenix v1

An additional binder–target co-folding predictor. GPU environment: `protenix_v1`.
For Protenix v2, use the `protenix` environment and its separate guide.

## Input

Use the construct-manifest preparation workflow in `/data/PREDICTION_IO.md`.
Its `/workspace/input/protenix.json` works with this predictor: each physical
chain is one `proteinChain` entity with `count: 1` and local MSA metadata.

Each MSA directory contains `non_pairing.a3m`. Use the reviewed target alignment
with its matching sequence and a query-only binder alignment. Keep inputs under
`/workspace`; Protenix writes converted MSA metadata beside the input JSON.
Retain `complex.json` with the input order, chain roles, and sequences.

## Run

Submit through `submit_gpu_job(environment="protenix_v1", ...)`:

```sh
cd /kit/protenix_v1
bash run.sh pred --config h100 --mode fast \
  --input /workspace/input/protenix.json --out_dir /workspace/protenix_v1/run_001 \
  --model_name protenix_base_default_v1.0.0 --seeds 0,1 \
  --cycle 10 --step 200 --sample 1 --use_msa true \
  --use_template false --need_atom_confidence true
```

`--cycle` controls recycling, `--step` diffusion steps, and `--sample` samples
per seed. Reduce or increase them according to the search budget. A JSON list
of uniquely named candidates and several seeds amortize model loading. Keep
template search disabled and provide local alignments.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Same outputs as stock with identical settings and `--det 1`. |
| `fast` | Throughput with numerical changes. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock Protenix v1. |

`--det 1` is available in every mode. Large inputs may exceed the optimized
sampler's graph limit and use its ordinary loop; `reason=above_cap` reports this
without changing the requested mode.

## Outputs and recovery

- Structures and per-sample JSON files:
  `<out_dir>/<name>/seed_<seed>/predictions/`.
- Full-data JSON provides `token_pair_pae`, `token_asym_id`, and
  `atom_to_token_idx`; summary confidence JSON does not replace this data.
- Use `evaluation.prediction_io normalize` with kind `protenix`, the matching
  structure/full-data files, and an explicit chain mapping. Obtain chain IDs
  from this predictor's input/output metadata and check every sequence and token;
  do not reuse another prediction's mapping without checking it.
- Keep the generator's original complex pose alongside the redesigned sequence
  for submission. Predictor structures are for assessment and pose comparisons.
- Exit 3 means activation was refused; inspect the named cause. `NAMED_FALLBACK`
  lines report individual kernel choices and can appear in successful runs.
  Inspect the requested candidate/seed/sample set for missing outputs, and use
  fresh output directories for new computations.
