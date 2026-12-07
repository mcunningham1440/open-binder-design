# ESMFold2 Fast / Full

Co-fold a binder and target, producing structures and PAE for ipSAE scoring.
GPU environment: `esmfold2`.

## Input

Write a construct manifest and run the preparation command in
`/data/PREDICTION_IO.md`. For `/workspace/input/`, it creates:

- `fast.json`: single-sequence input for ESMFold2 Fast.
- `full_msa.json`: input with per-chain alignments for ESMFold2 Full.
- `complex.json`: sequences, chain roles, and alignment provenance for scoring.

Use the reviewed target MSA with its matching target sequence. Designed binders
receive query-only alignments. Input IDs must distinguish candidates; each
physical chain has its own ID. These JSON inputs may contain a list of candidates.

## Run

Submit through `submit_gpu_job(environment="esmfold2", ...)`:

```sh
cd /kit/esmfold2
bash run.sh pred --config h100 --variant fast --mode exact --det 1 \
  --input /workspace/input/fast.json --out_dir /workspace/esmfold2/fast_001 \
  --seeds 0,1 --num_loops 20 --num_sampling_steps 200 \
  --num_diffusion_samples 1 --msa_max_depth 1024
```

For Full, change `--variant fast` to `--variant full_msa`, use `full_msa.json`,
and choose a new output directory.

**Variant and mode are separate.** `--variant fast` selects the Fast model;
`--mode fast` selects numerical acceleration for either model. During search,
choose a mode below. The commands and seeds above are examples for design-time
assessment; choose settings to suit your search budget.

`--seeds` runs each candidate at the listed seeds. Loops, diffusion steps, and
samples control work per prediction; lowering them trades prediction quality
for time. The prepared JSON also carries `num_diffusion_samples`; keep that
field consistent with the requested CLI value. Batch candidates/seeds to
amortize checkpoint loading.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Matches `off --backend fused` under the same `--det 1` recipe. |
| `fast` | Throughput with numerical changes. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock model; `--backend shipped` is its default, or select `--backend fused`. |

`--backend` is accepted only with `off`; omit it in all optimized modes.
`--det 1` is supported in every mode for deterministic comparisons, but it
overrides MSA column masking to zero. With `--det 0`, explicit seeds and
requested masking still apply, without a bitwise guarantee.

## Outputs and recovery

- Structures: `<out_dir>/cif_all/<id>__<fast|full>__s<seed>_x<sample>.cif`.
- Corresponding PAE/token metadata: the matching `*_pae.npz`.
- `pred_rows.jsonl` records predictions. Use a fresh output directory: structures
  are overwritten on rerun while this table is appended to.
- Normalize each structure/PAE pair using `/data/PREDICTION_IO.md`. The pinned
  wrapper preserves input chain IDs and assigns zero-based token `asym_id` in
  input order; verify the mapping against the actual outputs and sequences.
  The adapter then computes both directional ipSAE scores and their minimum.
- Keep the generator's complex pose for submission and DockQ comparison.
  A separate co-folded structure is an assessment artifact.
- Exit 1 includes incomplete predictions; exit 3 means activation failed.
  `NAMED_FALLBACK:transition`, even with `refused=exact`, can describe a normal
  kernel fallback in a successful `exact` run. Success depends on exit status
  and complete prediction outputs.
