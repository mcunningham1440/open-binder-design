# RFdiffusion3

Generate binder structures against a fixed target. GPU environment: `rfdiffusion3`.

## Input

Prepare a target PDB or mmCIF under `/workspace/rfd3/` from the reviewed
structures. Keep a mapping to the original target residues if you crop or
renumber it.

Write `/workspace/rfd3/input.json`, replacing the angle-bracket placeholders:

Each top-level key is a user-chosen specification name (`design_1` below).
Its value directly contains `dialect`, `input`, `contig`, and the other settings.
For multiple specifications, add sibling keys such as `design_2` at the same level.
`binder` is also a valid specification name, but do not add a nested `"binder"`
object inside a named specification.

```json
{
  "design_1": {
    "dialect": 2,
    "input": "/workspace/rfd3/target.cif",
    "contig": "80-80,/0,<TARGET_RESIDUES>",
    "infer_ori_strategy": "hotspots",
    "select_hotspots": "<HOTSPOT_RESIDUES>",
    "is_non_loopy": true
  }
}
```

- `80-80`: generate an 80-residue binder; change this to your chosen length or
  range within the campaign's 50–120-residue limit.
- `/0`: chain break between binder and target.
- `<TARGET_RESIDUES>`: chain and residue range in the input structure, such as
  `A19-130`. These target coordinates and sequences stay fixed. Use residues
  actually present in your prepared file; structure numbering may differ from
  UniProt numbering.
- `<HOTSPOT_RESIDUES>`: selected target residues, comma-separated, such as
  `A47,A62`. These numbers illustrate syntax, not an epitope recommendation.
  For atom-specific hotspots, use a dictionary such as `{"A47": "CA,CB"}`
  with atom names present in that residue. Hotspots must lie in the retained target.
- `is_non_loopy: true`: favors fewer loops and more helices; omit for no such bias.

## Run

Submit this command through `submit_gpu_job(environment="rfdiffusion3", ...)`,
using a new job name and output directory for each new computation:

```sh
cd /kit/rfdiffusion3
bash run.sh design --config h100 --mode exact \
  inputs=/workspace/rfd3/input.json out_dir=/workspace/rfd3/run_001 \
  seed=101 n_batches=1 diffusion_batch_size=8 \
  inference_sampler.num_timesteps=200 prevalidate_inputs=true
```

This requests eight designs per input key. Change `seed`, `n_batches`, and
`diffusion_batch_size` to control sampling. `inference_sampler.num_timesteps`
controls diffusion steps (default 200); fewer steps trade sampling quality for time.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Usually preferable for short jobs because it avoids `fast`'s extra compilation overhead. |
| `fast` | Throughput across several batches in one process; changes numerical results. Compilation adds startup time and repeats for new lengths. |
| `off` | Stock implementation; required for classifier-free guidance, `low_memory_mode=true`, or symmetry sampling. |

Choose the mode explicitly. Add `--det 1` for the deterministic recipe;
`exact --det 1` matches `off --det 1`. A seed alone does not ensure bitwise
repeatability with the default `--det 0`.

## Outputs and recovery

- Each design produces `<input_stem>_<key>_<batch>_model_<k>.cif.gz` and a
  corresponding `.json`; the run also writes `opt_manifest.json`.
- Keep the JSON metadata, sampled contig, and input-to-output residue mapping.
  Confirm binder/target identities in the outputs before sequence redesign or
  scoring. Decompress structures for downstream tools and final submission.
- Retain the generated complex pose alongside any redesigned binder sequence.
- Existing outputs are skipped. A fully repeated run can exit 5 with
  `engine-never-initialized`; inspect the existing results before retrying.
- On out-of-memory or an `exact` dense-attention size refusal, reduce
  `diffusion_batch_size`; `off low_memory_mode=true` is another option.
- Exit 3 means refused or partial activation; exit 5 means a required kernel
  refused. Read the job log for the cause. Optimized modes do not silently
  fall back to stock.
