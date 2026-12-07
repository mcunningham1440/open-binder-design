# Proteina-Complexa

Generate binder backbones against a target structure and selected hotspots.
GPU environment: `complexa`.

## Input

Prepare a target PDB under `/workspace/complexa/`. Write
`/workspace/complexa/input.json`, replacing angle-bracket placeholders:

```json
{
  "candidate": {
    "source": "bindcraft_targets",
    "target_filename": "target",
    "target_path": "/workspace/complexa/target.pdb",
    "target_input": "<CHAIN><FIRST>-<LAST>",
    "hotspot_residues": ["<CHAIN><RESIDUE>"],
    "binder_length": [80, 80],
    "pdb_id": null
  }
}
```

The wrapper takes one target entry per run. `target_input` selects target
residues, for example `A19-130`; hotspots are entries such as `A47`, using your
input PDB's numbering. These examples are syntax, not an epitope recommendation.
Use existing residues and preserve a mapping if you crop or renumber the target.
The `source` field selects the input convention; `target_path` supplies your
own target file.

`binder_length: [80, 80]` fixes the length. A range samples lengths; keep both
bounds within 50–120. Fixed lengths avoid padded batches and permit more of
the optimized computation.

## Run

Submit through `submit_gpu_job(environment="complexa", ...)`:

```sh
cd /kit/complexa
bash run.sh design --config h100 --mode fast \
  --input /workspace/complexa/input.json --out /workspace/complexa/run_001 -- \
  ++generation.search.algorithm=single-pass \
  ++generation.reward_model=null \
  ++generation.dataloader.dataset.nres.nsamples=32 ++seed=5
```

This requests 32 backbones from the generation stage. Adjust `nsamples` and
`seed` for new batches; everything after `--` is a Hydra override.
Use sequence design and separate co-folding jobs for sequence design and assessment.

Removing the search/reward overrides enables the native best-of-n search with
its AF2 reward model, a different and more expensive workflow. The installed
environment supplies `AF2_DIR`; record the search settings if you choose it.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Same outputs as stock at the same seed and batch settings. |
| `fast` | Throughput with numerical changes. |
| `big` | Lower memory use on one H100; preserves `exact`'s numerics. |
| `off` | Stock Complexa generation. |

More designs per call amortize model loading. Length ranges can disable an
optimization with `reason=padded_batches`; this is informational and does not
invalidate the generated structures.

## Outputs and recovery

- Backbones: `<out>/inference/search_binder_local_pipeline_<item>_<run>/job_*/*.pdb`;
  chain `B` is the binder in this workflow. Confirm identities against input and
  output sequences before downstream processing.
- Logs: `<out>/logs/`, `design.log`, and `opt_manifest.json`. Preserve the
  generated complex pose when adding a designed binder sequence.
- Use a fresh `--out` for new computation. Reusing it may overwrite structures
  or stop at an existing results CSV and produce no new designs.
- Exit 1 includes fewer designs than requested; inspect `designs_written`.
  Exit 3 means mode activation failed. Inspect the named cause; no automatic
  fallback to stock occurs.
