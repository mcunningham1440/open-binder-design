# PXDesign

Generate binder structures conditioned on a target structure and hotspots.
GPU environment: `pxdesign`.

## Input

Write `/workspace/pxdesign/input.json`. Replace chain IDs, residue ranges,
hotspots, and paths with those for your prepared target; the values below
illustrate syntax, not a proposed epitope:

```json
[
  {
    "name": "candidate",
    "condition": {
      "structure_file": "/workspace/pxdesign/target.cif",
      "filter": {"chain_id": ["A"], "crop": {"A": "1-120"}},
      "msa": {}
    },
    "hotspot": {"A": [40, 55]},
    "generation": [{"type": "protein", "length": 80, "count": 1}]
  }
]
```

- Use mmCIF `label_asym_id` and 1-based `label_seq_id` for this JSON route.
  These can differ from deposited author/PDB or UniProt numbering. Record the
  mapping and confirm all hotspots lie inside the retained target crop.
- `length` is the binder length; keep it within 50–120 residues. `count: 1`
  requests one binder chain in each generated complex.
- Leave `msa: {}` for this generation command, which uses structural conditioning
  and dummy MSA features. Use the prepared target alignments in subsequent
  co-folding jobs.
- Add more objects to generate against several prepared target/epitope choices
  in the same process. Keep each `name` unique.

## Run

Submit through `submit_gpu_job(environment="pxdesign", ...)`:

```sh
cd /kit/pxdesign
bash run.sh design --config h100 --mode fast \
  -i /workspace/pxdesign/input.json -o /workspace/pxdesign/run_001 \
  --seeds 101 --N_sample 5 --N_step 400 --dtype bf16
```

`--N_sample` sets designs per task per seed; `--seeds 101,102` runs both seeds.
`--N_step` sets diffusion steps (default 400). Group samples in one call to
amortize checkpoint loading and target featurization. This command runs design
inference; sequence redesign and co-folding can use the other model environments.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Same results as stock with the same settings and `--det 1`. |
| `fast` | Throughput with numerical changes; useful for many samples per target. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock PXDesign inference. |

`--det 1` is available in every mode; the default is upstream seeding.
Modes never switch automatically after an out-of-memory error. Reduce
`--N_sample` if `big` still exceeds memory.

## Outputs and recovery

- Structures: `<out>/<task>/seed_<seed>/predictions/<task>_sample_<i>.cif`.
  Expected count is tasks × seeds × `N_sample`.
- Keep `opt_manifest.json`, input specifications, and target/binder residue
  mappings with the generated structures. Inspect output sequences and binder
  chain identities before redesign or co-folding.
- Inspect `<out>/ERR/` for per-task failures and compare written designs with
  the requested count. Exit 1 includes incomplete output; exit 3 means the
  optimized mode was refused. Read the named reason before retrying.
- Retain the generated complex pose alongside any redesigned binder sequence.
