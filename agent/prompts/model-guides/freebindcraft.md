# FreeBindCraft

Design binder sequences and poses through AlphaFold-guided optimization.
GPU environment: `freebindcraft`. Always pass `--no-pyrosetta` in this installation.

## Input

Prepare a target PDB and write `/workspace/bindcraft/target.json`, replacing
the chain and hotspot placeholders with your chosen residues:

```json
{
  "design_path": "/workspace/bindcraft/run_001",
  "binder_name": "trem2_binder",
  "starting_pdb": "/workspace/bindcraft/target.pdb",
  "chains": "<TARGET_CHAIN>",
  "target_hotspot_residues": "<CHAIN><RESIDUE>,<CHAIN><RESIDUE>",
  "lengths": [80, 80],
  "number_of_final_designs": 4
}
```

Hotspots use the input PDB's chain/residue numbering, for example `A47,A62`;
choose actual retained residues, not these illustrative numbers. `lengths`
sets an inclusive range; keep it within 50–120. Record any target renumbering.

## Run

This example runs bounded trajectory generation with integrated MPNN disabled.
Submit through `submit_gpu_job(environment="freebindcraft", ...)`:

```sh
cd /app
python - <<'PY'
import json
from pathlib import Path
p = Path('/app/settings_advanced/default_4stage_multimer.json')
a = json.loads(p.read_text())
a.update(enable_mpnn=False, max_trajectories=4,
         remove_unrelaxed_trajectory=False, remove_unrelaxed_complex=False)
Path('/workspace/bindcraft/advanced.json').write_text(json.dumps(a, indent=2))
PY
python -u /app/bindcraft.py \
  --settings /workspace/bindcraft/target.json \
  --advanced /workspace/bindcraft/advanced.json \
  --filters /app/settings_filters/default_filters.json \
  --no-pyrosetta --no-plots --no-animations
```

There are no `fast`, `exact`, or `big` modes. The advanced settings control the
design: soft/temporary/hard/greedy iterations, recycling, and optional MPNN.
The example retains the installed iteration defaults. Seeds are drawn internally
and recorded in trajectory names/statistics.

`max_trajectories` bounds attempts even when no design passes filters. With
MPNN disabled, `number_of_final_designs` does not make an accepted set; inspect
the trajectory structures and sequences yourself. Adjust the attempt cap to
fit the job's time budget.

To use the integrated MPNN/filter workflow, set `enable_mpnn: true` in your
workspace copy. That complete workflow is not covered by the environment's
trajectory validation. `number_of_final_designs` then controls the accepted
count; retain an attempt cap. `--rank-by ipSAE` changes its internal final ranking.

## Outputs and interpretation

- Inspect `Trajectory/` and its `Relaxed`, `LowConfidence`, and `Clashing`
  subdirectories. `trajectory_stats.csv` records sequences, seeds, and metrics.
  Confirm the intended binder chain (normally `B`) against each structure.
- The integrated MPNN path also writes `MPNN/`, `Accepted/`,
  `mpnn_design_stats.csv`, and `final_design_stats.csv`. Preserve the corresponding
  original trajectory pose for the campaign submission.
- OpenMM/FASPR replaces Rosetta relaxation. Inspect the log: a failed relaxation
  can copy the input unchanged. Rosetta energy and hydrogen-bond/packing metrics
  are placeholders; shape complementarity falls back to `0.70` when `sc-rs`
  fails or is unavailable. Passing those filters is not a measured result.
- Internal ipSAE/ranking does not replace the campaign scorer. Reassess selected
  sequences through `/data/PREDICTION_IO.md`.
- Use a new `design_path` for new settings. Existing directories retain results
  and affect stopping conditions. After interruption, inspect completed
  trajectories and job state before continuing.
