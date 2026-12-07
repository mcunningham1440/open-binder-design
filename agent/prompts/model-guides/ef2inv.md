# ESMFold2 binder design

Optimize a binder sequence through differentiable folding against a target
sequence. GPU environment: `ef2inv`. Structure prediction alone uses the
separate `esmfold2` environment.

## Input

Supply the target amino-acid sequence and a fixed binder length of 50–120.
This workflow takes a sequence, not a target PDB. Use the scoring construct
below, or prepare a justified target crop and record its residue mapping.

Optional `--target-hotspot-ids` values are amino-acid letters followed by
1-based positions in the supplied target sequence, for example `L150`.
The letter must match that position. They are not PDB chain/residue IDs or
unadjusted UniProt positions. Omit the flag for an unconstrained epitope.

## Run

Submit through `submit_gpu_job(environment="ef2inv", ...)`:

```sh
target_sequence=$(sed '/^>/d' /data/target/scoring_construct.fasta | tr -d '\n\r')
cd /kit/ef2inv
bash run.sh design --config h100 --mode fast \
  --target-name trem2 --target-sequence "$target_sequence" \
  --binder-len 80 --seed 0 --batch-size 1 --is-antibody 0 \
  --use-scaling-critics 0 --out /workspace/ef2inv/run_001
```

The pinned recipe runs 150 optimization steps, followed by its critic folds.
Change the seed, binder length, or hotspots for another trajectory and use a
fresh output directory. Optimized modes support only `--batch-size 1`.
Keep `--use-scaling-critics 0`: the optional scaling-critic weights are absent
from the prepared environment.

`--binder-sequence` supplies a starting sequence of the chosen length; use only
your own de novo candidates. `--epitope-contact-distance` controls the hotspot
contact distance (default 12 Å).

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Matches `off --chunk-size none --kernel-backend cuequivariance` under the same `--det 1` recipe. |
| `fast` | Faster optimization with numerical changes. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock design recipe with the wrapper's dtype fix; supports batches above one. |

`--det 1` is available in every mode. `--no-compile` has no effect here.

The optional `--upstream-fix EF2INV-0003` restores a missing gradient path in
the language-model loss. It changes the optimization and is off by default;
record whether you use it. The dtype fix is always applied.

## Outputs and recovery

- `design.fasta` contains target and binder records, plus a duplicate binder-only
  record. Extract one binder sequence, not the concatenated complex.
- `design.pdb` / `design.cif` are the workflow's first critic complex; the
  optimization itself operates on distograms. `critic_<name>.*` and
  `critics.json` hold the other critic results. Preserve this pose provenance.
- `trajectory.jsonl` records optimization losses; `steps.jsonl` records fold
  timings. Keep `run.json` and `opt_manifest.json` with the selected candidate.
- Critic ipTM and loss values are not the campaign's ipSAE score. Assess the
  selected sequence with the documented co-folding/scoring workflow.
- Exit 3 means activation was refused, exit 4 a design-loop failure, and exit 1
  missing outputs. Read `run.log` and the job log before resubmitting. For stock
  batches above one, the plain `design.*` files represent only trajectory zero;
  inspect `critics.json` and batch-specific critic files for the others.
