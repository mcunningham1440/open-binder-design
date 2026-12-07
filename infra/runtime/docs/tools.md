# Campaign tools

The model table below links to individual guides in `/data/model-guides/` for
inputs, commands, modes, outputs and limitations. Software and weights are
installed for one NVIDIA ${gpu_model} GPU.
H100 has 80 GB GPU memory; L40S has 48 GB. Reduce workload size if memory is tight.
The pinned upstream CLI profile is still named `--config h100` on both GPUs;
it is a software profile name, not a hardware assertion. H100 performance and
kernel-equivalence claims in individual guides do not establish L40S behavior.
Read `/data/literature/INDEX.md` for the offline papers.

## Model guides

| Purpose | Environment | Guide |
| --- | --- | --- |
| Generate binder structures | `rfdiffusion3` | [RFdiffusion3](model-guides/rfdiffusion3.md) |
| Generate binder structures | `pxdesign` | [PXDesign](model-guides/pxdesign.md) |
| Generate binder backbones | `complexa` | [Proteina-Complexa](model-guides/complexa.md) |
| Design sequences for a backbone | `proteinmpnn` | [ProteinMPNN / SolubleMPNN](model-guides/proteinmpnn.md) |
| Optimize binders through differentiable folding | `ef2inv` | [ESMFold2 binder design](model-guides/ef2inv.md) |
| Optimize binder sequences and poses | `freebindcraft` | [FreeBindCraft](model-guides/freebindcraft.md) |
| Predict binder–target complexes | `esmfold2` | [ESMFold2 Fast / Full](model-guides/esmfold2.md) |
| Predict binder–target complexes | `protenix` | [Protenix v2](model-guides/protenix.md) |
| Predict binder–target complexes | `protenix_v1` | [Protenix v1](model-guides/protenix_v1.md) |
| Predict complexes or fold monomers | `colabfold` | [ColabFold / AlphaFold-Multimer](model-guides/colabfold.md) |
| Predict binder–target complexes | `boltz2` | [Boltz-2](model-guides/boltz2.md) |
| Predict binder–target complexes | `chai1` | [Chai-1](model-guides/chai1.md) |

## Files and jobs

- `/workspace` is shared by the CPU shell, file tools, and every GPU job. Files
  persist across calls and restarts. Keep inputs, scripts, outputs, and notes here.
- `/data` and model weights are read-only. There is no network access.
  `/tmp` is separate in each job; use `/workspace` for files needed by another job.
- The shell is CPU-only. Submit GPU commands with `submit_gpu_job`, selecting the
  environment named in the model guide. Commands run in bash from `/workspace`;
  the guide's `cd` selects the model wrapper. GPU jobs run one at a time.
- In the CPU shell, Gemmi 0.7.5's `Model` constructor takes an integer,
  e.g. `gemmi.Model(1)`.
- Use a unique job name and output directory for each new computation. The same
  name and arguments recover the existing job ID. After interruption, inspect
  that job before resubmitting or changing arguments.
- When waiting is your next useful action, use
  `gpu_job_status(job_id=..., wait_seconds=300)`. The maximum wait is five minutes,
  bounded by the campaign and running job deadlines. Terminal state or monitoring
  trouble returns early; `wait_reason` explains why. Use shorter waits for earlier
  decisions, or zero for an immediate check. Loading and compilation can be quiet
  for minutes. File counts and logs indicate progress, not completion; do not use
  shell sleep loops to wait for expected file counts. Validate exit status and
  required outputs after completion. On monitoring trouble or a deadline without
  confirmed completion, inspect the existing job before submitting replacement work.
- Job timeouts are at most 3,600 seconds and cannot exceed the remaining campaign
  budget. `cancel_gpu_job` stops the entire job. Shell calls default to 120
  seconds and kill their remaining children on return; use jobs for long work.

## Prediction and records

Use `/data/PREDICTION_IO.md` to prepare ESMFold2/Protenix inputs and normalize
outputs for `score_ipsae`. Other predictors need explicit PAE/token mappings
from their native metadata, checked against input and structure sequences.

Keep commands, seeds, input/output paths, job IDs, and conclusions in your
workspace notes. Maintain `/workspace/outputs/binders.csv` and
`/workspace/outputs/report.md` as specified in the task. Preserve each selected
candidate's generated complex pose alongside its sequence.

Choose design-time modes and seeds from the model guides' supported options
to suit your search budget.
