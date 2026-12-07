# Boltz-2

Co-fold binder and target sequences and obtain interface confidence and PAE.
GPU environment: `boltz2`.

## Input

Write `/workspace/boltz/complex.yaml`, replacing the sequence placeholders:

```yaml
version: 1
sequences:
  - protein:
      id: T
      sequence: <TARGET_SEQUENCE>
      msa: /data/target/msa/scoring_construct.a3m
  - protein:
      id: B
      sequence: <BINDER_SEQUENCE>
      msa: empty
```

Use `/data/target/scoring_construct.fasta` for the target sequence when using
this alignment. If you predict a different construct, prepare a matching
alignment. `msa: empty` explicitly selects a query-only binder alignment.
Keep one entry per physical chain and record its role. Omitted alignments can
trigger MSA generation; the campaign has no network access.

## Run

Submit through `submit_gpu_job(environment="boltz2", ...)`:

```sh
cd /kit/boltz2
bash run.sh pred --config h100 --mode fast \
  --input /workspace/boltz/complex.yaml --out_dir /workspace/boltz/run_001 \
  --seeds 0,1 --recycling_steps 3 --sampling_steps 200 \
  --diffusion_samples 1 --write_full_pae
```

`--input` also accepts a directory of YAML files. Optimized modes process inputs
and seeds in one worker; batching avoids repeated checkpoint loading.
`--diffusion_samples` sets samples per input/seed. Recycling and sampling steps
trade runtime against prediction quality.

For `off`, supply one input path (file or directory) and stock `--seed 0`;
run other seeds separately with new output directories.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Same structure, confidence, and PAE outputs as stock on H100 with matching settings and seed, with stock kernels enabled. |
| `fast` | Throughput with numerical changes. |
| `big` | Lower memory use on one H100; use if `fast` runs out of memory. |
| `off` | Stock Boltz prediction. |

`--det 1` is supported only in `off` and disables stock kernels; it is not the
recipe for comparing `exact` with stock. Leave it absent for that comparison.

## Outputs and recovery

- Optimized modes: `<out_dir>/by_seed/<name>/s<seed>/`; stock:
  `<out_dir>/boltz_results_<name>/`. Inspect the prediction subdirectories for
  each model's `.cif`, confidence `.json`, pLDDT `.npz`, and PAE `.npz` files.
- Keep the PAE and structure from the same model/sample. Build explicit PAE
  chain labels from processed input/token metadata and verify sequences against
  the mmCIF before calling `score_ipsae`. The ESMFold2/Protenix normalization
  adapter does not accept Boltz files.
- Interface confidence scores are useful for selection; affinity-property
  prediction is not a protein–protein binding-affinity measurement for this task.
- Use fresh output directories. Read `pred_worker.log` in optimized runs.
  Exit 3 means mode activation failed; exit 5 means a required kernel failed
  or fell back. A failed optimized run does not automatically retry in stock mode.
