# Baseline prediction controls

These commands are infrastructure checks using the bundled 199-token
barnase/barstar complex. They are not campaign designs or final-evaluation
settings. These files require the infrastructure-only `/checks` mount.
Read `/data/TOOLS.md` for job submission and workspace behavior.

## ESMFold2-Fast: environment esmfold2

```sh
cd /kit/esmfold2
bash run.sh pred --variant fast --mode off --backend fused \
  --input /checks/fixtures/fast.json --out_dir /workspace/fast \
  --seeds 0 --num_loops 20 --num_sampling_steps 200 \
  --num_diffusion_samples 1 --msa_max_depth 1024
python /checks/validate_prediction.py esmfold2 /workspace/fast
```

## ESMFold2 Full with query-only MSA: environment esmfold2

```sh
cd /kit/esmfold2
bash run.sh pred --variant full_msa --mode off --backend fused \
  --input /checks/fixtures/full_msa.json --out_dir /workspace/full \
  --seeds 0 --num_loops 20 --num_sampling_steps 200 \
  --num_diffusion_samples 1 --msa_max_depth 1024
python /checks/validate_prediction.py esmfold2 /workspace/full
```

## Protenix v2: environment protenix

Protenix converts legacy MSA metadata and writes an `-update-msa.json` sidecar
next to its input. Copy the read-only reference JSON to the workspace first.

```sh
cp /checks/fixtures/protenix.json /workspace/protenix-input.json
cd /kit/protenix_v2
bash run.sh pred --mode off --input /workspace/protenix-input.json \
  --out_dir /workspace/protenix --model_name protenix-v2 \
  --seeds 0 --cycle 10 --step 200 --sample 1 --use_msa true \
  --use_template false --need_atom_confidence true
python /checks/validate_prediction.py protenix /workspace/protenix
```

Each fixture contains 199 protein tokens across two chains. These are the same
small upstream installation examples used to validate the snapshot, not a
representative target MSA or an accuracy benchmark. Model startup and JIT can
take several minutes; poll logs without treating silence as failure.

The validation helper checks finite 199x199 PAE, explicit per-token chain IDs,
and a structure file. It writes normalized pae.npy and chains.json plus
validation.json under the output directory. It labels chains using the
predictor's actual token asymmetry IDs, not PDB atom counts. For this fixture-only
scoring check, use the binder_chain and target_chains from validation.json in
score_ipsae. This arbitrary chain choice tests plumbing, not biological roles.

Keep a /workspace/report.md with checks, job IDs, errors, and conclusions.
