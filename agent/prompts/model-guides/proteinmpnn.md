# ProteinMPNN / SolubleMPNN

Design sequences for a binder backbone while keeping the target sequence fixed.
GPU environment: `proteinmpnn`.

## Input

Write the complete designed complex to `/workspace/mpnn/complex.pdb`, including
backbone N, CA, C, and O atoms. Convert mmCIF if needed and record any chain or
residue renumbering. Identify the binder chain from the generator's metadata.

The command below assumes binder chain `B`; replace it with your actual binder
chain. `--pdb_path_chains` selects chains to redesign; other chains remain fixed
and provide structural context. Omitting this selection redesigns every chain.

## Run

Submit through `submit_gpu_job(environment="proteinmpnn", ...)`:

```sh
cd /kit/proteinmpnn
bash run.sh design --config h100 --mode exact --variant soluble \
  --pdb_path /workspace/mpnn/complex.pdb --pdb_path_chains B \
  --out /workspace/mpnn/run_001 --seed 37 \
  --num_seq_per_target 8 --batch_size 8 \
  --sampling_temp 0.1 --save_score 1
```

- `--variant soluble`: SolubleMPNN weights; `vanilla`: standard ProteinMPNN.
- `--sampling_temp`: sequence sampling temperature; higher values broaden sampling.
  Several temperatures can be supplied as one quoted, space-separated string.
- `--num_seq_per_target` is rounded down to whole `--batch_size` batches per
  temperature. Keep it divisible by the batch size; a smaller request can produce
  zero sequences. `--seed 0` selects a random seed; use a positive seed to repeat it.

For several backbones, use `--input /workspace/mpnn/pdbs` and a
`--chain_id_jsonl` file mapping each PDB stem to `[designed_chains, fixed_chains]`,
for example `{"complex": [["B"], ["A"]]}`. This amortizes startup across backbones.

`--input <dir>` processes every PDB in that directory. The chain map specifies
which chains to redesign within each structure; it does not select a subset of
files. Every input PDB must have a matching map entry or the job can fail with
`KeyError`. To resample selected backbones, copy only those PDBs into a fresh
directory.

`--chain_id_jsonl` expects one merged JSON object on one line, despite the
`.jsonl` suffix. Do not write one object per backbone or pretty-print it: the
loader retains only the last line's object.

With a single `--pdb_path`, use `--pdb_path_chains`; `--chain_id_jsonl` is ignored.

To preserve binder residues, supply `--fixed_positions_jsonl`, for example
`{"complex": {"B": [4, 12]}}`. Positions are 1-based within the parsed chain,
not necessarily the input PDB's residue numbers. Verify that mapping first.

## Mode choice

| Mode | Use |
| --- | --- |
| `exact` | Accelerated sequence design with the same outputs as `off`. |
| `off` | Required for tied positions, nonzero backbone noise, CA-only input, and score-only or probability-only passes. |

Set the mode explicitly. `--det` has no effect in this wrapper.
If memory is tight, reduce `--bb_batch` (backbones processed together; default 16).

## Outputs and recovery

- Sequences: `<out>/seqs/<structure>.fa`; scores: `<out>/scores/` when requested;
  run metadata: `opt_manifest.json`.
- The first FASTA record is the input sequence. Generated records follow it;
  `/` separates multiple designed chains. Check the header's designed-chain list
  when extracting the binder sequence.
- Sequence scores measure compatibility with the backbone; interface assessment
  is a separate calculation. Retain the original generated complex pose alongside
  the redesigned sequence.
- If bulk sequence threading becomes slow, consider writing a lightweight CPU
  batch script that edits PDB residue names instead of repeatedly parsing/copying
  structures with Bio.PDB. Read each backbone once, verify chain/residue mappings
  and sequence lengths, preserve backbone/target coordinates, and handle old
  side-chain atoms explicitly. Validate a sample before processing the full batch.
- Exit 3 means `exact` refused the run. Read the named reason; use `off` for
  unsupported features. The wrapper does not silently switch modes.
