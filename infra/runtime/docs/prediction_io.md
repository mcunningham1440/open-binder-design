# Real protein-complex input/output

Run `python -m evaluation.prediction_io` in the CPU sandbox. Inputs, MSAs,
outputs and mapping files live in /workspace, shared with all model jobs.
This adapter supports canonical protein chains; it rejects non-protein constructs.
Use native model interfaces for cofactors rather than silently omitting them.

## Prepare

Write a JSON manifest with a name, seeds, and one entry per physical chain:

```json
{"name":"candidate_001","seeds":[0,1,2,3,4],"chains":[
  {"id":"A","role":"binder","sequence":"CANONICALSEQUENCE"},
  {"id":"B","role":"target","sequence":"CANONICALSEQUENCE","msa":"target.a3m"}
]}
```

Replace sequences with actual canonical amino-acid sequences. Include every copy
of oligomeric targets and binders as a separate chain with its correct role.
Relative MSA paths resolve against the manifest directory. Target MSAs must be
prepared before launch. The adapter checks the query and alignment width; it
does not search a sequence database or establish biological construct validity.
Binder chains without an alignment receive a single-sequence alignment.
The adapter preserves the supplied chain order for both predictors. Other IDs
and orders are valid when their roles and mappings are explicit.

```sh
python -m evaluation.prediction_io prepare /workspace/manifest.json /workspace/input
```

This produces `complex.json`, `fast.json`, `full_msa.json`, `protenix.json`, and
staged per-chain MSAs with checksums. The output directory must be new. Pass these
writable input files to the commands in `/data/model-guides/esmfold2.md`,
`/data/model-guides/protenix.md`, or `/data/model-guides/protenix_v1.md`. Specify
the manifest's seeds on the native CLI too. Record search settings with results;
the commands and seeds in these guides are examples for design-time assessment.

## Normalize and score

Write a mapping from every predictor token asymmetry ID to its input chain ID
and mmCIF **label_asym_id**, using the predictor's documented identity mapping:

- ESMFold2 preserves input chain IDs and assigns zero-based `asym_id` in input order.
- For the prepared one-entity-per-chain input, Protenix v2 assigns zero-based
  `token_asym_id` and label IDs A, B, … in entity order.

For the example above, both map asymmetry ID 0 to binder A and 1 to target B:

```json
{"0":{"input_chain":"A","structure_chain":"A"},
 "1":{"input_chain":"B","structure_chain":"B"}}
```

The mapping must come from input/output provenance. Do not infer it from atom
counts, arbitrary chain sorting, or whichever assignment scores best. The adapter
verifies chain sequences and token counts against the manifest and mmCIF. For
identical copies, preserve the predictor's physical-copy identity convention.
A small end-to-end scoring check can catch mapping mistakes before a large batch.

```sh
python -m evaluation.prediction_io normalize \
 /workspace/input/complex.json esmfold2 /workspace/output/model_pae.npz \
 /workspace/output/model.cif /workspace/mapping.json /workspace/normalized
```

For Protenix use `protenix` and its `*_full_data_sample_*.json`. Output includes
`structure.cif`, a headered PDB when chain IDs are one character,
`pae.npy`, token-order `chains.json`, and `validation.json` with source checksums,
both directional d0res ipSAE scores for each binder against the target union,
and the minimum across directions and binder copies. It does not aggregate
seeds, choose candidates, or establish experimental binding. Normalize every
prediction separately; never substitute a missing or failed seed with zero.

## DockQ chain convention

For your own pose comparisons, map predicted and designed chains by their
validated identities. If both structures use A=binder and B=target, use
`DockQ predicted.pdb designed.pdb --mapping AB:AB`. Other chain assignments need
a corresponding explicit mapping; chain letters alone do not establish identity.
