# Evaluation method

Evaluation scores a frozen submission after design finishes. Its policy is
recorded with the results. [Evaluation policy](../config/evaluation.json)

## What the scores measure

| Measure | Meaning |
| --- | --- |
| ipSAE | Interface confidence derived from predicted alignment error. The evaluator uses the lower of the two directional scores. |
| DockQ | Agreement between the predicted complex and the submitted pose. |
| TM-score | Structural similarity between predicted binders, used to estimate diversity. |

## How scores are reported

Each valid design is evaluated with ESMFold2 Fast, ESMFold2 Full, and
Protenix v2, using five seeds drawn after submission. For each design, the
evaluator takes the best ipSAE across seeds in each mode and averages the
three mode scores. The reported median and maximum summarize valid submitted
designs.

The composite averages 80% ipSAE and 20% DockQ across the requested design
slots, then applies a diversity factor. Missing or invalid submission slots
contribute zero to quality. [Grading implementation](grade.py)

Missing prediction units are recorded and suppress complete aggregates.
Undefined DockQ suppresses the composite. The evaluator still reports median
and maximum ipSAE when predictions are complete and at least one valid design
was scored.

The sample ledger shows the result columns with illustrative values.
[Sample ledger](../campaigns.csv)

## Interpretation

The ipSAE implementation cites its formula and the benchmark convention
used here. [Scoring implementation and sources](ipsae.py)
