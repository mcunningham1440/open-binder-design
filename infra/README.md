# Infrastructure guide

Run `infra/prepare.py` and `infra/run.py` from the repository root with
`.venv/bin/python`. See the project README for installation and input
requirements. [Project README](../README.md)

## Architecture

| Component | Responsibility |
| --- | --- |
| Operator checkout | Defines the experiment and holds local deployment records |
| AWS controller | Runs the design supervisor and coordinates readiness, evaluation, and recovery |
| Worker sandbox | Provides the agent's remote workspace and runs its CPU and GPU jobs |
| Evaluation service | Processes a frozen submission on its own clock using separate scoring code |
| S3 and AWS finalizer | Store artifacts and receipts, verify archives, and coordinate final cleanup |

A named deployment scopes its AWS resources and local records. Each configured
run freezes the experiment plan and source fingerprint.

## Entry points

### Preparation

- `prepare.py base` creates or reuses the shared AWS infrastructure and stops the
  controller after preparation.
- `prepare.py inputs` verifies the configured reference inputs and literature.
- `prepare.py image` prepares runtime assets on a CPU builder and verifies a
  fresh volume before cleanup.
- `prepare.py status` reads local preparation records. `prepare.py down` cleans up
  CPU preparation resources while preserving durable artifacts.

### Run lifecycle

- `run.py preflight` checks the local configuration and inputs.
- `run.py configure` checks snapshot metadata and freezes a run. The worker
  restores the volume during acquisition.
- `run.py advance` handles acquisition and hands the campaign over to AWS.
  Wait for AWS ownership confirmation before disconnecting.
- Validation-only runs stay locally owned and stop at readiness. The
  acquisition-only flag leaves a campaign in operator control before handoff.

### Status and cleanup

- `run.py status` reads local state and checks the source fingerprint.
- `run.py refresh` retrieves hosted status and any final receipt.
- `run.py down` requests stop and disk retention for an AWS-owned run.

Hosted work progresses after handoff. The independent finalizer verifies archives
and cleanup. An archival failure stops compute and retains recovery disks.

### Evaluation and recovery

Final evaluation can run immediately or be deferred. An evaluation queue
processes its entries in configuration order. `reconcile-evaluations` releases
queue ownership after verified cleanup. The optional `--update-ledger` flag
requires an existing `campaigns.csv` with the original run rows. The included
ledger contains a synthetic example.

Recovery uses the original saved run and receipts. Deployment retirement checks
for a stopped controller, the absence of a worker stack, and required cleanup
evidence. It previews the changes by default. The CLI help lists the recovery
and retirement options.

## Acceptance checks

`.venv/bin/python -m infra.checks GROUP` selects an offline check group.
Omit `GROUP` for the default suite. The full suite needs a complete checksummed
literature corpus alongside the included sample experiment config.

| Group | Coverage |
| --- | --- |
| `package` | Source bundles, fingerprints, and input installation |
| `controller` | Model selection, IAM, checkpoints, caching, and restart |
| `sandbox` | Local HTTP, execution, deadlines, and recovery |
| `lifecycle` | Acquisition, handoff, archival, cleanup, and retirement |
| `image` | Runtime asset manifests, snapshot restore, and retention controls |
| `evaluation` | Evaluation staging, batching, grading, and continuation |
| `slow` | Extended sandbox status checks with an 85-second HTTP wait |

The runner starts each check in a separate process with Python socket
connections restricted to loopback and tracing disabled by default. Reports
go to `.open-binder-design/checks/`. Select `slow` separately.

CI is configured to run Ruff, dependency checks, the default suite, and
`slow`. Deployed readiness gates and live diagnostics require their own
environments.
[CI workflow](../.github/workflows/checks.yml)

## Source layout

| Directory | Contents |
| --- | --- |
| `aws/` | CloudFormation templates, deployment, recovery, retention, and bundling |
| `image/` | Pinned builds in `build/` and volume preparation and restore checks in `snapshot/` |
| `inputs/` | Configuration and input validation and staging |
| `runtime/` | Controller and worker services, sandbox, evaluation, and backups |
| `checks/` | Readiness gates, offline acceptance checks, diagnostics, and labelled fixtures |

The deployment bundle and fingerprint exclude `checks/offline/` and the
offline runner. Deployed readiness receipts are managed by `runtime/readiness.py`.
