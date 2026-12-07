# Benchmarking Open LLMs on De Novo Protein Binder Design

This repo holds the code for LangChain's open protein binder design project. ArXiv preprint pending.

The controller supports Kimi K3, Kimi K3.1, and GLM-5.3 through Bedrock, using
native reasoning and prompt caching. A separate evaluator scores submitted
designs. For new runs, the evaluation budget is based on the requested design
count and the configured seconds per design. [Evaluation method](evaluation/README.md)

## Project layout

| Path | Purpose |
| --- | --- |
| `agent/` | Controller, sandbox client, supervisor, and prompts |
| `evaluation/` | Prediction normalization and submission scoring |
| `infra/` | AWS infrastructure, runtime services, and checks |
| `config/` | Sample experiment and evaluation policy |
| `targets/` | Reviewed reference inputs |
| `campaign-literature/` | Source bibliography |

`.open-binder-design/` stores ignored local state, checkpoints, logs, and artifacts.

## Local development

The `open-binder-design` package requires Python 3.12 or later. With `sfw`
available, run these commands from the repository root.

```sh
python3 -m venv .venv
sfw .venv/bin/python -m pip install -c infra/image/controller-constraints.txt -e .
```

The image and sandbox checks run locally on CPU with offline controls.

```sh
.venv/bin/python -m infra.checks image
.venv/bin/python -m infra.checks sandbox
```

## Full runs

The included TREM2 / Kimi K3 configuration uses example AWS and run values.
The campaign ledger contains one synthetic row.
[Sample experiment](config/experiment.json) · [Sample ledger](campaigns.csv)

Preflight and the full offline suite also require a complete checksummed
literature corpus. This checkout provides a bibliography. Cloud runs require
account-specific configuration, prepared runtime assets, and AWS and LangSmith
access. [Bibliography](campaign-literature/INDEX.md)

For setup, run commands, and checks, see the [infrastructure guide](infra/README.md).

## License

Original project code is available under the MIT license. Third-party literature,
scientific inputs, dependencies, and model weights retain their own terms.
[MIT license](LICENSE)
