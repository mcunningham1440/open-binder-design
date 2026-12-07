"""Compute d0res ipSAE from predictor PAE and explicit token-to-chain labels.

Uses the formula from DunbrackLab/IPSAE (MIT) and Anthropic's 10 Å,
minimum-of-two-directions binder-target convention. Supports union of target
chains (rather than pairwise-only scoring).

Reference implementation: https://github.com/DunbrackLab/IPSAE
Benchmark specification: https://huggingface.co/datasets/Anthropic/claude-protein-binder-design

This module operates on an *already predicted* complex. It does not predict PAE.
"""

import argparse
import json
from pathlib import Path

import numpy as np


def load_pae(path: str | Path) -> np.ndarray:
    """Load an NxN predicted aligned error matrix from .npy/.npz/.json."""
    path = Path(path)
    if path.suffix == ".npy":
        pae = np.load(path, allow_pickle=False)
    elif path.suffix == ".npz":
        with np.load(path, allow_pickle=False) as archive:
            if "pae" not in archive:
                raise ValueError("NPZ must contain a 'pae' array")
            pae = archive["pae"]
    elif path.suffix == ".json":
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, list) and len(data) == 1 and isinstance(data[0], dict):
            data = data[0]  # Some AF2 JSON exports wrap the result in a list.
        if isinstance(data, dict):
            pae = data.get("pae", data.get("predicted_aligned_error"))
            if pae is None:
                raise ValueError("JSON must contain 'pae' or 'predicted_aligned_error'")
        else:
            pae = data
    else:
        raise ValueError("PAE file must be .npy, .npz or .json")
    pae = np.asarray(pae, dtype=np.float64)
    if pae.ndim != 2 or pae.shape[0] != pae.shape[1] or pae.shape[0] == 0:
        raise ValueError("PAE must be a nonempty square NxN matrix")
    if not np.all(np.isfinite(pae)) or np.any(pae < 0):
        raise ValueError("PAE must contain only finite, nonnegative values")
    return pae


def _d0(n: int) -> float:
    """Dunbrack ipSAE d0res length normalization, for protein-protein pairs."""
    return max(1.0, 1.24 * (max(26, n) - 15) ** (1.0 / 3.0) - 1.8)


def _direction(pae: np.ndarray, row_mask: np.ndarray, column_mask: np.ndarray, cutoff: float) -> float:
    best = 0.0
    for row in pae[row_mask][:, column_mask]:
        retained = row[row < cutoff]  # Strict inequality follows DunbrackLab.
        if not retained.size:
            continue
        d0 = _d0(int(retained.size))
        row_score = float(np.mean(1.0 / (1.0 + (retained / d0) ** 2)))
        best = max(best, row_score)
    return best


def calculate_ipsae(
    pae: np.ndarray,
    chain_ids: list[str | None],
    binder_chain: str,
    target_chains: list[str],
    cutoff: float = 10.0,
) -> dict:
    """Return Anthropic-style bidirectional ipSAE and ipSAE_min.

    Each chain_ids element corresponds to exactly one PAE row/column (same
    order). A null label excludes a non-protein token. For multichain targets,
    all listed target residues are scored together as one union mask.
    """
    pae = np.asarray(pae, dtype=np.float64)
    if pae.ndim != 2 or pae.shape[0] != pae.shape[1] or pae.shape[0] == 0:
        raise ValueError("PAE must be a nonempty square NxN matrix")
    if not np.all(np.isfinite(pae)) or np.any(pae < 0):
        raise ValueError("PAE must contain only finite, nonnegative values")
    if len(chain_ids) != pae.shape[0]:
        raise ValueError(f"Expected {pae.shape[0]} chain IDs; got {len(chain_ids)}")
    if not np.isfinite(cutoff) or cutoff <= 0:
        raise ValueError("cutoff must be positive and finite")
    if not binder_chain or not target_chains or binder_chain in target_chains:
        raise ValueError("Supply one binder chain and distinct target chain(s)")
    if len(set(target_chains)) != len(target_chains):
        raise ValueError("Duplicate target chain")
    if any(label is not None and not isinstance(label, str) for label in chain_ids):
        raise ValueError("chain IDs must be strings or null")
    chain_array = np.asarray(chain_ids, dtype=object)
    binder_mask = chain_array == binder_chain
    target_mask = np.isin(chain_array, target_chains)
    if not binder_mask.any():
        raise ValueError(f"Binder chain {binder_chain!r} not found")
    missing = sorted(set(target_chains) - set(chain_ids))
    if missing:
        raise ValueError(f"Target chain(s) missing: {missing}")
    if not target_mask.any():
        raise ValueError("No target tokens found")

    binder_to_target = _direction(pae, binder_mask, target_mask, cutoff)
    target_to_binder = _direction(pae, target_mask, binder_mask, cutoff)
    return {
        "ipsae_min": min(binder_to_target, target_to_binder),
        "ipsae_max": max(binder_to_target, target_to_binder),
        "ipsae_binder_to_target": binder_to_target,
        "ipsae_target_to_binder": target_to_binder,
        "variant": "d0res",
        "pae_cutoff_angstrom": cutoff,
        "binder_chain": binder_chain,
        "target_chains": target_chains,
        "binder_tokens": int(binder_mask.sum()),
        "target_tokens": int(target_mask.sum()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Score predicted binder-target PAE by ipSAE")
    parser.add_argument("--pae", required=True, help="PAE .json/.npy/.npz file")
    parser.add_argument("--chains", required=True, help="JSON list of per-PAE-token protein chain IDs (null for other tokens)")
    parser.add_argument("--binder", required=True, help="Binder chain ID, e.g. B")
    parser.add_argument("--targets", nargs="+", required=True, help="Target protein chain IDs, e.g. A or A C")
    parser.add_argument("--cutoff", type=float, default=10, help="PAE cutoff (Å); default 10")
    parser.add_argument("--output", help="Optional result JSON destination")
    args = parser.parse_args()

    try:
        pae = load_pae(args.pae)
        chains = json.loads(Path(args.chains).read_text(encoding="utf-8"))
        if not isinstance(chains, list):
            raise ValueError("Chain IDs JSON must be a list")
        result = calculate_ipsae(pae, chains, args.binder, args.targets, args.cutoff)
    except (ValueError, OSError, json.JSONDecodeError) as exc:
        parser.exit(2, f"Error: {exc}\n")

    payload = json.dumps({"pae_file": str(Path(args.pae)), **result}, indent=2)
    if args.output:
        dest = Path(args.output)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(payload + "\n", encoding="utf-8")
    print(payload)


if __name__ == "__main__":
    main()
