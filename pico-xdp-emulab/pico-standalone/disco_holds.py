"""
disco.py -- hold computation. Implement compute_holds.

This module must not know any path delay. It only turns a prediction vector into
holds. (The verifier fails this file if it mentions netem, tc qdisc, NOMINAL or
DELAY_BUDGET.)
"""


def compute_holds(pred_ns: dict) -> tuple:
    """pred_ns: {receiver: predicted forward delay in ns}. Return (reference, holds).

    reference = the receiver with the largest prediction; on a tie, the
                lexicographically smallest name among the tied receivers.
    holds     = {r: int(pred_ns[reference] - pred_ns[r]) for every r}
                every value >= 0, holds[reference] == 0.
    Raise ValueError if pred_ns is empty.
    """
    if not pred_ns:
        raise ValueError("pred_ns is empty")
    top = max(pred_ns.values())
    reference = min(r for r in pred_ns if pred_ns[r] == top)
    ref_val = pred_ns[reference]
    holds = {r: int(ref_val - pred_ns[r]) for r in pred_ns}
    return (reference, holds)
