"""Optimization stages of one contingency.

MIN_COST optimizes the range actions before the network actions, so countertrade and redispatch (injection range
actions) are kept out of the topology CRAC. The virtual operator builds one CRAC per stage
(CracBuilder.build_stage_cracs) and the optimizer runs them in order, the next one only when the previous stage left
an overload. Each stage stands alone: the countertrade and redispatch CRACs have no topology actions. The last resort
'unlimited' stage has all remedial actions, the boundary line actions only there when it is run.
"""

STAGES = ("topology", "countertrade", "redispatch", "unlimited")

# RaoResult instants in time order, a flow CNEC is reported up to its own instant
_INSTANTS = ("initial", "preventive", "outage", "auto", "curative")


def overload_left(rao_results: dict) -> float:
    """
    Overload left after optimization: sum of the negative margins of all flow CNECs at their last reported instant,
    in A (MW when the result has no A, DC load flow). 0 when every CNEC is secure.
    """
    overload = 0.0
    for cnec in rao_results.get("flowCnecResults") or []:
        instants = [cnec[instant] for instant in _INSTANTS if instant in cnec]
        if not instants:
            continue
        margin = (instants[-1].get("ampere") or instants[-1].get("megawatt") or {}).get("margin")
        if margin is not None and margin < 0:
            overload -= margin
    return round(overload, 2)


def failed(rao_results: dict) -> bool:
    return rao_results.get("computationStatus") == "failure"


def solved(rao_results: dict) -> bool:
    """The computation succeeded and left no overload, the next stage is not needed."""
    return not failed(rao_results) and overload_left(rao_results) == 0


def final_stage(stage_results: list[dict]) -> int:
    """Index of the stage result to report: the least overload left, failed computations last, earlier stage on a tie."""
    return min(range(len(stage_results)),
               key=lambda i: (failed(stage_results[i]), overload_left(stage_results[i]), i))
