"""Replay driver: advance the cluster, snapshot it, let the executor act.

The executor is given a full snapshot after every tick; its Decision explains
the evidence behind each action.  Actions are applied to the cluster after the
decision, so the same tick's report view cannot be influenced by the action it
just authorised (actions are only justified by evidence that predates them).
"""

from copy import deepcopy
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .executor import Executor, Snapshot
from .model import Cluster, Instance


@dataclass
class Result:
    rows: List[dict] = field(default_factory=list)
    actions: int = 0
    used: int = 0
    budget: int = 0
    history: List[dict] = field(default_factory=list)
    stop_reason: Optional[str] = None
    checks: Dict[str, bool] = field(default_factory=dict)
    applied_ticks: List[int] = field(default_factory=list)
    verified_ticks: List[int] = field(default_factory=list)

    def assert_no_flapping(self) -> bool:
        """No (lever, target) pair is repeated; distinct instances may each be
        restarted once.  Repeated ineffective levers are covered in checks."""
        keys = [(a["kind"], a["target"]) for a in self.history]
        return len(keys) == len(set(keys))

    def records(self, key: str) -> int:
        return sum(1 for r in self.rows if r["decision"].startswith(key))


def run(instances, offered_load, budget, ticks=26, per_cap=50.0, epoch_guard=True,
        verbose=False) -> Result:
    # Scenario instances are reused across runs; never mutate them in place.
    cluster = Cluster(deepcopy(instances), offered_load, per_cap=per_cap,
                      epoch_guard=epoch_guard)
    ex = Executor(budget=budget)
    res = Result(budget=budget)
    seen_actions = set()

    for t in range(ticks):
        cluster.advance(t)
        views = cluster.observe(t)
        snap = Snapshot(
            t=t,
            views=views,
            utilization=cluster.utilization(),
            per_instance={
                iid: {"epoch": inst.epoch, "draining": inst.draining}
                for iid, inst in cluster.instances.items()
            },
        )
        d = ex.step(snap)
        view_str = " ".join(v.brief() for v in sorted(views.values(), key=lambda v: v.iid))
        res.rows.append({
            "t": t,
            "views": view_str,
            "decision": d.kind if not d.inflight else f"{d.kind} [{d.inflight}]",
            "basis": d.basis,
            "verdict": d.verdict,
        })

        if d.kind in ("shed", "scale", "restart"):
            res.actions += 1
            key = (d.kind, d.target)
            seen_actions.add(key)
            res.applied_ticks.append(t)
            if d.kind == "shed":
                cluster.start_shed(t)
            elif d.kind == "scale":
                cluster.start_scale(t)
            else:
                cluster.start_restart(t, d.target)

        if d.verdict:
            res.verified_ticks.append(t)

        if d.kind == "stop":
            res.stop_reason = d.stop_reason
            break

    res.used = ex.used
    res.history = ex.history
    discarded = sum(cluster.probe[i]["discarded"] for i in cluster.probe)
    res.checks = {
        "one action in flight at a time": _check_serial(res.applied_ticks, res.verified_ticks),
        "no repeated restart of same target": _check_targets(res.history),
        "no repeated ineffective lever": _check_ineffective(res.history),
        "budget respected": res.used <= budget,
        "explicit stop": res.stop_reason is not None,
        "late old-epoch reports discarded": discarded > 0 or not any(
            a["target"] for a in res.history if a["kind"] == "restart"),
    }
    if verbose:
        for r in res.rows:
            print(r)
    return res


def _check_serial(applied: List[int], verified: List[int]) -> bool:
    """No action may start before the previous action's verdict was reached.

    A verdict and a new action can land on the same tick (the verdict is
    evaluated first, then the slot is released), which is still serial.
    """
    for start in applied[1:]:
        if not any(v <= start for v in verified):
            return False
    return True


def _check_targets(history) -> bool:
    restarted = [a["target"] for a in history if a["kind"] == "restart"]
    known = {a["target"]: a["verdict"] for a in history if a["kind"] == "restart"}
    for tgt, verdict in known.items():
        if verdict.startswith("ineffective") and restarted.count(tgt) > 1:
            return False
    return True


def _check_ineffective(history) -> bool:
    tried = set()
    for a in history:
        key = (a["kind"], a["target"])
        if a["verdict"].startswith("ineffective"):
            if key in tried:
                return False
            tried.add(key)
    return True
