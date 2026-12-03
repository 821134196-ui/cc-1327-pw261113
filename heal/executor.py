"""Single-slot, budgeted, evidence-driven action executor.

Rules:
  * one action at a time: while an action is verifying, new candidates queue;
  * one shared budget across shed / scale / restart;
  * an action only runs when the probe evidence is fresh (not unknown, not from
    an old process epoch, not during a post-restart metrics warm-up);
  * a lever that was already tried for the same unresolved problem is not
    retried; a failed restart is not repeated on the same instance;
  * stopping is explicit: healed, budget spent, or no evidence-backed action
    left after a quiet period.
"""

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .model import View

WAY_LABEL = {
    "shed": "shed",
    "scale": "scale",
    "restart": "restart",
}

SHED_THRESHOLD = 0.8      # utilization at which shedding becomes a lever
SCALE_THRESHOLD = 0.8     # utilization at which adding capacity becomes a lever
QUIET_LIMIT = 3           # rounds with no actionable candidate before giving up


@dataclass
class Snapshot:
    t: int
    views: Dict[str, View]
    utilization: float
    per_instance: Dict[str, dict]


@dataclass
class Decision:
    t: int
    kind: str = "none"                  # shed | scale | restart | none | stop
    target: Optional[str] = None
    basis: str = ""
    verdict: str = ""                   # result of the action that just finished
    queue: List[str] = field(default_factory=list)
    budget_left: int = 0
    inflight: Optional[str] = None
    stop_reason: Optional[str] = None


def _fresh_failing(views: Dict[str, View]) -> List[View]:
    return [v for v in views.values() if v.status == "failing" and v.age <= 2]


def _unknown(views: Dict[str, View]) -> List[str]:
    return [v.iid for v in views.values() if v.status == "unknown"]


def _all_healed(views: Dict[str, View]) -> bool:
    return bool(views) and all(v.status == "ok" and v.metrics_ready for v in views.values())


class Executor:
    def __init__(self, budget: int = 4):
        self.budget = budget
        self.used = 0
        self.lock_until = -1
        self.inflight: Optional[dict] = None
        self.queue: List[dict] = []
        self.attempts: Dict[str, int] = defaultdict(int)
        self.last_restart: Dict[str, int] = {}
        self.ineffective: Dict[tuple, frozenset] = {}   # (kind, target) -> failing set
        self.quiet = 0
        self.stop_reason: Optional[str] = None
        self.history: List[dict] = []

    # ---- helpers -------------------------------------------------------
    def stopped(self) -> bool:
        return self.stop_reason is not None

    def _signature(self, kind: str, target: Optional[str], failing: List[View]) -> tuple:
        return (kind, target)

    def _restart_block(self, iid: str, view: View, snap: Snapshot) -> Optional[str]:
        info = snap.per_instance.get(iid, {})
        if info.get("draining"):
            return "instance is draining after its restart"
        if view.age > 2:
            return "probe sample is stale, not enough evidence to restart"
        if not view.metrics_ready:
            return ("metrics have not returned since the last restart; "
                    "restarting now would wipe the only signal used to judge")
        if self.attempts[iid] >= 1:
            return "restart already attempted on this instance"
        last = self.last_restart.get(iid)
        if last is not None and snap.t - last < 4:
            return f"restart cooldown ({snap.t - last}/4 ticks)"
        return None

    # ---- candidate generation -----------------------------------------
    def _candidates(self, snap: Snapshot) -> List[dict]:
        failing = _fresh_failing(snap.views)
        failing_ids = frozenset(v.iid for v in failing)
        cands: List[dict] = []

        for v in sorted(failing, key=lambda v: v.iid):
            sig = self._signature("restart", v.iid, failing)
            blocked = self._restart_block(v.iid, v, snap)
            if blocked is None:
                cands.append({
                    "kind": "restart",
                    "target": v.iid,
                    "priority": 2,
                    "basis": (f"{v.brief()} reported failing with metrics present; "
                              f"restart is the only lever that clears per-process state "
                              f"(tries so far: {self.attempts[v.iid]}, epoch {v.epoch})"),
                })
            elif v.iid == failing[0].iid:
                cands.append({"kind": "blocked", "target": v.iid, "priority": 9,
                              "basis": f"not restarting {v.iid}: {blocked}"})

        high_load = snap.utilization >= SHED_THRESHOLD
        if failing and snap.utilization >= SHED_THRESHOLD:
            if self.ineffective.get(("shed", None)) is None:
                why = ("load-driven suspect: peak instance load "
                       f"{snap.utilization:.2f} of capacity while {len(failing)} instance(s) fail; "
                       f"30% shed is the least destructive lever (budget {self.budget - self.used} left)")
                cands.append({"kind": "shed", "target": None, "priority": 0, "basis": why})
            else:
                cands.append({"kind": "blocked", "target": None, "priority": 9,
                              "basis": "not shedding again: the earlier shed left the same "
                                       f"{len(failing)} failure(s) in place"})

        if failing and snap.utilization > SHED_THRESHOLD:
            # Shedding lowers demand; if the estimated peak is still over
            # capacity after the shed, only capacity itself helps.
            after_shed = snap.utilization * 0.7
            if self.ineffective.get(("scale", None)) is None:
                if self.ineffective.get(("shed", None)) is not None or after_shed > 1.0:
                    cands.append({
                        "kind": "scale",
                        "target": None,
                        "priority": 1,
                        "basis": (f"shed ceiling estimated at {after_shed:.2f} of capacity "
                                  f"({snap.utilization:.2f} now); one more instance divides "
                                  f"the same demand over a wider base"),
                    })
            else:
                cands.append({"kind": "blocked", "target": None, "priority": 9,
                              "basis": "not scaling again: the earlier scale-out left "
                                       "the same failures in place"})

        # Drop candidates whose target recovered while queued.
        kept = []
        for c in cands:
            if c["kind"] in ("shed", "scale") or c["target"] in snap.views:
                kept.append(c)
        return kept

    def _merge_queue(self, snap: Snapshot, cands: List[dict]) -> None:
        queued = {(c["kind"], c["target"]) for c in self.queue}
        for c in cands:
            key = (c["kind"], c["target"])
            if key in queued or c["kind"] == "blocked":
                continue
            if c["kind"] in ("restart",) and c.get("target"):
                v = snap.views.get(c["target"])
                if v is None or v.status != "failing":
                    continue
            self.queue.append(c)
            queued.add(key)
        self.queue = [c for c in self.queue if self._still_applicable(c, snap)]

    def _still_applicable(self, c: dict, snap: Snapshot) -> bool:
        if c["kind"] == "restart":
            v = snap.views.get(c["target"])
            return v is not None and v.status == "failing" and v.metrics_ready
        return True

    # ---- verdicts ------------------------------------------------------
    def _judge(self, snap: Snapshot) -> str:
        inf = self.inflight
        kind, target = inf["kind"], inf["target"]
        failing = _fresh_failing(snap.views)
        ids = frozenset(v.iid for v in failing)

        if kind == "restart":
            v = snap.views.get(target)
            if v is None:
                return "waiting: target view missing"
            if v.epoch != inf["epoch"]:
                return f"waiting: new epoch {v.epoch} not surfaced yet"
            if v.status == "failing":
                self.ineffective[(kind, target)] = ids
                return (f"ineffective: {v.brief()} still failing in the new epoch "
                        f"(per-process state was not the cause)")
            if v.status == "unknown":
                return f"waiting: {v.brief()} while the restarted process reports"
            if not v.metrics_ready:
                return (f"waiting: restart probe is {v.brief()}; success is not declared "
                        f"until the metrics stream returns")
            if _all_healed(snap.views):
                return f"effective: {v.brief()} and every instance reports ok with metrics"
            return f"effective: {v.brief()}, but other instances still need attention"

        if kind == "shed":
            if not failing:
                return "effective: no fresh failing sample remains after the shed"
            self.ineffective[(kind, target)] = ids
            return (f"ineffective: {len(failing)} instance(s) still fail after the shed "
                    f"({', '.join(v.iid for v in failing)}); anomaly was not load-driven")

        if kind == "scale":
            if not failing:
                return "effective: no fresh failing sample remains after scaling"
            self.ineffective[(kind, target)] = ids
            return (f"ineffective: {len(failing)} instance(s) still fail after scaling "
                    f"({', '.join(v.iid for v in failing)})")
        return "unknown action"

    # ---- one round -----------------------------------------------------
    def step(self, snap: Snapshot) -> Decision:
        t = snap.t
        d = Decision(t=t, budget_left=self.budget - self.used)
        self.queue = [c for c in self.queue if self._still_applicable(c, snap)]
        d.queue = [f"{c['kind']}:{c['target'] or 'cluster'}" for c in self.queue]

        if self.stop_reason is not None:
            d.kind, d.stop_reason = "stop", self.stop_reason
            d.basis = f"run already stopped ({self.stop_reason})"
            return d

        if _all_healed(snap.views) and self.used > 0 and self.inflight is None:
            self.stop_reason = "sustained health: every instance ok with metrics restored"
            d.kind, d.stop_reason = "stop", self.stop_reason
            d.basis = "stop condition met; no further action"
            return d

        # Finish in-flight verification first; the lock is held until then.
        if self.inflight is not None:
            if t < self.inflight["verify_at"]:
                d.kind = "none"
                d.inflight = f"{self.inflight['kind']}:{self.inflight['target'] or 'cluster'}"
                d.basis = (f"{d.inflight} in flight until t={self.inflight['verify_at']}; "
                           f"no other action may start in this window")
                return d
            verdict = self._judge(snap)
            d.verdict = verdict
            if verdict.startswith("waiting"):
                self.inflight["verify_at"] = t + 1
                d.kind = "none"
                d.inflight = f"{self.inflight['kind']}:{self.inflight['target'] or 'cluster'}"
                d.basis = verdict + "; extending the observation window"
                return d
            finished = self.inflight
            self.inflight = None
            self.lock_until = t
            self.history.append({"t": t, "kind": finished["kind"],
                                 "target": finished["target"],
                                 "verdict": verdict, "started": finished["started"]})
            if _all_healed(snap.views):
                self.stop_reason = "sustained health: every instance ok with metrics restored"
                d.kind, d.stop_reason = "stop", self.stop_reason
                d.basis = verdict + "; stop condition met"
                return d
            # The verdict said this lever was ineffective, or only partly
            # effective; the queue was built on evidence that predates it.
            # Drop it and regenerate from the post-action snapshot.
            self.queue = []

        # Lock still held from the action that just finished this tick? It is
        # released at verify_at, so a new action may start on the same tick.
        if t < self.lock_until:
            d.kind = "none"
            d.basis = f"action slot is held until t={self.lock_until}"
            return d

        if self.budget - self.used <= 0:
            self.stop_reason = f"action budget exhausted ({self.budget}/{self.budget})"
            d.kind, d.stop_reason = "stop", self.stop_reason
            d.basis = "no budget left for another lever"
            return d

        cands = self._candidates(snap)
        self._merge_queue(snap, cands)
        blocked = [c for c in cands if c["kind"] == "blocked"]
        actionable = [c for c in self.queue if c["kind"] not in ("blocked",)]
        actionable.sort(key=lambda c: (c["priority"], c["target"] or ""))
        if not actionable:
            self.quiet += 1
            reasons = "; ".join(c["basis"] for c in blocked) or "no instance is both failing and restartable"
            unknown = _unknown(snap.views)
            if unknown:
                reasons += f"; unknown/stale views are not actionable ({', '.join(unknown)})"
            if self.quiet >= QUIET_LIMIT:
                if _fresh_failing(snap.views) or unknown:
                    why = ("no evidence-backed action left: unresolved failures but "
                           "every safe lever was tried or is blocked")
                else:
                    why = "nothing to do: every view is healthy"
                self.stop_reason = why
                d.kind, d.stop_reason = "stop", self.stop_reason
                d.basis = reasons
                return d
            d.kind = "none"
            d.basis = f"quiet round {self.quiet}/{QUIET_LIMIT}: {reasons}"
            return d

        self.quiet = 0
        choice = actionable[0]
        self.queue.remove(choice)
        self.used += 1

        started = t
        verify_after = {"shed": 3, "scale": 3, "restart": 6}[choice["kind"]]
        v = snap.views.get(choice["target"]) if choice["target"] else None
        epoch = v.epoch if v else 0
        if choice["kind"] == "restart":
            epoch += 1
            self.attempts[choice["target"]] += 1
            self.last_restart[choice["target"]] = t
        self.inflight = {
            "kind": choice["kind"],
            "target": choice["target"],
            "started": started,
            "verify_at": t + verify_after,
            "epoch": epoch,
        }
        self.lock_until = t + verify_after

        d.kind = choice["kind"]
        d.target = choice["target"]
        d.inflight = f"{choice['kind']}:{choice['target'] or 'cluster'}"
        d.basis = choice["basis"]
        if blocked:
            d.basis += " | also considered: " + "; ".join(c["basis"] for c in blocked)
        d.budget_left = self.budget - self.used
        return d
