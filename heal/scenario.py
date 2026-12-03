"""Scenarios replayed by the CLI.

Each scenario pins a fault mix that exercises one of the tricky cases in the
brief:
  * shed_ineffective   load is high, but the fault is not load-driven, so load
                       shedding leaves the anomaly in place -> executor must not
                       keep shedding;
  * late_report        a restart happens and a report from the old process
                       epoch arrives afterwards -> executor must not treat it as
                       fresh evidence (no second restart);
  * restart_pending    the restart succeeded but metrics are still warming up ->
                       the executor waits instead of restarting again;
  * budget_stop        several broken instances and a small budget -> actions
                       queue one at a time and the run stops when it runs out;
  * scale_after_shed   shedding 30% is not enough; scaling out is the lever that
                       actually brings load under capacity;
  * sticky_restart     a per-process fault that a restart clears, then a second,
                       different fault that does not;
  * healthy            no action is taken when nothing is wrong.
"""

from dataclasses import dataclass, field
from typing import List

from .model import Instance


@dataclass
class Scenario:
    name: str
    description: str
    instances: List[Instance] = field(default_factory=list)
    offered_load: float = 100.0
    budget: int = 4
    per_cap: float = 50.0


def _i(iid, fault="none", **kw):
    return Instance(iid=iid, fault=fault, **kw)


SCENARIOS = {
    "shed_ineffective": Scenario(
        "shed_ineffective",
        "3 instances under high load; one has a non-load fault. Shedding cannot help, "
        "so the executor should try it once, record it as ineffective, and stop shedding.",
        [_i("a"), _i("b"), _i("c", fault="sticky")],
        offered_load=150.0,
        budget=4,
    ),
    "late_report": Scenario(
        "late_report",
        "a restart of 'b' succeeds, but an in-flight report from the old process epoch "
        "lands after the new one. Probe must discard it.",
        [_i("a"), _i("b", fault="sticky"), _i("c")],
        offered_load=100.0,
        budget=4,
    ),
    "restart_pending": Scenario(
        "restart_pending",
        "restart of 'b' succeeded but its metrics need extra time to return. The "
        "executor must wait, not restart again on the missing metrics.",
        [_i("a"), _i("b", fault="sticky", warmup=5), _i("c")],
        offered_load=100.0,
        budget=4,
    ),
    "budget_stop": Scenario(
        "budget_stop",
        "three instances with decoupled sticky faults and a 2-action budget; restart "
        "actions queue and the run stops on budget exhaustion.",
        [_i("a", fault="sticky"), _i("b", fault="sticky"), _i("c", fault="sticky")],
        offered_load=90.0,
        budget=2,
    ),
    "scale_after_shed": Scenario(
        "scale_after_shed",
        "load-sensitive instances: shedding 30% leaves peak load over capacity, so the "
        "executor should follow up by scaling out rather than repeating the shed.",
        [_i("a", fault="load_sensitive"), _i("b", fault="load_sensitive"),
         _i("c", fault="load_sensitive")],
        offered_load=240.0,
        budget=4,
    ),
    "sticky_restart": Scenario(
        "sticky_restart",
        "one transient instance (restart clears it) plus one persistent instance "
        "(restart does not). The persistent one must not be restarted twice.",
        [_i("a"), _i("b", fault="transient"), _i("c", fault="persistent")],
        offered_load=100.0,
        budget=5,
    ),
    "healthy": Scenario(
        "healthy",
        "all probes healthy; the executor takes no action and never stops mid-run.",
        [_i("a"), _i("b"), _i("c")],
        offered_load=80.0,
        budget=4,
    ),
}
