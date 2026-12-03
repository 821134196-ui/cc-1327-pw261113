"""Cluster + probe model.

Time is measured in ticks.  Every instance emits health reports on a fixed
cadence; reports are delayed in flight.  The probe keeps only the newest
accepted sample per instance and rejects samples from a previous process
epoch.  Restarting an instance starts a new epoch, silences it for a drain
window, and wipes its metrics until a warm-up window has passed.
"""

from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, List, Optional

REPORT_EVERY = 2      # ticks between probe emissions per instance
REPORT_LAG = 1        # ticks a report spends in flight
STALENESS = 2         # ticks after which the last sample stops counting
DRAIN = 2             # restart: old process drain / silence window
WARMUP = 2            # restart: metrics warm-up after the new process is up


@dataclass
class Report:
    iid: str
    epoch: int
    sampled_at: int
    ok: bool
    load: float
    metrics_ready: bool
    metrics: Dict[str, int]
    origin: str = "live"


@dataclass
class Instance:
    iid: str
    fault: str = "none"          # none | sticky | transient | load_sensitive | persistent
    epoch: int = 0
    draining: bool = False
    healthy: bool = True
    load: float = 0.0
    restart_started: Optional[int] = None
    metrics_ready_at: int = 0
    warmup: int = WARMUP
    restart_cleared: bool = False
    next_emit: int = 0
    heal_at: Optional[int] = None


@dataclass
class View:
    iid: str
    status: str                  # ok | failing | unknown
    age: int                     # ticks since the accepted sample
    metrics_ready: bool
    epoch: int
    discarded_late: int
    load: float

    def brief(self) -> str:
        m = "M+" if self.metrics_ready else "M-"
        if self.status == "unknown":
            return f"{self.iid}:unknown(age={self.age},{m},disc={self.discarded_late})"
        return f"{self.iid}:{self.status}(age={self.age},{m},load={self.load:.0f},disc={self.discarded_late})"


class Cluster:
    """Deterministic toy cluster.  Faults are fixed per instance unless an
    action changes them; no randomness, so replays are exact."""

    def __init__(self, instances: List[Instance], offered_load: float, per_cap: float = 50.0,
                 epoch_guard: bool = True):
        self.instances: Dict[str, Instance] = {i.iid: i for i in instances}
        self.offered_load = offered_load
        self.per_cap = per_cap
        self.epoch_guard = epoch_guard
        self.pending: List[tuple] = []          # (arrival_tick, Report)
        self.events = defaultdict(list)         # tick -> [("undrain", iid, epoch)]
        self.probe: Dict[str, dict] = {}        # iid -> {sample, discarded}
        self.next_iid = 1
        self._refresh(0)

    # ---- internals -----------------------------------------------------
    def _metrics(self, inst: Instance, t: int) -> Dict[str, int]:
        if t < inst.metrics_ready_at:
            return {}
        return {"latency_ms": int(200 + inst.load * 4), "qlen": 0}

    def _refresh(self, t: int) -> None:
        live = [i for i in self.instances.values() if not i.draining]
        for inst in live:
            inst.load = self.offered_load / max(1, len(live))
        for inst in self.instances.values():
            if inst.draining:
                inst.healthy = False
                continue
            if inst.fault == "none":
                inst.healthy = True
            elif inst.fault == "load_sensitive":
                inst.healthy = inst.load <= self.per_cap
            elif inst.fault == "transient":
                inst.healthy = inst.restart_cleared or (
                    inst.heal_at is not None and t >= inst.heal_at
                )
            elif inst.fault == "sticky":
                inst.healthy = inst.restart_cleared
            elif inst.fault == "persistent":
                inst.healthy = False
            else:
                raise ValueError(f"unknown fault {inst.fault!r}")

    def utilization(self) -> float:
        live = [i for i in self.instances.values() if not i.draining]
        if not live:
            return 0.0
        return max(i.load for i in live) / self.per_cap

    # ---- time ----------------------------------------------------------
    def advance(self, t: int) -> None:
        for ev in self.events.pop(t, []):
            if ev[0] == "undrain":
                _, iid, epoch = ev
                inst = self.instances.get(iid)
                if inst is not None and inst.epoch == epoch:
                    inst.draining = False
                    inst.next_emit = t
        self._refresh(t)
        for inst in self.instances.values():
            if inst.draining or t < inst.next_emit:
                continue
            inst.next_emit = t + REPORT_EVERY
            self.pending.append(
                (t + REPORT_LAG, Report(
                    iid=inst.iid,
                    epoch=inst.epoch,
                    sampled_at=t,
                    ok=inst.healthy,
                    load=round(inst.load, 1),
                    metrics_ready=t >= inst.metrics_ready_at,
                    metrics=self._metrics(inst, t),
                    origin="live",
                ))
            )

    def observe(self, t: int) -> Dict[str, View]:
        # A stored sample from an older process epoch is not evidence either.
        if self.epoch_guard:
            for iid, inst in self.instances.items():
                st = self.probe.setdefault(iid, {"sample": None, "discarded": 0})
                if st["sample"] is not None and st["sample"].epoch != inst.epoch:
                    st["sample"] = None

        remaining = []
        for arrival, rep in sorted(self.pending, key=lambda p: p[0]):
            if arrival > t:
                remaining.append((arrival, rep))
                continue
            st = self.probe.setdefault(rep.iid, {"sample": None, "discarded": 0})
            inst = self.instances.get(rep.iid)
            if inst is None:
                st["discarded"] += 1
                continue
            if self.epoch_guard and rep.epoch != inst.epoch:
                st["discarded"] += 1
                continue
            if st["sample"] is None or rep.sampled_at >= st["sample"].sampled_at:
                st["sample"] = rep
        self.pending = remaining

        views: Dict[str, View] = {}
        for iid, inst in self.instances.items():
            st = self.probe.setdefault(iid, {"sample": None, "discarded": 0})
            sample = st["sample"]
            if sample is None:
                views[iid] = View(iid, "unknown", -1, False, inst.epoch, st["discarded"], round(inst.load, 1))
                continue
            age = t - sample.sampled_at
            if age > STALENESS:
                views[iid] = View(iid, "unknown", age, False, inst.epoch, st["discarded"], round(inst.load, 1))
                continue
            status = "ok" if sample.ok else "failing"
            views[iid] = View(iid, status, age, sample.metrics_ready, inst.epoch,
                              st["discarded"], round(inst.load, 1))
        return views

    # ---- actions -------------------------------------------------------
    def start_shed(self, t: int) -> None:
        self.offered_load *= 0.7
        self._refresh(t)
        # keep event loop honest: shedding itself is instantaneous

    def start_scale(self, t: int) -> None:
        iid = f"s{self.next_iid}"
        self.next_iid += 1
        # next_emit=t means its first report goes out on the next tick.
        self.instances[iid] = Instance(iid=iid, fault="none", next_emit=t)
        self._refresh(t)

    def start_restart(self, t: int, iid: str) -> int:
        inst = self.instances[iid]
        old_epoch = inst.epoch
        inst.epoch += 1
        inst.draining = True
        inst.healthy = False
        inst.restart_started = t
        inst.metrics_ready_at = t + DRAIN + inst.warmup
        inst.restart_cleared = inst.fault in ("sticky", "transient")
        inst.next_emit = t + DRAIN
        self.events[t + DRAIN].append(("undrain", iid, inst.epoch))
        # A report already in flight from the old process lands after the
        # restart, is sampled *at the restart tick* so it looks fresh, and
        # carries metrics so it also looks usable.  Only the epoch tells the
        # probe it is stale evidence.
        self.pending.append(
            (t + DRAIN + 1, Report(
                iid=iid,
                epoch=old_epoch,
                sampled_at=t,
                ok=False,
                load=round(inst.load, 1),
                metrics_ready=True,
                metrics={"latency_ms": 900, "qlen": 7},
                origin="late-old",
            ))
        )
        self._refresh(t)
        return inst.epoch
