# Local self-healing executor (simulator)

A deterministic toy cluster plus a controller that may **shed load**, **restart an
instance**, or **scale out**, observed only through a health probe. Run it with:

```
python3 -m heal.cli --scenario all          # every replay
python3 -m heal.cli --scenario late_report  # one replay
python3 -m unittest discover -s tests -t .  # regression suite
```

## Model (`heal/model.py`)

Each instance emits a health report every 2 ticks; reports are delayed 1 tick in
flight. The probe keeps the newest accepted sample per instance and treats
samples older than 2 ticks as `unknown`.

A restart: bumps the instance's **process epoch**, drains it (silent for 2 ticks),
clears sticky/transient faults, and **wipes metrics for a warm-up window** — which
is the point of the exercise: restarting destroys the very signal you would use to
judge the restart. An in-flight report from the old process is deliberately made
to *look* fresh (sampled on the restart tick, with metrics attached) so that only
the epoch guard can tell it is stale.

Actions: shed multiplies offered load by 0.7; scale adds one instance; restart as
above.

## Executor (`heal/executor.py`)

* **Serial / queued.** One action in flight. While it verifies, the slot is locked
  and any other evidence-backed candidate is put on a queue; when the verdict
  arrives the queue is discarded and rebuilt from post-action evidence.
* **One budget** shared by all three levers (`budget=4` by default): shed and scale
  each cost one action, restart costs one per instance.
* **Evidence rules.** An action starts only on a failing probe view that is fresh,
  not draining, and has metrics available. Restart additionally refuses when
  attempts >= 1 for that instance, inside a cooldown, or while metrics are still
  warming up.
* **No flapping.** An `ineffective` verdict is recorded per (lever, target); that
  lever is blocked for the same unresolved failure set instead of repeated.

### Stop conditions

1. sustained health — every instance `ok` with metrics restored;
2. budget exhausted;
3. no evidence-backed action left after 3 quiet rounds (failures remain but every
   safe lever was tried or is blocked).

Each round emits a `Decision` whose `basis` says *why* that action (or none) was
chosen, including what was explicitly ruled out.

## Replay scenarios (`heal/scenario.py`)

| scenario | what it checks |
|---|---|
| `shed_ineffective` | shed once, anomaly persists → shed is recorded ineffective, restart targets the actually-broken instance |
| `late_report` | old-epoch report discarded; no second restart on "fresh" wrong data |
| `restart_pending` | restart succeeded but metrics are late → executor *waits* instead of restarting again |
| `budget_stop` | 2-action budget, 3 broken instances → restarts queue and stop is explicit |
| `scale_after_shed` | shed is not enough → scale out once, then heal |
| `sticky_restart` | transient fault cleared by restart, persistent one restarted exactly once then stop |
| `healthy` | nothing wrong → no action, explicit "nothing to do" stop |

The CLI prints one line per tick with the probe view, the decision, and the
basis; verdict lines are shown under the tick where the in-flight action finished.
The engine's `checks` assert serial actions, no repeated restarts, no repeated
ineffective levers, budget respected, explicit stop, and discarded late reports.

Note on the negative control: disabling the probe's epoch guard alone does *not*
cause a second restart — the executor's own attempt-cooldown and metrics rules
still catch it. Both layers are tested independently.
