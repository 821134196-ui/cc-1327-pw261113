"""CLI: replay a scenario against the executor and print per-round evidence.

    python3 -m heal.cli --scenario shed_ineffective
    python3 -m heal.cli --scenario restart_pending --ticks 24
    python3 -m heal.cli --scenario all
"""

import argparse
import sys

from .scenario import SCENARIOS
from .engine import run

BANNER = "=" * 78


def show(name: str, ticks: int) -> bool:
    sc = SCENARIOS[name]
    res = run(sc.instances, sc.offered_load, sc.budget, ticks, per_cap=sc.per_cap)
    print(BANNER)
    print(f"scenario: {name}  |  {sc.description}")
    print(BANNER)
    print(f"{'t':>2}  {'probe view':<52} {'decision':<26} basis")
    for row in res.rows:
        print(f"{row['t']:>2}  {row['views']:<52} {row['decision']:<26} {row['basis']}")
        if row.get("verdict"):
            print(f"    verdict <- {row['verdict']}")
    print("-" * 78)
    print(f"actions: {res.actions}  |  budget used: {res.used}/{res.budget}")
    for a in res.history:
        print(f"  t={a['t']:<2} {a['kind']:<8} {a['target'] or 'cluster':<8} -> {a['verdict']}")
    print(f"stop: {res.stop_reason}")
    ok = res.assert_no_flapping()
    print(f"checks: {res.checks}")
    print(f"no-flap assertion: {'PASS' if ok else 'FAIL'}")
    print()
    return ok


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", default="all", choices=["all"] + sorted(SCENARIOS))
    ap.add_argument("--ticks", type=int, default=26)
    args = ap.parse_args(argv)

    names = sorted(SCENARIOS) if args.scenario == "all" else [args.scenario]
    results = [show(n, args.ticks) for n in names]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
