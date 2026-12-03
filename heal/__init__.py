"""Local self-healing executor simulator.

Models a small cluster observed through health probes and metrics, and a
controller that may shed load, restart an instance, or scale out.  The
controller never runs two actions at once, shares one action budget, queues
candidates while an action is in flight, and stops instead of flapping.
"""
