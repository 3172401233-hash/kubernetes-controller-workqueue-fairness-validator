"""Workqueue fairness validator.

A pure local simulation of controller workqueue semantics (same-key
merging, rate-limited retries, worker crashes, persistent recovery).
It never connects to a Kubernetes cluster.
"""

from .engine import Engine
from .persistence import snapshot, restore

__all__ = ["Engine", "snapshot", "restore"]
__version__ = "0.1.0"
