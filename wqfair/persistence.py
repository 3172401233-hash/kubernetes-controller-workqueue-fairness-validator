"""Persistent queue snapshots and recovery ordering.

The snapshot captures everything a restarted controller needs to
rebuild its workqueue without talking to an API server: queued keys
with versions, in-flight records, and pending backoff entries.

Recovery order after a restore:

1. in-flight items (their workers are gone) go back to the front,
2. previously queued items keep FIFO order,
3. backoff entries follow, sorted by their remaining ready time.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict

from .engine import BackoffEntry

if TYPE_CHECKING:  # pragma: no cover
    from .engine import Engine


def snapshot(engine: "Engine") -> Dict[str, Any]:
    """Serialize the engine's queue state into plain data."""
    return {
        "time": engine.time,
        "queue": [(key, engine.dirty[key]) for key in engine.queue],
        "processing": [
            {"key": key, "worker": rec["worker"], "version": rec["version"],
             "since": rec["since"]}
            for key, rec in engine.processing.items()
        ],
        "backoff": [
            {"key": e.key, "version": e.version, "failures": e.failures,
             "ready_time": e.ready_time}
            for e in sorted(engine.backoff.values(), key=lambda e: (e.ready_time, e.key))
        ],
        "failures": dict(engine.failures),
        "latest_version": dict(engine.latest_version),
    }


def restore(engine: "Engine", state: Dict[str, Any]) -> None:
    """Rebuild queue state from a snapshot and record recovery order."""
    if state is None:
        raise ValueError("no snapshot available to restore from")

    engine.queue = []
    engine.dirty = {}
    engine.processing = {}
    engine.pending = {}
    engine.backoff = {}
    engine.failures = dict(state.get("failures", {}))
    engine.latest_version.update(state.get("latest_version", {}))
    for worker in engine.workers.values():
        worker["busy"] = None

    recovery_order = []

    # 1. In-flight items are requeued at the front, preserving order.
    front = []
    for rec in state.get("processing", []):
        front.append(rec["key"])
        engine.dirty[rec["key"]] = rec["version"]
        recovery_order.append(rec["key"])
    engine.queue.extend(front)

    # 2. Previously queued items keep their FIFO order.
    for key, version in state.get("queue", []):
        engine.dirty[key] = max(version, engine.dirty.get(key, 0))
        if key not in engine.queue:
            engine.queue.append(key)
            recovery_order.append(key)

    # 3. Backoff entries resume waiting; they dispatch by ready time.
    for entry in state.get("backoff", []):
        engine.backoff[entry["key"]] = BackoffEntry(
            entry["key"], entry["version"], entry["failures"], entry["ready_time"]
        )
        recovery_order.append(entry["key"])

    engine.recovery_order = recovery_order
