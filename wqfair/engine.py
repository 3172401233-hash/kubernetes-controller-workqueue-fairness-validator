"""Event-driven workqueue simulation engine.

Models a client-go style workqueue with:

* same-key merging (dirty set semantics),
* exponential backoff retries via a delaying queue,
* workers that can crash and lose in-flight items,
* per-round scheduling records for fairness analysis.

Everything is simulated locally; no Kubernetes client is involved.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional


class BackoffEntry:
    """A key waiting in the delaying queue before re-enqueue."""

    __slots__ = ("key", "version", "failures", "ready_time")

    def __init__(self, key: str, version: int, failures: int, ready_time: float) -> None:
        self.key = key
        self.version = version
        self.failures = failures
        self.ready_time = ready_time

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "BackoffEntry(key=%r, version=%r, failures=%r, ready_time=%r)" % (
            self.key,
            self.version,
            self.failures,
            self.ready_time,
        )


class Engine:
    """Simulates the workqueue and records fairness evidence."""

    def __init__(
        self,
        base_delay: float = 1.0,
        max_delay: float = 32.0,
        starve_threshold: float = 5.0,
        hot_share: float = 0.5,
    ) -> None:
        self.base_delay = float(base_delay)
        self.max_delay = float(max_delay)
        self.starve_threshold = float(starve_threshold)
        self.hot_share = float(hot_share)

        self.time = 0.0
        self.queue: List[str] = []  # FIFO of keys ready to dispatch
        self.dirty: Dict[str, int] = {}  # key -> version currently queued
        self.processing: Dict[str, Dict[str, Any]] = {}  # key -> in-flight record
        self.pending: Dict[str, int] = {}  # dirtied while processing
        self.backoff: Dict[str, BackoffEntry] = {}
        self.failures: Dict[str, int] = {}
        self.workers: Dict[str, Dict[str, Any]] = {}

        self.latest_version: Dict[str, int] = {}
        self.first_wait: Dict[str, float] = {}
        self.served: Dict[str, int] = {}

        # Evidence logs consumed by the report.
        self.rounds: List[Dict[str, Any]] = []
        self.merges: List[Dict[str, Any]] = []
        self.retries: List[Dict[str, Any]] = []
        self.stale_retries: List[Dict[str, Any]] = []
        self.crash_requeues: List[Dict[str, Any]] = []
        self.recovery_order: List[str] = []
        self.wait_samples: List[Dict[str, Any]] = []
        self._occupancy_totals: Dict[str, int] = {}
        self._occupancy_slots = 0
        self._round_no = 0

    # ------------------------------------------------------------------ events

    def run(self, events: List[Dict[str, Any]]) -> "Engine":
        """Apply events in (time, input) order, scheduling after each."""
        for event in sorted(enumerate(events), key=lambda pair: (pair[1]["time"], pair[0])):
            self.apply(event[1])
        return self

    def apply(self, event: Dict[str, Any]) -> None:
        etype = event["type"]
        self._advance_time(event["time"])
        if etype == "enqueue":
            self.enqueue(event["key"], event["version"], event["time"])
        elif etype == "worker_up":
            self.worker_up(event["worker"])
        elif etype == "worker_crash":
            self.worker_crash(event["worker"], event["time"])
        elif etype == "complete":
            self.complete(event["worker"], event["key"], event["success"], event["time"])
        elif etype == "snapshot":
            self._last_snapshot = self.snapshot()
        elif etype == "restore":
            self.restore(getattr(self, "_last_snapshot", event.get("state")))
        else:
            raise ValueError("unknown event type: %r" % etype)
        self._schedule(event["time"])

    # ------------------------------------------------------------------ queue ops

    def enqueue(self, key: str, version: int, time: float) -> None:
        """Add an event for ``key``; merges with any existing entry."""
        self.latest_version[key] = max(version, self.latest_version.get(key, 0))
        self.first_wait.setdefault(key, time)

        if key in self.processing:
            merged = max(version, self.pending.get(key, 0))
            self.pending[key] = merged
            self._log_merge(time, key, version, merged, "processing")
        elif key in self.dirty:
            merged = max(version, self.dirty[key])
            self.dirty[key] = merged
            self._log_merge(time, key, version, merged, "queued")
        elif key in self.backoff:
            entry = self.backoff[key]
            merged = max(version, entry.version)
            entry.version = merged
            self._log_merge(time, key, version, merged, "backoff")
        else:
            self.dirty[key] = version
            self.queue.append(key)

    def complete(self, worker: str, key: str, success: bool, time: float) -> None:
        record = self.processing.get(key)
        if record is None or record["worker"] != worker:
            raise ValueError("worker %r is not processing key %r" % (worker, key))
        del self.processing[key]
        self.workers[worker]["busy"] = None
        self.served[key] = self.served.get(key, 0) + 1
        version = record["version"]

        if success:
            self.failures.pop(key, None)
            self.backoff.pop(key, None)
            if key in self.pending:
                pending_version = self.pending.pop(key)
                self.dirty[key] = pending_version
                self.queue.append(key)
                self.first_wait[key] = time
            else:
                self.first_wait.pop(key, None)
            return

        # Failed reconcile: error retry with exponential backoff.
        self.first_wait[key] = time
        failures = self.failures.get(key, 0) + 1
        self.failures[key] = failures
        delay = min(self.base_delay * (2 ** (failures - 1)), self.max_delay)
        ready_time = time + delay
        self.retries.append(
            {
                "time": time,
                "key": key,
                "version": version,
                "failures": failures,
                "delay": delay,
                "ready_time": ready_time,
            }
        )
        if version < self.latest_version.get(key, version):
            # A newer event exists; this old-state retry may overwrite it.
            self.stale_retries.append(
                {
                    "time": time,
                    "key": key,
                    "retry_version": version,
                    "latest_version": self.latest_version[key],
                }
            )
        self._add_rate_limited(key, version, failures, ready_time, time)
        if key in self.pending:
            # A newer event arrived while processing: merge it into the
            # backoff entry so the retry carries the freshest version.
            pending_version = self.pending.pop(key)
            entry = self.backoff[key]
            entry.version = max(entry.version, pending_version)
            self._log_merge(time, key, pending_version, entry.version, "backoff")

    def worker_up(self, worker: str) -> None:
        self.workers[worker] = {"busy": None, "up": True}

    def worker_crash(self, worker: str, time: float) -> None:
        state = self.workers.get(worker)
        if state is None or not state["up"]:
            return
        state["up"] = False
        state["busy"] = None
        # In-flight items of the crashed worker return to the front.
        lost = [
            (key, rec)
            for key, rec in self.processing.items()
            if rec["worker"] == worker
        ]
        for key, rec in reversed(lost):
            del self.processing[key]
            self.dirty[key] = rec["version"]
            self.queue.insert(0, key)
            self.crash_requeues.append(
                {"time": time, "worker": worker, "key": key, "version": rec["version"]}
            )

    # ------------------------------------------------------------------ internals

    def _add_rate_limited(
        self, key: str, version: int, failures: int, ready_time: float, time: float
    ) -> None:
        existing = self.backoff.get(key)
        if existing is not None:
            # Merge: keep the earlier expiry, the freshest version, and the
            # highest failure count (client-go delaying-queue behaviour).
            existing.version = max(existing.version, version)
            existing.failures = max(existing.failures, failures)
            existing.ready_time = min(existing.ready_time, ready_time)
            self._log_merge(time, key, version, existing.version, "backoff")
        else:
            self.backoff[key] = BackoffEntry(key, version, failures, ready_time)

    def _advance_time(self, time: float) -> None:
        """Fire backoff entries whose delay has expired, in ready order."""
        self.time = time
        while True:
            ready = [e for e in self.backoff.values() if e.ready_time <= time]
            if not ready:
                return
            ready.sort(key=lambda e: (e.ready_time, e.key))
            for entry in ready:
                del self.backoff[entry.key]
                if entry.version < self.latest_version.get(entry.key, entry.version):
                    self.stale_retries.append(
                        {
                            "time": time,
                            "key": entry.key,
                            "retry_version": entry.version,
                            "latest_version": self.latest_version[entry.key],
                        }
                    )
                self.dirty[entry.key] = entry.version
                self.queue.append(entry.key)

    def _schedule(self, time: float) -> None:
        """One scheduling round: idle workers pull from the queue head."""
        assignments = []
        for worker in sorted(self.workers):
            state = self.workers[worker]
            if not state["up"] or state["busy"] is not None or not self.queue:
                continue
            key = self.queue.pop(0)
            version = self.dirty.pop(key)
            self.processing[key] = {"worker": worker, "version": version, "since": time}
            state["busy"] = key
            waited = time - self.first_wait.pop(key, time)
            self.wait_samples.append(
                {"key": key, "version": version, "enqueued_at": time - waited,
                 "served_at": time, "waited": waited}
            )
            assignments.append({"worker": worker, "key": key, "version": version})

        occupancy: Dict[str, int] = {}
        for key in self.queue:
            occupancy[key] = occupancy.get(key, 0) + 1
        for key in self.processing:
            occupancy[key] = occupancy.get(key, 0) + 1
        for key, count in occupancy.items():
            self._occupancy_totals[key] = self._occupancy_totals.get(key, 0) + count
        self._occupancy_slots += sum(occupancy.values())

        self._round_no += 1
        self.rounds.append(
            {
                "round": self._round_no,
                "time": time,
                "assignments": assignments,
                "queue_depth": len(self.queue),
                "backoff_depth": len(self.backoff),
                "occupancy": occupancy,
            }
        )

    def _log_merge(self, time: float, key: str, incoming: int, merged: int, where: str) -> None:
        self.merges.append(
            {"time": time, "key": key, "incoming_version": incoming,
             "merged_version": merged, "location": where}
        )

    # ------------------------------------------------------------------ persistence

    def snapshot(self) -> Dict[str, Any]:
        """Serialize queue state so a restarted controller can recover."""
        from .persistence import snapshot

        return snapshot(self)

    def restore(self, state: Dict[str, Any]) -> None:
        from .persistence import restore

        restore(self, state)

    # ------------------------------------------------------------------ report

    def report(self) -> Dict[str, Any]:
        occupancy = {}
        if self._occupancy_slots:
            for key, count in sorted(self._occupancy_totals.items()):
                occupancy[key] = count / float(self._occupancy_slots)

        starved = []
        for sample in self.wait_samples:
            if sample["waited"] >= self.starve_threshold:
                starved.append(
                    {"key": sample["key"], "waited": sample["waited"],
                     "enqueued_at": sample["enqueued_at"],
                     "served_at": sample["served_at"], "pending": False}
                )
        for key, since in self.first_wait.items():
            if key in self.dirty or key in self.pending or key in self.backoff:
                waited = self.time - since
                if waited >= self.starve_threshold:
                    starved.append(
                        {"key": key, "waited": waited, "enqueued_at": since,
                         "served_at": None, "pending": True}
                    )

        total_served = sum(self.served.values())
        hot_keys = []
        if total_served:
            for key, count in sorted(self.served.items()):
                if count / float(total_served) >= self.hot_share and total_served > 1:
                    hot_keys.append(
                        {"key": key, "served": count,
                         "share": count / float(total_served)}
                    )

        return {
            "rounds": self.rounds,
            "occupancy": occupancy,
            "starved": starved,
            "hot_keys": hot_keys,
            "retries": self.retries,
            "stale_retries": self.stale_retries,
            "merges": self.merges,
            "crash_requeues": self.crash_requeues,
            "recovery_order": list(self.recovery_order),
        }
