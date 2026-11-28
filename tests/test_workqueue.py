import unittest

from wqfair import Engine


def make_engine(**kwargs):
    defaults = {"base_delay": 1.0, "max_delay": 8.0, "starve_threshold": 5.0}
    defaults.update(kwargs)
    return Engine(**defaults)


class HotKeyTest(unittest.TestCase):
    """A burst of events for one key must merge, not flood the queue."""

    def test_same_key_merges_and_other_keys_get_served(self):
        engine = make_engine()
        events = [{"time": 0.0, "type": "worker_up", "worker": "w1"}]
        # Hot key fires 20 events before the worker ever finishes.
        for i in range(20):
            events.append(
                {"time": 0.0, "type": "enqueue", "key": "hot", "version": i + 1}
            )
        events.append({"time": 0.0, "type": "enqueue", "key": "cold", "version": 1})
        events.append(
            {"time": 1.0, "type": "complete", "worker": "w1", "key": "hot",
             "success": True}
        )
        events.append(
            {"time": 2.0, "type": "complete", "worker": "w1", "key": "cold",
             "success": True}
        )
        engine.run(events)
        report = engine.report()

        # 19 of the 20 hot events merged into existing entries.
        hot_merges = [m for m in report["merges"] if m["key"] == "hot"]
        self.assertEqual(len(hot_merges), 19)
        # The merged entry carries the freshest version.
        self.assertEqual(hot_merges[-1]["merged_version"], 20)
        # The queue never held 20 copies of the hot key.
        max_depth = max(r["queue_depth"] for r in report["rounds"])
        self.assertLessEqual(max_depth, 2)
        # The cold object was reconciled, not starved out.
        self.assertEqual(engine.served.get("cold"), 1)
        self.assertEqual(engine.served.get("hot"), 1)

    def test_hot_key_dominates_occupancy_and_is_flagged(self):
        engine = make_engine()
        # The hot key succeeds and re-enqueues constantly; the cold key
        # keeps failing, so its backoff (1, 2, 4, 8) leaves it waiting
        # while the single worker churns through hot reconciles.
        events = [
            {"time": 0.0, "type": "worker_up", "worker": "w1"},
            {"time": 0.0, "type": "enqueue", "key": "hot", "version": 1},
            {"time": 0.0, "type": "enqueue", "key": "cold", "version": 1},
            {"time": 1.0, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            # cold failure #1 (delay 1, ready at 3)
            {"time": 2.0, "type": "complete", "worker": "w1", "key": "cold",
             "success": False},
            {"time": 2.0, "type": "enqueue", "key": "hot", "version": 2},
            {"time": 3.0, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            # cold failure #2 (delay 2, ready at 6)
            {"time": 4.0, "type": "complete", "worker": "w1", "key": "cold",
             "success": False},
            {"time": 4.0, "type": "enqueue", "key": "hot", "version": 3},
            {"time": 5.0, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            {"time": 5.5, "type": "enqueue", "key": "hot", "version": 4},
            {"time": 6.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            # cold failure #3 (delay 4, ready at 11.5)
            {"time": 7.5, "type": "complete", "worker": "w1", "key": "cold",
             "success": False},
            {"time": 7.5, "type": "enqueue", "key": "hot", "version": 5},
            {"time": 8.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            {"time": 9.5, "type": "enqueue", "key": "hot", "version": 6},
            {"time": 10.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            # Cold's backoff expires at 11.5; this event triggers the round
            # that re-dispatches it to w1.
            {"time": 11.5, "type": "worker_up", "worker": "w2"},
            # cold failure #4 (delay 8, ready at 20.5)
            {"time": 12.5, "type": "complete", "worker": "w1", "key": "cold",
             "success": False},
            {"time": 12.5, "type": "enqueue", "key": "hot", "version": 7},
            {"time": 13.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            {"time": 14.5, "type": "enqueue", "key": "hot", "version": 8},
            {"time": 15.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            {"time": 16.5, "type": "enqueue", "key": "hot", "version": 9},
            {"time": 17.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            {"time": 18.5, "type": "enqueue", "key": "hot", "version": 10},
            {"time": 19.5, "type": "complete", "worker": "w1", "key": "hot",
             "success": True},
            # Cold's backoff expires at 20.5; w1 takes cold, w2 takes hot.
            {"time": 20.5, "type": "enqueue", "key": "hot", "version": 11},
            {"time": 21.5, "type": "complete", "worker": "w1", "key": "cold",
             "success": True},
            {"time": 22.5, "type": "complete", "worker": "w2", "key": "hot",
             "success": True},
        ]
        engine.run(events)
        report = engine.report()

        self.assertIn("hot", report["occupancy"])
        self.assertGreater(
            report["occupancy"]["hot"], report["occupancy"].get("cold", 0.0)
        )
        self.assertEqual([h["key"] for h in report["hot_keys"]], ["hot"])
        # Cold waited behind repeated hot retries and is reported starved.
        starved_keys = [s["key"] for s in report["starved"]]
        self.assertIn("cold", starved_keys)
        # Every failed hot reconcile produced an error retry record.
        self.assertEqual(len(report["retries"]), 4)
        delays = [r["delay"] for r in report["retries"]]
        self.assertEqual(delays, [1.0, 2.0, 4.0, 8.0])


class BackoffConflictTest(unittest.TestCase):
    """New events merging with pending backoff must not resurrect old state."""

    def test_new_event_merges_into_backoff_entry(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 1},
                {"time": 1.0, "type": "complete", "worker": "w1", "key": "a",
                 "success": False},
                # A newer event arrives while the retry is backing off.
                {"time": 1.5, "type": "enqueue", "key": "a", "version": 2},
                # Backoff expires at t=2.0; this event triggers the round
                # that re-dispatches the retry to the idle worker.
                {"time": 3.0, "type": "worker_up", "worker": "w2"},
                {"time": 4.0, "type": "complete", "worker": "w1", "key": "a",
                 "success": True},
            ]
        )
        report = engine.report()

        backoff_merges = [m for m in report["merges"] if m["location"] == "backoff"]
        self.assertEqual(len(backoff_merges), 1)
        self.assertEqual(backoff_merges[0]["merged_version"], 2)
        # The retry that eventually ran carried version 2, not stale version 1.
        served_versions = [
            a["version"]
            for r in report["rounds"]
            for a in r["assignments"]
            if a["key"] == "a"
        ]
        self.assertEqual(served_versions, [1, 2])
        self.assertEqual(report["stale_retries"], [])

    def test_stale_retry_is_flagged_when_newer_version_exists(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 1},
                # Newer version lands while v1 is still being processed.
                {"time": 0.5, "type": "enqueue", "key": "a", "version": 2},
                # v1 fails: its retry is older than the known latest version.
                {"time": 1.0, "type": "complete", "worker": "w1", "key": "a",
                 "success": False},
            ]
        )
        report = engine.report()

        self.assertEqual(len(report["stale_retries"]), 1)
        stale = report["stale_retries"][0]
        self.assertEqual(stale["retry_version"], 1)
        self.assertEqual(stale["latest_version"], 2)
        # The pending v2 merged into the backoff entry so the retry is fresh.
        self.assertEqual(engine.backoff["a"].version, 2)

    def test_backoff_merges_keep_earliest_ready_time(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "worker_up", "worker": "w2"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 1},
                {"time": 1.0, "type": "complete", "worker": "w1", "key": "a",
                 "success": False},
            ]
        )
        # First retry ready at t=2.0; simulate a second failure record that
        # would push readiness out to t=3.0 -- the earlier expiry must win.
        engine._add_rate_limited("a", 1, 2, 3.0, 1.5)
        self.assertEqual(engine.backoff["a"].ready_time, 2.0)
        self.assertEqual(engine.backoff["a"].failures, 2)


class WorkerRestartTest(unittest.TestCase):
    """Crashes and persistent recovery must not lose or reorder work."""

    def test_crash_requeues_in_flight_item_at_front(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 1},
                {"time": 0.0, "type": "enqueue", "key": "b", "version": 1},
                {"time": 0.5, "type": "worker_crash", "worker": "w1"},
            ]
        )
        report = engine.report()

        self.assertEqual(report["crash_requeues"][0]["key"], "a")
        # The crashed item is back at the head of the queue.
        self.assertEqual(engine.queue[0], "a")
        self.assertNotIn("a", engine.processing)

    def test_snapshot_restore_recovers_in_order(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 1},
                {"time": 0.0, "type": "enqueue", "key": "b", "version": 1},
                {"time": 0.0, "type": "enqueue", "key": "c", "version": 1},
                # "a" fails and lands in backoff; "b" is in flight; "c" waits.
                {"time": 1.0, "type": "complete", "worker": "w1", "key": "a",
                 "success": False},
                {"time": 1.0, "type": "snapshot"},
                {"time": 2.0, "type": "restore"},
            ]
        )
        report = engine.report()

        # Recovery order: in-flight "b" first, then queued "c", then the
        # backoff entry for "a".
        self.assertEqual(report["recovery_order"], ["b", "c", "a"])
        # The scheduling round right after restore hands "b" to the idle
        # worker, leaving "c" at the queue head.
        self.assertEqual(engine.processing["b"]["worker"], "w1")
        self.assertEqual(engine.queue, ["c"])
        self.assertEqual(engine.backoff["a"].ready_time, 2.0)
        self.assertEqual(engine.backoff["a"].version, 1)

    def test_restore_then_worker_restart_completes_work(self):
        engine = make_engine()
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "a", "version": 3},
                {"time": 0.0, "type": "enqueue", "key": "b", "version": 1},
                {"time": 0.5, "type": "worker_crash", "worker": "w1"},
                {"time": 0.5, "type": "snapshot"},
                {"time": 1.0, "type": "restore"},
                {"time": 1.0, "type": "worker_up", "worker": "w2"},
                {"time": 2.0, "type": "complete", "worker": "w2", "key": "a",
                 "success": True},
                {"time": 3.0, "type": "complete", "worker": "w2", "key": "b",
                 "success": True},
            ]
        )
        report = engine.report()

        # The crashed in-flight item "a" leads the recovery order.
        self.assertEqual(report["recovery_order"][0], "a")
        self.assertEqual(engine.served, {"a": 1, "b": 1})
        # Version survived the crash/restore round trip.
        versions = [
            a["version"]
            for r in report["rounds"]
            for a in r["assignments"]
            if a["key"] == "a"
        ]
        self.assertEqual(versions[-1], 3)


class StarvationTest(unittest.TestCase):
    def test_never_served_object_is_reported_pending(self):
        engine = make_engine(starve_threshold=2.0)
        engine.run(
            [
                {"time": 0.0, "type": "worker_up", "worker": "w1"},
                {"time": 0.0, "type": "enqueue", "key": "hot", "version": 1},
                {"time": 0.0, "type": "enqueue", "key": "cold", "version": 1},
                # The single worker stays busy with the hot key forever;
                # new hot events merge into the in-flight item.
                {"time": 10.0, "type": "enqueue", "key": "hot", "version": 2},
            ]
        )
        report = engine.report()

        pending = [s for s in report["starved"] if s["pending"]]
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["key"], "cold")
        self.assertEqual(pending[0]["waited"], 10.0)


if __name__ == "__main__":
    unittest.main()
