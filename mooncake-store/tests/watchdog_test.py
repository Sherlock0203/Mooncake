"""Unit tests for local SubMaster watchdog decisions."""

import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import mooncake_monitor as monitor


def reply(**overrides):
    return {
        "registration": 19,
        "etcd_reachable": True,
        "leader": True,
        "business_expected": True,
        "business": 0,
        "completed": 0,
        "running": 1,
        "cvm": 0,
        "replay": 0,
    } | overrides


class ObservationTest(unittest.TestCase):
    def test_polling_socket_alone_does_not_confirm_an_instance_failure(self):
        observation = monitor.Observation(1, 5)
        for now in range(12):
            self.assertEqual(
                observation.update(now, None, None), ("socket-unavailable", False)
            )

    def test_frozen_process_requires_three_observations_and_elapsed_time(self):
        observation = monitor.Observation(1, 5)
        for now in range(5):
            self.assertEqual(
                observation.update(now, None, None, frozen=True), ("frozen", False)
            )
        self.assertEqual(
            observation.update(5, None, None, frozen=True), ("frozen", True)
        )
        observation.update(10, None, None, frozen=True)
        self.assertEqual(observation.failures, 1)

    def test_cvm_health_and_etcd_failure_take_distinct_paths(self):
        observation = monitor.Observation(1, 5)
        for now in range(7):
            self.assertFalse(observation.update(now, None, reply(replay=now))[1])
        self.assertEqual(
            observation.update(7, None, reply(replay=7)), ("cvm-stalled", True)
        )
        self.assertEqual(
            observation.update(8, None, reply(etcd_reachable=False)),
            ("etcd-unavailable", False),
        )

    def test_business_probe_and_rpc_completion_must_both_stall(self):
        observation = monitor.Observation(1, 5)
        for now in range(8):
            sample = reply(cvm=now, replay=now, completed=now)
            self.assertEqual(observation.update(now, None, sample), (None, False))
        for now in range(8, 14):
            sample = reply(cvm=now, replay=now, completed=7)
            self.assertFalse(observation.update(now, None, sample)[1])
        self.assertEqual(
            observation.update(14, None, reply(cvm=14, replay=14, completed=7)),
            ("business-stalled", True),
        )

    def test_replay_stall_reports_without_isolating_instance(self):
        observation = monitor.Observation(1, 5)
        for now in range(12):
            result = observation.update(now, None, reply(cvm=now, business=now))
        self.assertEqual(result, ("replay-stalled", False))
        for now in range(12, 15):
            self.assertEqual(
                observation.update(now, None, reply(cvm=now, business=now, replay=now)),
                (None, False),
            )
        self.assertEqual(observation.failures, 0)


class AdmissionTest(unittest.TestCase):
    def setUp(self):
        self.etcd = Mock()
        self.admission = monitor.Admission(
            self.etcd,
            {
                "cluster_id": "unit",
                "master_id": "a",
                "minimum_surviving_hosts": 1,
            },
        )

    def test_wrong_generation_never_charges_budget_or_writes(self):
        self.etcd.get.return_value = {"value": monitor.b64('{"generation":2}')}
        self.assertEqual(
            self.admission.fence({"generation": 1}, exited=False), "replaced"
        )
        self.etcd.txn.assert_not_called()

    def test_live_fence_checks_host_count_and_all_revisions_in_one_txn(self):
        admission = self.admission
        active = {
            "generation": 7,
            "state": "Allowed",
            "pid": 1000,
            "start_id": "boot:1000:20",
        }

        def kv(key, value, revision):
            return {
                "key": monitor.b64(key),
                "value": monitor.b64(monitor.json_value(value)),
                "create_revision": str(revision),
                "mod_revision": str(revision),
            }

        membership = kv(admission.member, {"host_id": "host-a"}, 10)
        self.etcd.get.side_effect = {
            admission.record: kv(admission.record, active, 10),
            admission.member: membership,
            admission.budget: kv(admission.budget, {}, 11),
        }.get
        self.etcd.members.return_value = [
            membership,
            kv(admission.member_prefix + "same-host", {"host_id": "host-a"}, 21),
        ]
        pending = {
            **active,
            "revision": "10",
            "host": "host-a",
            "reason": "frozen",
            "event": "new-event",
        }
        self.assertEqual(admission.fence(pending, exited=False), "budget")
        self.etcd.txn.assert_not_called()
        peer = admission.member_prefix + "b"
        self.etcd.members.return_value.append(kv(peer, {"host_id": "host-b"}, 24))
        self.etcd.txn.return_value = True
        self.assertEqual(admission.fence(pending, exited=False), "confirmed")
        compares, record, event, unregister, budget = self.etcd.txn.call_args.args
        self.assertEqual(
            {monitor.unb64(item["key"]): item["target"] for item in compares},
            {
                admission.record: "MOD",
                admission.member: "CREATE",
                admission.budget: "MOD",
                peer: "CREATE",
            },
        )
        self.assertEqual(monitor.decoded(record["request_put"])["state"], "Fenced")
        self.assertEqual(monitor.decoded(event["request_put"])["reason"], "frozen")
        self.assertEqual(
            monitor.unb64(unregister["request_delete_range"]["key"]), admission.member
        )
        self.assertEqual(monitor.decoded(budget["request_put"])["event"], "new-event")

        self.etcd.get.side_effect = {
            admission.record: kv(admission.record, active, 10),
            admission.member: None,
            admission.budget: None,
        }.get
        self.assertEqual(
            admission.fence({**pending, "revision": "0"}, exited=True), "confirmed"
        )
        event = self.etcd.txn.call_args.args[2]["request_put"]
        self.assertEqual(monitor.decoded(event)["registration_revision"], "10")

    def test_fencing_an_unregistered_launch_needs_no_host_budget(self):
        admission = self.admission
        value = {
            "generation": 2,
            "state": "Starting",
            "pid": 1000,
            "start_id": "this-launch",
        }
        row = {"value": monitor.b64(monitor.json_value(value)), "mod_revision": "12"}
        self.etcd.get.side_effect = {admission.record: row, admission.member: None}.get
        self.etcd.txn.return_value = True
        pending = {
            **value,
            "reason": "startup-no-response",
            "revision": "0",
            "event": "e",
        }
        self.assertEqual(admission.fence(pending, exited=False), "confirmed")
        self.etcd.members.assert_not_called()
        event = self.etcd.txn.call_args.args[2]["request_put"]
        self.assertEqual(monitor.decoded(event)["registration_revision"], "0")

    def test_open_handoff_holds_same_id_until_owner_changes(self):
        record = {"state": "Fenced", "reason": "frozen"}

        def rows(prefix):
            if prefix == self.admission.member_prefix:
                return [{"key": monitor.b64(prefix + "b")}]
            return [{"value": monitor.b64('{"primary_id":"a"}')}]

        self.etcd.members.side_effect = rows
        self.assertTrue(self.admission.handoff_pending(record, 10))
        self.etcd.members.assert_called_with(self.admission.partition_prefix)
        self.etcd.members.reset_mock()
        self.assertTrue(self.admission.handoff_pending(record, 12))
        self.etcd.members.assert_not_called()
        self.etcd.members.side_effect = None
        self.etcd.members.return_value = [{"value": monitor.b64('{"primary_id":"b"}')}]
        self.assertFalse(self.admission.handoff_pending(record, 15))

    def test_last_member_can_return_after_live_fencing(self):
        record = {"state": "Fenced", "reason": "frozen"}
        self.etcd.members.return_value = []
        self.assertFalse(self.admission.handoff_pending(record, 15))


class LocalStateTest(unittest.TestCase):
    def test_restart_budget_survives_watchdog_restart_and_host_boot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "budget.json"
            budget = monitor.RestartBudget(path)
            self.assertTrue(budget.available(100))
            budget.record(100)
            self.assertFalse(monitor.RestartBudget(path).available(101))
            budget.record(102)
            budget.record(106)
            self.assertFalse(budget.available(110))
            self.assertTrue(budget.available(700))
            monitor.atomic_write(path, {"boot": "previous", "attempts": [1, 2, 3]})
            self.assertFalse(budget.available(1))
            self.assertTrue(budget.available(601))

    def test_pidfd_rejects_stale_process_identity(self):
        current = monitor.identity(os.getpid(), os.readlink("/proc/self/exe"))
        with monitor.checked_pidfd(current) as fd:
            self.assertIsNotNone(fd)
        with monitor.checked_pidfd({**current, "ticks": current["ticks"] + 1}) as fd:
            self.assertIsNone(fd)

    def test_socket_rejects_wrong_peer(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "health.sock"
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                server.bind(str(path))
                server.listen()

                def accept():
                    connection, _ = server.accept()
                    connection.close()

                thread = threading.Thread(target=accept)
                thread.start()
                try:
                    with self.assertRaisesRegex(OSError, "peer identity"):
                        monitor.probe(path, os.getpid() + 1, 0.2)
                finally:
                    thread.join(timeout=1)


if __name__ == "__main__":
    unittest.main()
