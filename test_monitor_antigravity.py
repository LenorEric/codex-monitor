import hashlib
import json
import shutil
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

from monitor_antigravity import ACCOUNT_PREFIX, AntigravityQuota, account_id_from_log, quota_windows
from monitor_canonical import CanonicalDataStore
from monitor_dashboard import ACTIVE_ACCOUNT_POLL_INTERVAL_SECONDS, ANTIGRAVITY_POLL_INTERVAL_SECONDS
from monitor_usage_sync import record_key, validate_sync_operation


class AntigravityTests(unittest.TestCase):
    def setUp(self):
        self.root = Path.cwd() / "tmp" / f"test-antigravity-{uuid.uuid4().hex}"
        self.root.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, self.root)
        self.store, self.monitor = self.make_monitor("first")
        self.account = ACCOUNT_PREFIX + "a" * 64
        self.other = ACCOUNT_PREFIX + "b" * 64

    def make_monitor(self, machine):
        lock = threading.RLock()
        store = CanonicalDataStore(self.root / f"{machine}.sqlite3", machine, lambda _: "v3:codex", lock)
        self.addCleanup(store.index.close)
        monitor = AntigravityQuota(store, lock, lambda: None)
        store.account_mapper = monitor.map_account
        return store, monitor

    def test_identity_and_quota_validation(self):
        log = self.root / "agy.log"
        log.write_bytes(b"OAuth: authenticated successfully as User@example.com\n")
        self.assertEqual(account_id_from_log(log), ACCOUNT_PREFIX + hashlib.sha256(b"user@example.com").hexdigest())
        with log.open("ab") as stream:
            stream.write(b"OAuth: authenticated successfully as Other@example.com\n")
        self.assertIsNone(account_id_from_log(log))
        windows = quota_windows({"command": {"name": "usage", "data": {"groups": [{"buckets": [
            {"id": "gemini-5h", "remaining_fraction": .5, "reset_time": "1970-01-01T00:00:00Z"},
            {"id": "gemini-weekly", "remaining_fraction": .8, "disabled": True},
            {"id": "3p-weekly", "remaining_fraction": .6},
        ]}]}}})
        self.assertEqual(windows, {"5h": {"usedPercent": 50, "resetAt": None, "plan": "unknown"}})

    def test_account_attribution_rename_and_unchanged_quota_transport(self):
        now = int(time.time())
        self.monitor.accept(self.account, {"5h": {"usedPercent": 20, "resetAt": now + 3600, "plan": "unknown"}}, now)
        self.monitor.accept(self.other, {"5h": {"usedPercent": 5, "resetAt": now + 3600, "plan": "unknown"}}, now)
        self.monitor.configure(self.account, {"label": "Work"})
        self.assertEqual(self.monitor.snapshot()["activeAccountId"], self.other)
        local, tokens = self.store.datasets()
        self.assertEqual({row["accountLabel"] for row in local}, {"Work", self.monitor.map_account(self.other)[1]})
        self.assertFalse(tokens)
        with self.store.index.transaction() as db:
            records = [json.loads(data) for (data,) in db.execute("SELECT data FROM upload_buffer")]
        for record in records:
            row = record["row"]
            self.assertNotIn("accountLabel", row)
            self.assertNotIn("accountSlotId", row)
            validate_sync_operation({"action": "upsert", "key": record_key("quota", row), "record": record})
        destination, remote = self.make_monitor("second")
        self.assertTrue(destination.import_package("root", "first", "sample", records))
        self.assertFalse(destination.datasets()[0])
        merged, tokens = destination.datasets("merged")
        self.assertEqual({row["sync"]["accountId"] for row in merged}, {self.account, self.other})
        self.assertTrue(all(row["accountLabel"] == remote.map_account(row["sync"]["accountId"])[1] for row in merged))
        self.assertFalse(tokens)

    def test_reset_coalesces_and_claim_survives_restart(self):
        now = int(time.time())
        expired = now - 90
        old = {label: {"usedPercent": 20, "resetAt": expired, "plan": "unknown"} for label in ("5h", "7d")}
        ready = {label: value | {"usedPercent": 0, "resetAt": None} for label, value in old.items()}
        self.monitor.accept(self.account, old, expired - 1)
        self.monitor.configure(self.account, {"sessionRefresh": {"fiveHour": {"enabled": True, "windowsUtc": []}, "sevenDay": {"enabled": True}}})
        self.monitor.accept(self.account, ready, now)
        with mock.patch("monitor_antigravity.wake_window", side_effect=lambda _, account, claim, stop: claim()) as wake, \
                mock.patch("monitor_antigravity.read_quota", return_value=(self.account, ready)):
            stopped = threading.Event()
            self.monitor.refresh("agy", self.account, ready, stopped)
            restarted = AntigravityQuota(self.store, threading.RLock(), lambda: None)
            restarted.refresh("agy", self.account, ready, stopped)
        self.assertEqual(wake.call_count, 1)
        self.assertEqual(restarted.data["profiles"][self.account]["attempted"], {"5h": expired, "7d": expired})
        self.assertEqual(ANTIGRAVITY_POLL_INTERVAL_SECONDS, 10 * ACTIVE_ACCOUNT_POLL_INTERVAL_SECONDS)
