import shutil
import threading
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from monitor_accounts import auth_fingerprint
from monitor_banked_resets import BANKED_RESETS_ENDPOINT, BankedResets
from monitor_common import USAGE_ENDPOINT, UsageNetworkError


class BankedResetTests(unittest.TestCase):
    def setUp(self):
        folder = Path.cwd() / "tmp" / f"test-banked-resets-{uuid.uuid4().hex}"
        folder.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, folder)
        self.path = folder / "banked_resets.json"
        auth_path = folder / "auth.json"
        auth_path.write_bytes(b"{}")
        profiles = [{"id": slot, "label": slot, "ready": True, "identity": {"accountId": "oai"}} for slot in ("active", "duplicate")]
        accounts = SimpleNamespace(lock=threading.RLock(), manifest={"accounts": profiles, "activeAccountId": "active"}, auth_path=auth_path,
                                   _find=lambda slot: next((profile for profile in profiles if profile["id"] == slot), None))
        self.state = SimpleNamespace(accounts=accounts, cloud=SimpleNamespace(usage_account_id=lambda slot: "shared", account_transition_targets=lambda slot: False),
                                     stop_event=threading.Event(), refresh_quota_after_banked_reset=Mock())
        self.now = 1_800_000_000
        self.expires = self.now + 3600
        self.reset = self.now + 576000
        self.worker = self.new_worker()

    def new_worker(self):
        worker = BankedResets(self.state, self.path, lambda: self.now)
        worker._headers = Mock(return_value=({}, auth_fingerprint(b"{}")))
        worker._request = Mock(return_value={"available_count": 1, "credits": [
            {"id": "credit", "reset_type": "codex_rate_limits", "status": "available", "expires_at": self.expires, "title": "Full reset (Weekly + 5 hr)"}
        ]})
        return worker

    def enable_with_credit(self):
        self.worker.configure("duplicate", True)
        self.worker.tick()
        self.worker._request.assert_called_once_with("GET", BANKED_RESETS_ENDPOINT, {})
        self.worker._headers.assert_called_once_with("active", "shared", force_refresh=False, require_enabled=False)
        self.worker._request.reset_mock()

    def observe(self, offset, short=20, weekly=10):
        self.now = self.expires - 3600 + offset
        self.worker.observe("shared", {"5h": {"usedPercent": short, "resetAt": self.reset, "unavailable": short is None},
                                       "7d": {"usedPercent": weekly, "resetAt": self.reset}}, self.now)

    def quota(self, short=20, weekly=10):
        return {"plan_type": "plus", "rate_limit": {
            "primary_window": None if short is None else {"limit_window_seconds": 18000, "used_percent": short, "reset_at": self.reset},
            "secondary_window": {"limit_window_seconds": 604800, "used_percent": weekly, "reset_at": self.reset},
        }}

    def test_inventory_backoff_survives_restart_with_auto_reset_off(self):
        self.worker._request.side_effect = UsageNetworkError("offline")
        for wait in (15, 15, 43200):
            self.worker.tick()
            self.assertEqual(self.worker.records["shared"]["nextPoll"], self.now + wait)
            self.assertEqual(self.worker.tick(), wait)
            self.now += wait
        self.worker = self.new_worker()
        self.worker._request.return_value = {"available_count": 0, "credits": []}
        self.worker.tick()
        self.assertEqual(self.worker.records["shared"]["lastSuccess"], self.now)
        self.assertEqual(self.worker.tick(), 86400)

    def test_full_reset_expiries_are_read_with_auto_reset_off(self):
        legacy = {"credits": {"legacy": self.expires}}
        self.worker._save("shared", legacy)
        self.assertEqual(self.worker.full_reset_expiries(), {})
        payload = self.worker._request.return_value
        payload["credits"].extend(
            payload["credits"][0] | {"id": str(index), "title": title, "expires_at": self.expires - index}
            for index, title in enumerate(("Partial reset", None, 1, "full reset"), start=1)
        )
        self.assertEqual(self.worker.tick(), 0)
        self.worker._request.assert_called_once_with("GET", BANKED_RESETS_ENDPOINT, {})
        self.assertEqual(self.new_worker().full_reset_expiries(), {"shared": [self.expires]})
        self.assertFalse(self.worker.enabled("shared"))
        self.observe(3500)
        self.worker.tick()
        self.assertEqual(self.worker._request.call_count, 1)
        self.now = self.expires
        self.assertEqual(self.worker.full_reset_expiries(), {})

    def test_stable_weekly_only_window_redeems_at_start_of_final_hour(self):
        self.enable_with_credit()
        for offset in range(-900, 1, 180):
            self.observe(offset, short=None)
        self.worker._request.side_effect = [self.quota(short=None), {"code": "reset"}]
        self.worker.tick()
        calls = self.worker._request.call_args_list
        self.assertEqual(calls[0].args[:2], ("GET", USAGE_ENDPOINT))
        self.assertEqual(calls[1].args[:2], ("POST", BANKED_RESETS_ENDPOINT + "/consume"))
        self.assertEqual(calls[1].args[3]["credit_id"], "credit")
        self.assertEqual(self.worker.records["shared"]["credits"], {})
        self.assertEqual(self.worker.full_reset_expiries(), {})
        self.state.refresh_quota_after_banked_reset.assert_called_once_with("shared")

    def test_change_defers_until_five_minutes_and_network_retry_reuses_key(self):
        self.enable_with_credit()
        for offset in range(2700, 3301, 180):
            self.observe(offset, short=offset // 180)
        self.observe(3299, short=20)
        self.assertEqual(self.worker.tick(), 1)
        self.now += 1
        self.worker._request.side_effect = [self.quota(), UsageNetworkError("timeout"), self.quota(), {"code": "already_redeemed"}]
        self.worker.tick()
        self.now += 15
        self.worker.tick()
        posts = [call.args[3] for call in self.worker._request.call_args_list if call.args[0] == "POST"]
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0], posts[1])

    def test_weekly_condition_is_rechecked_and_disable_leaves_inventory_polling(self):
        self.enable_with_credit()
        self.observe(3300)
        self.worker._request.return_value = self.quota(weekly=1)
        self.worker.tick()
        self.worker._request.assert_called_once_with("GET", USAGE_ENDPOINT, {})
        self.worker._request.reset_mock()
        self.worker.configure("duplicate", False)
        self.now += 86400
        self.worker.tick()
        self.worker._request.assert_called_once_with("GET", BANKED_RESETS_ENDPOINT, {})

    def test_provider_decline_waits_for_a_change_in_quota(self):
        self.enable_with_credit()
        self.observe(3300)
        self.worker._request.side_effect = [self.quota(), {"code": "nothing_to_reset"}, self.quota(short=21), {"code": "reset"}]
        self.worker.tick()
        self.assertIn("credit", self.worker.records["shared"]["credits"])
        self.observe(3310)
        self.worker.tick()
        self.assertEqual(self.worker._request.call_count, 2)
        self.observe(3320, short=21)
        self.worker.tick()
        self.assertEqual(self.worker._request.call_count, 4)
        self.state.refresh_quota_after_banked_reset.assert_called_once_with("shared")


if __name__ == "__main__":
    unittest.main()
