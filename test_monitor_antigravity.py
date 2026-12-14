import hashlib
import json
import re
import shutil
import subprocess
import threading
import time
import unittest
import uuid
from contextlib import nullcontext
from pathlib import Path
from unittest import mock

import monitor_refresh_prompts
from monitor_antigravity import ACCOUNT_PREFIX, UNSTARTED_RESET_AGE_SECONDS, AntigravityError, AntigravityNetworkError, AntigravityQuota, account_id_from_log, quota_windows, read_quota, reset_needs_start, wake_window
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
        self.assertEqual(windows, {"5h": {"usedPercent": 50, "resetAt": 0, "plan": "unknown"}})

    def test_refresh_prompt_cycles_cover_all_topics_without_repeating_at_the_boundary(self):
        with mock.patch.object(monitor_refresh_prompts, "_remaining", []), mock.patch.object(monitor_refresh_prompts, "_previous", None):
            first = [monitor_refresh_prompts.next_refresh_prompt() for _ in range(100)]
            second = [monitor_refresh_prompts.next_refresh_prompt() for _ in range(100)]
        self.assertTrue(all(re.search(r"Do not use tools\.[0-9]{3}$", prompt) for prompt in first + second))
        first_topics = [prompt[:-3] for prompt in first]
        second_topics = [prompt[:-3] for prompt in second]
        self.assertEqual(len(set(first_topics)), 100)
        self.assertEqual(set(first_topics), set(second_topics))
        self.assertNotEqual(first_topics[-1], second_topics[0])

    def test_refresh_prompt_preserves_leading_zeroes(self):
        with mock.patch.object(monitor_refresh_prompts.random, "randrange", return_value=7):
            self.assertTrue(monitor_refresh_prompts.next_refresh_prompt().endswith("Do not use tools.007"))

    def test_wake_uses_hydrogen_low_and_a_shared_prompt(self):
        proc = mock.MagicMock()
        proc.__enter__.return_value = proc
        proc.poll.side_effect = [None, 0]
        proc.wait.return_value = 0

        def start(_, **kwargs):
            kwargs["stdout"].write(b'{"event":"result","result":{"status":"SUCCESS"}}\n')
            return proc

        prompt = "Explain what a process ID identifies."
        with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)), \
                mock.patch("monitor_antigravity.subprocess.Popen", side_effect=start) as launch, \
                mock.patch("monitor_antigravity.account_id_from_log", return_value=self.account), \
                mock.patch("monitor_antigravity.next_refresh_prompt", return_value=prompt):
            self.assertTrue(wake_window("agy", self.account, lambda: True, threading.Event(), lambda _: None))
        args = launch.call_args.args[0]
        self.assertEqual(args[args.index("--model") + 1], "gemini-4-hydrogen-low")
        self.assertEqual(json.loads(proc.stdin.write.call_args.args[0])["message"]["content"], prompt)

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

    def test_reset_coalesces_and_retry_cooldown_survives_restart(self):
        now = int(time.time())
        expired = now - 90
        old = {label: {"usedPercent": 20, "resetAt": expired, "plan": "unknown"} for label in ("5h", "7d")}
        ready = {label: value | {"usedPercent": 0, "resetAt": 0} for label, value in old.items()}
        self.monitor.accept(self.account, old, expired - 1)
        self.monitor.configure(self.account, {"sessionRefresh": {"fiveHour": {"enabled": True, "windowsUtc": []}, "sevenDay": {"enabled": True}}})
        self.monitor.accept(self.account, ready, now)
        renewed = {label: value | {"resetAt": now + 7200} for label, value in ready.items()}
        with mock.patch("monitor_antigravity.SESSION_REFRESH_MAX_ATTEMPTS", 2), \
                mock.patch("monitor_antigravity.time.time", return_value=now) as clock, \
                mock.patch("monitor_antigravity.wake_window", side_effect=lambda _, account, claim, stop, ignore: claim()) as wake, \
                mock.patch("monitor_antigravity.read_quota", side_effect=[(self.account, ready), (self.account, ready), (self.account, renewed)]):
            stopped = threading.Event()
            self.monitor.refresh("agy", self.account, ready, stopped)
            restarted = AntigravityQuota(self.store, threading.RLock(), lambda: None)
            restarted.refresh("agy", self.account, ready, stopped)
            self.assertEqual(wake.call_count, 2)
            self.assertEqual(restarted.data["profiles"][self.account]["refreshAttempts"], {
                label: {"boundary": expired, "count": 2, "retryAt": now + 3600} for label in ("5h", "7d")})
            clock.return_value = now + 3600
            restarted.refresh("agy", self.account, ready, stopped)
        self.assertEqual(wake.call_count, 3)
        self.assertEqual(restarted.data["profiles"][self.account]["refreshAttempts"], {})
        self.assertEqual(ANTIGRAVITY_POLL_INTERVAL_SECONDS, 900)

    def test_old_reset_timestamp_can_start_a_window_without_prior_observations(self):
        now = int(time.time())
        threshold = now - UNSTARTED_RESET_AGE_SECONDS
        self.assertFalse(reset_needs_start(threshold, now))
        self.assertFalse(reset_needs_start(None, now))
        self.assertTrue(reset_needs_start(threshold - 1, now))
        windows = {"7d": {"usedPercent": 0, "resetAt": threshold - 1, "plan": "unknown"}}
        self.monitor.accept(self.account, windows, now)
        self.monitor.configure(self.account, {"sessionRefresh": {"fiveHour": {"enabled": False, "windowsUtc": []}, "sevenDay": {"enabled": True}}})
        self.assertIsNone(self.monitor.snapshot()["accounts"][0]["windows"]["7d"]["resetAt"])
        local, _ = self.store.datasets()
        self.assertIsNone(local[0]["windows"]["7d"]["resetAt"])
        used = {"7d": windows["7d"] | {"usedPercent": 25}}
        with mock.patch("monitor_antigravity.time.time", return_value=now), \
                mock.patch("monitor_antigravity.wake_window", side_effect=lambda _, account, claim, stop, ignore: claim()) as wake, \
                mock.patch("monitor_antigravity.read_quota", side_effect=[(self.account, windows), (self.account, used)]):
            for ignored in (None, threshold, now - 60):
                self.monitor.refresh("agy", self.account, {"7d": windows["7d"] | {"resetAt": ignored}}, threading.Event())
            self.monitor.refresh("agy", self.account, used, threading.Event())
            wake.assert_not_called()
            self.monitor.refresh("agy", self.account, windows, threading.Event())
        self.assertEqual(wake.call_count, 2)
        self.assertEqual(self.monitor.refresh_status, "Gemini quota window no longer needs a restart.")

    def test_transcript_updates_refresh_now_and_expiry_preserves_the_next_poll(self):
        def transcript(app, conversation):
            path = self.root / ".gemini" / app / "brain" / conversation / ".system_generated" / "logs" / "transcript.jsonl"
            path.parent.mkdir(parents=True)
            path.write_bytes(b"initial\n")
            return path

        desktop = transcript("antigravity", "desktop")
        cli = transcript("antigravity-cli", "cli")
        internal = transcript("antigravity-cli", "monitor-wake")
        self.monitor.refresh_conversations.add("monitor-wake")
        stopping = threading.Event()
        clock, polls = 0, []

        def wait(seconds):
            nonlocal clock
            previous, clock = clock, clock + seconds
            for when, path in ((20, desktop), (82, cli), (100, internal), (400, desktop)):
                if previous < when <= clock:
                    path.write_bytes(f"updated transcript at {when}\n".encode())
            if clock > 1390:
                stopping.set()

        def read(_):
            polls.append(clock)
            return self.account, {}

        with mock.patch("monitor_antigravity.Path.home", return_value=self.root), \
                mock.patch("monitor_antigravity.time.monotonic", side_effect=lambda: clock), \
                mock.patch("monitor_antigravity.time.time", side_effect=lambda: 100000 + clock), \
                mock.patch.object(self.monitor.event, "wait", side_effect=wait), \
                mock.patch("monitor_antigravity.find_agy", return_value="agy"), \
                mock.patch("monitor_antigravity.read_quota", side_effect=read), \
                mock.patch.object(self.monitor, "accept"):
            self.monitor.run(stopping, ANTIGRAVITY_POLL_INTERVAL_SECONDS, ACTIVE_ACCOUNT_POLL_INTERVAL_SECONDS)
        self.assertEqual(polls, [0, 90, 180, 400, 490, 1390])

    def test_network_failure_retries_then_uses_active_interval_until_recovery(self):
        now = int(time.time())
        self.monitor.accept(self.account, {"5h": {"usedPercent": 20, "resetAt": now + 3600, "plan": "unknown"}}, now)
        last_success = self.monitor.snapshot()
        stopping = threading.Event()
        clock, attempts = 0, []

        def wait(seconds):
            nonlocal clock
            clock += seconds
            if clock > 992:
                stopping.set()
            return stopping.is_set()

        def run(command, **kwargs):
            attempts.append(clock)
            if len(attempts) == 2:
                raise subprocess.TimeoutExpired(command, kwargs["timeout"])
            if len(attempts) <= 3:
                return subprocess.CompletedProcess(command, 1, b"", b'Error: Eligibility check failed: Post "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist": EOF')
            if len(attempts) == 4:
                self.assertEqual(self.monitor.snapshot(), last_success | {"error": "Antigravity quota query failed due to a network error."})
            return subprocess.CompletedProcess(command, 0, b"{}", b"")

        with mock.patch("monitor_antigravity.Path.home", return_value=self.root), \
                mock.patch("monitor_antigravity.time.monotonic", side_effect=lambda: clock), \
                mock.patch.object(stopping, "wait", side_effect=wait), mock.patch.object(self.monitor.event, "wait", side_effect=wait), \
                mock.patch("monitor_antigravity.find_agy", return_value="agy"), \
                mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)), \
                mock.patch("monitor_antigravity.subprocess.run", side_effect=run), \
                mock.patch("monitor_antigravity.account_id_from_log", return_value=self.account), \
                mock.patch("monitor_antigravity.quota_windows", return_value={}):
            self.monitor.run(stopping, ANTIGRAVITY_POLL_INTERVAL_SECONDS, ACTIVE_ACCOUNT_POLL_INTERVAL_SECONDS)
        self.assertEqual(attempts, [0, 1, 2, 92, 992])
        self.assertIsNone(self.monitor.error)

    def test_accept_keeps_last_accepted_value_until_drop_is_confirmed_or_discarded(self):
        from datetime import datetime, timezone
        base = 1797150000
        reset = base + 3600
        stamps = [datetime.fromtimestamp(base + i * 90, timezone.utc).isoformat() for i in range(6)]
        with mock.patch("monitor_antigravity.now_iso", side_effect=stamps):
            self.monitor.accept(self.account, {"5h": {"usedPercent": 50, "resetAt": reset, "plan": "unknown"}}, base)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 50)
            self.monitor.accept(self.account, {"5h": {"usedPercent": 49, "resetAt": reset, "plan": "unknown"}}, base + 90)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 50)
            self.monitor.accept(self.account, {"5h": {"usedPercent": 51, "resetAt": reset, "plan": "unknown"}}, base + 180)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 51)
            self.monitor.accept(self.account, {"5h": {"usedPercent": 49, "resetAt": reset, "plan": "unknown"}}, base + 270)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 51)
            self.monitor.accept(self.account, {"5h": {"usedPercent": 49, "resetAt": reset, "plan": "unknown"}}, base + 360)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 49)
        local, _ = self.store.datasets()
        self.assertEqual([row["windows"]["5h"]["usedPercent"] for row in local], [50, 51, 49])

    def test_temp_directory_ignores_cleanup_errors(self):
        with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)) as temp_dir, \
                mock.patch("monitor_antigravity.subprocess.run", return_value=subprocess.CompletedProcess(["agy"], 0, b"{}", b"")), \
                mock.patch("monitor_antigravity.account_id_from_log", return_value=self.account), \
                mock.patch("monitor_antigravity.quota_windows", return_value={}):
            read_quota("agy")
        self.assertEqual(temp_dir.call_args.kwargs, {"prefix": "monitor-agy-", "ignore_cleanup_errors": True})

        proc = mock.MagicMock()
        proc.__enter__.return_value = proc
        proc.poll.side_effect = [None, 0]
        proc.wait.return_value = 0

        def start(_, **kwargs):
            kwargs["stdout"].write(b'{"event":"result","result":{"status":"SUCCESS"}}\n')
            return proc

        with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)) as temp_dir, \
                mock.patch("monitor_antigravity.subprocess.Popen", side_effect=start), \
                mock.patch("monitor_antigravity.account_id_from_log", return_value=self.account), \
                mock.patch("monitor_antigravity.next_refresh_prompt", return_value="ping"):
            self.assertTrue(wake_window("agy", self.account, lambda: True, threading.Event(), lambda _: None))
        self.assertEqual(temp_dir.call_args.kwargs, {"prefix": "monitor-agy-", "ignore_cleanup_errors": True})

    def test_network_failure_detection_covers_proxy_tls_and_log_without_false_positives(self):
        for stderr in (
            b"proxyconnect tcp: tls: unexpected EOF",
            b"wsarecv: An existing connection was forcibly closed by the remote host.",
        ):
            with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)), \
                    mock.patch("monitor_antigravity.subprocess.run", return_value=subprocess.CompletedProcess(["agy"], 1, b"", stderr)):
                with self.assertRaises(AntigravityNetworkError):
                    read_quota("agy")

        for log_content in (
            b"E1214 14:56:44.000 client.go:1] rpc error: code = Unavailable desc = transport is closing\n",
            b"E1214 14:56:44.000 http.go:2] dial tcp 127.0.0.1:8970: connectex: connection refused\n",
        ):
            log_path = self.root / "agy.log"
            log_path.write_bytes(log_content)
            with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)), \
                    mock.patch("monitor_antigravity.subprocess.run", return_value=subprocess.CompletedProcess(["agy"], 1, b"", b"Error: query failed")):
                with self.assertRaises(AntigravityNetworkError):
                    read_quota("agy")

        (self.root / "agy.log").write_bytes(
            b"W1214 14:56:44.000 store.go:34] Terminal sandbox unavailable\n"
            b"E1214 14:56:44.000 server.go:2390] Failed to load MCP config: context canceled\n"
            b"E1214 14:56:44.000 errorreport.go:287] You are not logged into Antigravity.\n"
        )
        with mock.patch("monitor_antigravity.tempfile.TemporaryDirectory", return_value=nullcontext(self.root)), \
                mock.patch("monitor_antigravity.subprocess.run", return_value=subprocess.CompletedProcess(["agy"], 1, b"", b"Error: not authenticated")):
            with self.assertRaises(AntigravityError) as ctx:
                read_quota("agy")
            self.assertNotIsInstance(ctx.exception, AntigravityNetworkError)

    def test_accept_force_settles_and_updates_snapshot_after_three_consecutive_drops(self):
        from datetime import datetime, timezone
        base = 1797150000
        reset = base + 3600
        stamps = [datetime.fromtimestamp(base + i * 900, timezone.utc).isoformat() for i in range(4)]
        with mock.patch("monitor_antigravity.now_iso", side_effect=stamps):
            for index, percent in enumerate((50, 49, 48)):
                self.monitor.accept(self.account, {"5h": {"usedPercent": percent, "resetAt": reset, "plan": "unknown"}}, base + index * 900)
                self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 50)
            self.monitor.accept(self.account, {"5h": {"usedPercent": 47, "resetAt": reset, "plan": "unknown"}}, base + 2700)
            self.assertEqual(self.monitor.snapshot()["accounts"][0]["windows"]["5h"]["usedPercent"], 47)
        local, _ = self.store.datasets()
        self.assertEqual([row["windows"]["5h"]["usedPercent"] for row in local], [50, 49, 48, 47])
