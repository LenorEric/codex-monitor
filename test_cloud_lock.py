import io
import json
import threading
from unittest import mock

import monitor_cloud_lock
from monitor_cloud import CloudError, CryptoBox
from monitor_cloud_lock import CLOUD_LOCK_PATH
from monitor_webdav_log import WebDavLog
from test_cloud_contract import CloudContractFixture


class Clock:
    def __init__(self):
        self.wall = 1800000000
        self.elapsed = 1000

    def time(self):
        return self.wall

    def monotonic(self):
        return self.elapsed

    def advance(self, seconds):
        self.wall += seconds
        self.elapsed += seconds


class CloudLockTests(CloudContractFixture):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.clock_patch = mock.patch.object(monitor_cloud_lock, "time", self.clock)
        self.clock_patch.start()
        self.addCleanup(self.clock_patch.stop)

    def record(self):
        return json.loads(self.files[CLOUD_LOCK_PATH][0])

    def abandon(self, client):
        client.access_lock.stop.set()
        client.access_lock.worker.join(2)
        self.assertFalse(client.access_lock.worker.is_alive())

    def test_native_lock_is_short_and_not_held_during_operation(self):
        client = self.client()
        client.acquire_file_lock()
        self.assertIsNone(self.token)
        self.assertEqual(self.record(), {"writing": 0, "owner": client.access_lock.owner, "expiresAt": self.clock.wall + 300})
        client.put("one", b"one")
        client.put("two", b"two")
        self.assertIsNone(self.token)
        self.assertTrue(all(headers["Timeout"] == "Second-60" for method, _, headers in self.calls if method == "LOCK"))
        self.assertEqual(sum(method == "LOCK" for method, _, _ in self.calls), 2)
        client.release_file_lock()
        self.assertEqual(self.record(), {"writing": 0})
        self.assertFalse(client.access_lock.worker.is_alive())
        self.assertEqual(sum(method == "LOCK" for method, _, _ in self.calls), 3)
        with self.assertRaises(CloudError):
            client.get("one")

    def test_expired_writer_is_replaced_and_old_owner_cannot_write_or_release(self):
        first, second = self.client(), self.client()
        first.acquire_file_lock()
        first.put("payload", b"before")
        self.abandon(first)
        self.clock.advance(300)
        second.acquire_file_lock()
        second.put("payload", b"after")
        replacement = self.files[CLOUD_LOCK_PATH]
        with self.assertRaises(CloudError):
            first.put("payload", b"stale")
        with self.assertRaises(CloudError):
            first.release_file_lock()
        self.assertEqual(self.files[CLOUD_LOCK_PATH], replacement)
        self.assertEqual(self.files["payload"][0], b"after")
        second.release_file_lock()

    def test_missing_expiry_and_malformed_status_are_rejected_and_preserved(self):
        for state in ({"writing": 0, "owner": "legacy"}, {"writing": 1, "owner": "legacy"}, {"writing": 1},
                {"writing": 0, "owner": "x", "expiresAt": True}, {"writing": 0, "owner": "x", "expiresAt": 1.5},
                {"writing": 0, "owner": "x", "expiresAt": "0"}, {"writing": 0, "owner": "x", "expiresAt": -1},
                {"writing": 0, "expiresAt": 0}):
            with self.subTest(state=state):
                self.files[CLOUD_LOCK_PATH] = json.dumps(state).encode(), '"old"'
                before = self.files[CLOUD_LOCK_PATH]
                with self.assertRaisesRegex(CloudError, "Invalid cloud lock status"):
                    self.client().acquire_file_lock()
                self.assertEqual(self.files[CLOUD_LOCK_PATH], before)
                self.assertIsNone(self.token)

    def test_expiry_boundary_and_renewal_preserve_writing_state(self):
        self.files[CLOUD_LOCK_PATH] = json.dumps({"writing": 1, "owner": "dead", "expiresAt": self.clock.wall}).encode(), '"old"'
        client = self.client()
        client.acquire_file_lock()
        client.put("payload", b"one")
        self.clock.advance(240)
        client.access_lock.renew()
        self.assertEqual(self.record(), {"writing": 1, "owner": client.access_lock.owner, "expiresAt": self.clock.wall + 300})
        client.release_file_lock()

    def test_monotonic_expiry_survives_backward_wall_clock_adjustment(self):
        client = self.client()
        client.acquire_file_lock()
        self.abandon(client)
        self.clock.elapsed += 300
        self.clock.wall -= 3600
        with self.assertRaisesRegex(CloudError, "expired"):
            client.get("payload")
        with self.assertRaises(CloudError):
            client.release_file_lock()

    def test_renewal_failure_stops_access_and_preserves_expiring_record(self):
        client = self.client()
        client.acquire_file_lock()
        before = self.files[CLOUD_LOCK_PATH]
        with mock.patch.object(client.access_lock, "_write", side_effect=CloudError("offline", 502)):
            with self.assertRaises(CloudError):
                client.access_lock.renew()
        calls = len(self.calls)
        with self.assertRaisesRegex(CloudError, "unusable"):
            client.put("payload", b"blocked")
        self.assertEqual(len(self.calls), calls)
        with self.assertRaises(CloudError):
            client.release_file_lock()
        self.assertEqual(self.files[CLOUD_LOCK_PATH], before)
        self.assertIsNone(self.token)

    def test_late_renewal_response_does_not_resurrect_expired_operation(self):
        self.timeout = "Infinite"
        client = self.client()
        client.acquire_file_lock()
        self.abandon(client)
        self.clock.advance(240)
        original = client.access_lock._write
        def late_response(*args):
            result = original(*args)
            self.clock.advance(61)
            return result
        with mock.patch.object(client.access_lock, "_write", side_effect=late_response), self.assertRaisesRegex(CloudError, "expired"):
            client.access_lock.renew()
        with self.assertRaisesRegex(CloudError, "unusable"):
            client.put("payload", b"blocked")
        with self.assertRaises(CloudError):
            client.release_file_lock()

    def test_renewal_racing_replacement_cannot_overwrite_successor(self):
        self.reentrant = True
        first, second = self.client(), self.client()
        first.acquire_file_lock()
        self.abandon(first)
        original = first.access_lock._write
        def replace(state, etag, token, deadline):
            self.clock.advance(301)
            second.acquire_file_lock()
            return original(state, etag, token, deadline)
        with mock.patch.object(first.access_lock, "_write", side_effect=replace), self.assertRaises(CloudError):
            first.access_lock.renew()
        self.assertEqual(self.record()["owner"], second.access_lock.owner)
        with self.assertRaises(CloudError):
            first.release_file_lock()
        second.release_file_lock()

    def test_replaced_owner_is_rejected_on_renewal_before_further_access(self):
        first = self.client()
        first.acquire_file_lock()
        first.put("payload", b"before")
        self.files[CLOUD_LOCK_PATH] = json.dumps({"writing": 0, "owner": "replacement", "expiresAt": self.clock.wall + 300}).encode(), '"replacement"'
        with self.assertRaisesRegex(CloudError, "ownership changed"):
            first.access_lock.renew()
        before = len(self.calls)
        with self.assertRaisesRegex(CloudError, "unusable"):
            first.put("payload", b"stale")
        self.assertEqual(len(self.calls), before)
        self.assertIsNotNone(first.access_lock.failure)
        self.assertEqual(self.files["payload"][0], b"before")
        with self.assertRaises(CloudError):
            first.release_file_lock()

    def test_payload_batch_uses_operation_lease_without_per_file_lock_requests(self):
        client = self.client()
        client.acquire_file_lock()
        try:
            client.put("one", b"one")
            before = len(self.calls)
            client.get("one")
            client.put("two", b"two")
            client.get("two")
            client.ensure_directories("batch")
            client.list("batch")
            client.delete("one")
            self.assertEqual([(method, path) for method, path, _ in self.calls[before:]],
                [("GET", "one"), ("PUT", "two"), ("GET", "two"), ("MKCOL", "batch"), ("PROPFIND", "batch"), ("DELETE", "one")])
            self.assertTrue(all(path == CLOUD_LOCK_PATH for method, path, _ in self.calls if method in {"LOCK", "UNLOCK"}))
        finally:
            client.release_file_lock()

    def test_renewal_does_not_add_payload_conditions_or_retries(self):
        client = self.client()
        client.acquire_file_lock()
        client.put("payload", b"before")
        original = client._send_request
        triggered = False
        def renew_before_send(method, path, *args, **kwargs):
            nonlocal triggered
            if path == "payload" and method == "PUT" and not triggered:
                triggered = True
                self.clock.advance(240)
                client.access_lock.renew()
            return original(method, path, *args, **kwargs)
        before = len(self.calls)
        with mock.patch.object(client, "_send_request", side_effect=renew_before_send):
            client.put("payload", b"after", etag=self.files["payload"][1])
        writes = [headers for method, path, headers in self.calls[before:] if method == "PUT" and path == "payload"]
        self.assertEqual(len(writes), 1)
        self.assertNotIn("If", writes[0])
        self.assertIn("If-Match", writes[0])
        with self.assertRaises(CloudError):
            client.put("payload", b"wrong", etag='"wrong-payload-etag"')
        self.assertEqual(self.files["payload"][0], b"after")
        client.release_file_lock()

    def test_network_failures_retry_same_local_payload_with_bounded_attempts(self):
        client = self.client()
        client.acquire_file_lock()
        client.access_lock.prepare("PUT")
        original = client._send_request
        attempts = []
        def fail_payload(method, path, *args, **kwargs):
            if path == "payload":
                attempts.append((method, args[0]))
                raise CloudError("response lost", 502, category="network")
            return original(method, path, *args, **kwargs)
        with mock.patch.object(client, "_send_request", side_effect=fail_payload):
            with self.assertRaises(CloudError):
                client.put("payload", b"ambiguous")
            self.assertEqual(attempts, [("PUT", b"ambiguous")] * 3)
        client.release_file_lock()

    def test_successful_uploads_without_etags_have_no_readback(self):
        self.omit_etags = True
        client = self.client()
        client.acquire_file_lock()
        try:
            client.access_lock.prepare("PUT")
            before = len(self.calls)
            client.put("payload", b"accepted")
            client.put("stream", b"streamed")
            self.assertEqual([(method, path) for method, path, _ in self.calls[before:]], [("PUT", "payload"), ("PUT", "stream")])
        finally:
            client.release_file_lock()

    def test_lost_upload_response_retries_identical_bytes_without_get(self):
        client = self.client()
        client.acquire_file_lock()
        try:
            client.access_lock.prepare("PUT")
            original = client._send_request
            uploads = []
            def lose_response(method, path, data, headers, *args, **kwargs):
                result = original(method, path, data, headers, *args, **kwargs)
                if path == "stream" and method == "PUT":
                    uploads.append(data)
                    if len(uploads) == 1:
                        raise CloudError("response lost", 502, category="network")
                return result
            before = len(self.calls)
            with mock.patch.object(client, "_send_request", side_effect=lose_response):
                client.put("stream", b"retry the complete file", create=True)
            self.assertEqual(uploads, [b"retry the complete file"] * 2)
            self.assertEqual([(method, path) for method, path, _ in self.calls[before:]], [("PUT", "stream")] * 2)
            self.assertEqual(self.files["stream"][0], b"retry the complete file")
        finally:
            client.release_file_lock()

    def test_business_uploads_do_not_get_the_uploaded_objects(self):
        client = self.client()
        client.acquire_file_lock()
        try:
            client.access_lock.prepare("PUT")
            before = len(self.calls)
            manager = self.manager()
            box = CryptoBox("", CryptoBox.descriptor(""))
            with mock.patch.object(manager, "_connection", return_value=(client, box)), mock.patch.object(manager, "_account_with", side_effect=CloudError("HTTP 404", 404)):
                manager.release_account("account", b"{}", {}, "Empty", ready=False)
            manager._upload_skill_package(client, box, b"skill bytes", "a" * 64)
            from monitor_packages import publish
            package, compressed, descriptor = "a" * 64, b"payload", {"version": 1}
            publish(manager, client, box, "machine", package, compressed, descriptor)
            self.assertFalse(any(method == "GET" for method, _, _ in self.calls[before:]))
        finally:
            client.release_file_lock()

    def test_metadata_accounting_and_renewal_errors_do_not_leak_secrets(self):
        client = self.client()
        client.transfer_category = "payload"
        client.diagnostic_log = WebDavLog(self.root / "metadata.log")
        client._diagnostic_secrets += ("private-renewal-secret",)
        client.acquire_file_lock()
        self.assertTrue(all(transfer["category"] == "metadata" for transfer in client.transfers))
        with mock.patch.object(client.access_lock, "_write", side_effect=CloudError("offline private-renewal-secret", 502)), self.assertRaises(CloudError):
            client.access_lock.renew()
        self.assertNotIn("private-renewal-secret", client.diagnostic_log.path.read_text())
        with self.assertRaises(CloudError):
            client.release_file_lock()

    def test_stranded_infinite_native_lock_still_requires_manual_recovery(self):
        self.files[CLOUD_LOCK_PATH] = json.dumps({"writing": 0, "owner": "dead", "expiresAt": self.clock.wall - 1}).encode(), '"old"'
        self.token = "opaquelocktoken:stranded"
        self.tokens.add(self.token)
        before = self.files[CLOUD_LOCK_PATH]
        with self.assertRaises(CloudError) as blocked:
            self.client().acquire_file_lock()
        self.assertEqual(blocked.exception.http_status, 423)
        self.assertEqual(blocked.exception.category, "lock")
        self.assertEqual(self.files[CLOUD_LOCK_PATH], before)
        self.assertEqual(self.token, "opaquelocktoken:stranded")

    def test_ignored_conditions_do_not_block_or_generate_probes(self):
        self.ignore_tagged_etags = self.ignore_if_match = True
        client = self.client()
        client.acquire_file_lock()
        client.put("payload", b"compatible")
        self.assertEqual(client.get("payload")[0], b"compatible")
        client.release_file_lock()
        self.assertFalse(any("probe" in path for _, path, _ in self.calls))
        self.assertEqual(self.record(), {"writing": 0})

    def test_missing_etags_and_unsupported_native_lock_use_owner_lease(self):
        self.omit_etags = True
        for status in (405, 501):
            with self.subTest(status=status):
                self.native_status = status
                client = self.client()
                client.acquire_file_lock()
                self.assertEqual(self.record()["owner"], client.access_lock.owner)
                self.assertIsNone(client.put("payload", b"no etags"))
                self.assertEqual(client.get("payload"), (b"no etags", None))
                self.assertEqual(client.get_if_changed("payload", None), (b"no etags", None))
                self.assertIsNone(client.put("stream", b"streamed"))
                self.assertEqual(client.get("stream"), (b"streamed", None))
                client.access_lock.renew()
                client.release_file_lock()
                self.assertEqual(self.record(), {"writing": 0})

    def test_background_renewal_during_blocked_request_keeps_log_correlation(self):
        entered, renewed = threading.Event(), threading.Event()
        clock = self.clock
        class WakeOnRequest(threading.Event):
            def wait(event, timeout=None):
                if not renewed.is_set():
                    if not entered.wait(2):
                        return True
                    clock.advance(240)
                    return False
                return super().wait(timeout)
        client = self.client()
        client.diagnostic_log = WebDavLog(self.root / "lease.log")
        client.diagnostic_log.context.operation_id = "parent-operation"
        client.access_lock.operation_id = "parent-operation"
        client.access_lock.stop = WakeOnRequest()
        self.files["payload"] = b"download", '"payload"'
        original_log, original_send = client.access_lock._log, client._send_request
        def record(event, **fields):
            original_log(event, **fields)
            if event == "lease_renewed":
                renewed.set()
        def block(method, path, *args, **kwargs):
            if method == "GET" and path == "payload":
                entered.set()
                self.assertTrue(renewed.wait(3))
            return original_send(method, path, *args, **kwargs)
        with mock.patch.object(client.access_lock, "_log", side_effect=record), mock.patch.object(client, "_send_request", side_effect=block):
            client.acquire_file_lock()
            self.assertEqual(client.get("payload")[0], b"download")
            self.assertEqual(self.record()["expiresAt"], clock.wall + 300)
            client.release_file_lock()
        records = [json.loads(line) for line in client.diagnostic_log.path.read_text().splitlines()]
        self.assertTrue(any(item["event"] == "lease_renewed" for item in records))
        self.assertTrue(all(item["operationId"] == "parent-operation" for item in records))
        self.assertFalse(client.access_lock.worker.is_alive())

    def test_disabled_native_lock_skips_lock_and_unlock_while_using_owner_lease(self):
        client = self.client(useNativeLock=False)
        client.acquire_file_lock()
        self.assertEqual(self.record(), {"writing": 0, "owner": client.access_lock.owner, "expiresAt": self.clock.wall + 300})
        client.put("payload", b"one")
        self.assertEqual(self.record()["writing"], 1)
        self.assertEqual(client.get("payload")[0], b"one")
        self.clock.advance(240)
        client.access_lock.renew()
        self.assertEqual(self.record(), {"writing": 1, "owner": client.access_lock.owner, "expiresAt": self.clock.wall + 300})
        client.release_file_lock()
        self.assertEqual(self.record(), {"writing": 0})
        self.assertFalse(any(method in {"LOCK", "UNLOCK"} for method, _, _ in self.calls))
        self.assertIsNone(self.token)

    def test_disabled_native_lock_respects_other_clients_native_lock_and_active_lease(self):
        # Case A: Another client holds a native LOCK on sync-lock.json.
        self.files[CLOUD_LOCK_PATH] = json.dumps({"writing": 0, "owner": "dead", "expiresAt": self.clock.wall - 1}).encode(), '"old"'
        self.token = "opaquelocktoken:other"
        self.tokens.add(self.token)
        before = self.files[CLOUD_LOCK_PATH]
        no_native = self.client(useNativeLock=False)
        with self.assertRaises(CloudError) as blocked:
            no_native.acquire_file_lock()
        self.assertEqual(blocked.exception.http_status, 423)
        self.assertEqual(blocked.exception.category, "lock")
        self.assertFalse(no_native.access_lock.claimed)
        self.assertEqual(self.files[CLOUD_LOCK_PATH], before)
        self.assertEqual(self.token, "opaquelocktoken:other")
        self.assertFalse(any(method in {"LOCK", "UNLOCK"} for method, _, _ in self.calls))

        # Case B: Another client holds an active cooperative lease without a native lock.
        self.tokens.clear()
        self.token = None
        self.files[CLOUD_LOCK_PATH] = json.dumps({"writing": 0, "owner": "other-owner", "expiresAt": self.clock.wall + 300}).encode(), '"active"'
        self.calls.clear()
        with self.assertRaises(CloudError) as busy:
            self.client(useNativeLock=False).acquire_file_lock()
        self.assertEqual(busy.exception.http_status, 423)
        self.assertEqual(busy.exception.category, "lock")
        self.assertFalse(any(method in {"LOCK", "UNLOCK", "PUT"} for method, _, _ in self.calls))

        # Case C: A useNativeLock=False client holds an active lease; a native-lock client respects it, then acquires after release.
        self.files[CLOUD_LOCK_PATH] = b'{"writing":0}', '"idle"'
        first = self.client(useNativeLock=False)
        first.acquire_file_lock()
        second = self.client(useNativeLock=True)
        self.calls.clear()
        with self.assertRaises(CloudError) as peer_busy:
            second.acquire_file_lock()
        self.assertEqual(peer_busy.exception.http_status, 423)
        self.assertEqual(peer_busy.exception.category, "lock")
        self.assertFalse(any(method in {"LOCK", "UNLOCK", "PUT"} for method, _, _ in self.calls))
        first.release_file_lock()
        second_retry = self.client(useNativeLock=True)
        second_retry.acquire_file_lock()
        self.assertEqual(self.record()["owner"], second_retry.access_lock.owner)
        second_retry.release_file_lock()

        # Case D: While a useNativeLock=False client holds a lease, another client's native LOCK blocks renew/prepare/release cleanly.
        for operation in ("renew", "prepare", "release"):
            with self.subTest(operation=operation):
                self.files[CLOUD_LOCK_PATH] = b'{"writing":0}', '"idle"'
                holder = self.client(useNativeLock=False)
                holder.acquire_file_lock()
                snapshot = self.files[CLOUD_LOCK_PATH]
                self.token = f"opaquelocktoken:peer-{operation}"
                self.tokens.add(self.token)
                with self.assertRaises(CloudError) as op_blocked:
                    if operation == "renew":
                        holder.access_lock.renew()
                    elif operation == "prepare":
                        holder.put("payload", b"blocked")
                    else:
                        holder.release_file_lock()
                self.assertEqual(op_blocked.exception.http_status, 423)
                self.assertEqual(op_blocked.exception.category, "lock")
                self.assertEqual(self.files[CLOUD_LOCK_PATH], snapshot)
                self.tokens.clear()
                self.token = None
                if operation != "release":
                    holder.access_lock.stop.set()
                    holder.access_lock.worker.join(2)

    def test_use_native_lock_config_round_trip_and_ui(self):
        from pathlib import Path
        from monitor_dashboard import dashboard_cloud_status
        manager = self.manager("config")
        self.assertTrue(manager.config()["webdav"]["useNativeLock"])
        self.assertTrue(manager.editable_config()["webdav"]["useNativeLock"])
        self.assertTrue(manager.redacted_status()["webdav"]["useNativeLock"])
        self.assertTrue(dashboard_cloud_status(manager.redacted_status())["webdav"]["useNativeLock"])

        # Legacy config.json omitting useNativeLock defaults to True.
        raw = json.loads(manager.config_path.read_text(encoding="utf-8"))
        raw["webdav"].pop("useNativeLock", None)
        manager.config_path.write_text(json.dumps(raw), encoding="utf-8")
        reloaded = manager.reload_config()["config"]
        self.assertTrue(reloaded["webdav"]["useNativeLock"])
        self.assertTrue(manager.redacted_status()["webdav"]["useNativeLock"])

        # Updating config with useNativeLock=False persists and updates queue generation.
        base_webdav = {key: manager.config()["webdav"][key] for key in ("enabled", "baseUrl", "username", "remoteRoot", "skillsAutoUpload", "usageDataAutoSync", "allowOptimisticWrites")}
        gen_before = manager._queue_generation()
        updated = manager.update_config({"server": manager.config()["server"], "webdav": {**base_webdav, "useNativeLock": False}})
        self.assertFalse(updated["config"]["webdav"]["useNativeLock"])
        self.assertFalse(json.loads(manager.config_path.read_text(encoding="utf-8"))["webdav"]["useNativeLock"])
        self.assertFalse(manager.redacted_status()["webdav"]["useNativeLock"])
        self.assertFalse(dashboard_cloud_status(manager.redacted_status())["webdav"]["useNativeLock"])
        self.assertNotEqual(manager._queue_generation(), gen_before)

        # Omitting useNativeLock in update_config preserves the current setting.
        preserved = manager.update_config({"server": manager.config()["server"], "webdav": base_webdav})
        self.assertFalse(preserved["config"]["webdav"]["useNativeLock"])

        # Non-boolean useNativeLock is rejected.
        bad = json.loads(manager.config_path.read_text(encoding="utf-8"))
        bad["webdav"]["useNativeLock"] = "false"
        with self.assertRaisesRegex(CloudError, "Unsupported WebDAV config"):
            manager._validate_config(bad)

        html = Path("management.html").read_text(encoding="utf-8")
        self.assertIn('id="webdavUseNativeLock" type="checkbox"', html)
        self.assertIn('useNativeLock:document.getElementById("webdavUseNativeLock").checked', html)
