import http.server
import base64
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import unittest
import urllib.error
import urllib.request
import uuid
import zipfile
import tomllib
from io import BytesIO, StringIO
from contextlib import closing, contextmanager
from unittest import mock
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import monitor_common
import codex_monitor_daemon
import monitor_codex_usage
import monitor_dashboard
import monitor_skills
import monitor_history
import monitor_quota
import monitor_session_refresh
import monitor_token_ledger
import monitor_tokens
import monitor_usage_sync
from monitor_accounts import AccountError, AccountManager, api_identity_id, atomic_write_json, auth_fingerprint, auth_identity, normalize_session_refresh, normalize_session_refresh_windows, parse_auth_bytes
from monitor_cloud import (
    AUTO_FETCH_INTERVAL_SECONDS, AUTO_PUSH_RETRY_SECONDS, AUTO_PUSH_STABLE_SECONDS,
    USAGE_SYNC_INTERVAL_SECONDS, CloudError, CloudManager, CryptoBox, WebDavClient,
    WEBDAV_MKCOL_RETRY_SECONDS, control_password_matches, hash_control_password, load_server_config, new_control_password_salt, normalized_webdav_identity, passphrase_hash, valid_passphrase_hash, webdav_passphrase_salt,
)
from monitor_skills import MANIFEST_FULL_REHASH_SECONDS, SkillError, SkillManager, _safe_name
from monitor_cloud_queue import CloudOperationQueue
from monitor_usage_sync import record_key, validate_sync_operation
from monitor_canonical import CanonicalDataStore
from monitor_codex_usage import (
    add_token_delta,
    calculate_token_costs,
    compact_monitor_state,
    compact_quota,
    collect_usage_sample,
    dashboard_html,
    dashboard_display,
    DashboardHTTPServer,
    empty_token_totals,
    is_client_disconnect,
    make_history_sample,
    parse_token_usage,
    poll_sleep_seconds,
    pricing_for_model,
    quota_history_windows,
    request_json,
    refresh_access_token,
    token_expired,
    UsageError,
)


def token_count_info(total):
    return {"total_token_usage": total, "last_token_usage": total}


def usage_records_from_sessions(sessions):
    # Build current event fixtures; the application no longer reads session baselines.
    return [{"schemaVersion": 2, "recordType": "usage", "eventId": f"{session['sessionId']}:{model}", "sessionId": session["sessionId"],
        "occurredAt": session.get("updatedAt"), "accountSlotId": session.get("accountSlotId"), "accountLabel": session.get("accountLabel"),
        "rawModel": model, "billingModel": model, "serviceTier": "default", "tokens": value.get("tokens", {}), "cost": value.get("cost", {})}
        for session in sessions for model, value in (session.get("byModel") or {"unknown": session}).items()]


def combined_account(state, auth=b"{}"):
    return {key: value for key, value in state.items() if key != "revisionId"} | {"auth": base64.b64encode(auth).decode(), "authSize": len(auth), "authSha256": hashlib.sha256(auth).hexdigest()}


class MonitorCodexUsageTests(unittest.TestCase):
    def test_script_prints_current_version_at_startup(self):
        root = Path(__file__).resolve().parent
        completed = subprocess.run([sys.executable, str(root / "codex_monitor_daemon.py"), "--help"], cwd=root, capture_output=True, text=True)
        version = json.loads((root / "package.json").read_text(encoding="utf-8"))["version"]

        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertTrue(completed.stdout.splitlines()[0].endswith(") Startup: validating Python libraries..."))
        self.assertTrue(any(line.endswith(f") Codex Usage Monitor v{version}") for line in completed.stdout.splitlines()))

    @classmethod
    def setUpClass(cls):
        # Tests must not contend with a user's running monitor.
        patcher = mock.patch.object(monitor_dashboard, "DASHBOARD_INSTANCE_NAME", "CodexMonitorTest-" + uuid.uuid4().hex)
        patcher.start()
        cls.addClassCleanup(patcher.stop)
        cls.enterClassContext(mock.patch("monitor_accounts.stop_windows_codex_processes"))

    def test_cloud_operations_queue_concurrent_calls_without_rejection(self):
        manager = object.__new__(CloudManager)
        manager._config = {"webdav": {}}
        manager._operation_lock = threading.RLock()
        manager._queue = CloudOperationQueue()
        started, release = threading.Event(), threading.Event()
        manager.test = mock.Mock(return_value={"passed": True})
        blocker = manager._queue.submit("blocker", lambda: (started.set(), release.wait(5)))
        try:
            self.assertTrue(started.wait(2))
            operation = manager.submit_operation("test")
            self.assertEqual(operation["public"]["status"], "queued")
            manager.test.assert_not_called()
            release.set()
            self.assertEqual(manager._queue.wait(operation), {"passed": True})
            manager.test.assert_called_once_with()
        finally:
            release.set()
            manager._queue.close()

    def test_cloud_maintenance_reports_each_network_outage_once(self):
        state = monitor_dashboard.UsageDashboardState.__new__(monitor_dashboard.UsageDashboardState)
        state.cloud = SimpleNamespace(maintenance_tick=mock.Mock(side_effect=(CloudError("offline", 502, category="network"), {"pushed": False, "fetched": False, "usageSynced": False}, CloudError("offline", 502, category="network"), {"pushed": False, "fetched": True, "usageSynced": False}, CloudError("offline", 502, category="network"))))
        state.cloud_maintenance_event = mock.Mock(wait=mock.Mock(side_effect=lambda _: setattr(state, "running", False) if state.cloud.maintenance_tick.call_count == 5 else None), clear=mock.Mock())
        state.cloud_maintenance_connection_failed = False
        state.running = True
        with mock.patch("sys.stderr", new_callable=StringIO) as stderr:
            state.run_cloud_maintenance()
        lines = stderr.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        for line in lines:
            self.assertRegex(line, r"^\[error\]\(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} [+-]\d{2}:\d{2}\) Cloud maintenance failed: offline$")

    def test_proxy_config_uses_urllib_scheme_names_and_all_proxy_fallback(self):
        with self.account_directory() as directory:
            (directory / "config.toml").write_text('HTTP_PROXY = "http-proxy:8080"\nALL_PROXY = "all-proxy:1080"\n', encoding="utf-8")
            self.assertEqual(monitor_common.load_proxy_config(directory), {"http": "http://http-proxy:8080", "https": "http://all-proxy:1080"})

    def test_non_windows_proxy_discovery_does_not_require_winreg(self):
        with mock.patch.object(monitor_common, "winreg", None), mock.patch("urllib.request.getproxies", return_value={"http": "proxy:8080", "all": "fallback:1080", "no": "localhost"}):
            self.assertEqual(monitor_common.load_windows_system_proxy(), {})
            self.assertEqual(monitor_common.load_environment_proxy(), {"http": "http://proxy:8080", "https": "http://fallback:1080"})

    def test_opener_uses_direct_connection_when_no_proxy_is_configured(self):
        with self.account_directory() as directory:
            with (
                mock.patch.object(monitor_common, "load_windows_system_proxy", return_value={}), mock.patch.object(monitor_common, "load_environment_proxy", return_value={}),
                mock.patch.object(monitor_common, "load_proxy_config", return_value={}), mock.patch("urllib.request.build_opener") as build_opener,
            ):
                monitor_common.opener_for(directory)
        self.assertEqual(build_opener.call_args.args[0].proxies, {})
        self.assertIsInstance(build_opener.call_args.args[1], monitor_common.SafeRedirectHandler)

    def test_opener_uses_system_proxy_when_configured(self):
        with self.account_directory() as directory:
            with (
                mock.patch.object(monitor_common, "load_windows_system_proxy", return_value={"http": "http://system-proxy:8080", "https": "http://system-proxy:8080"}),
                mock.patch.object(monitor_common, "load_environment_proxy") as environment_proxy, mock.patch.object(monitor_common, "load_proxy_config") as config_proxy,
                mock.patch("urllib.request.build_opener") as build_opener,
            ):
                monitor_common.opener_for(directory)
        self.assertEqual(build_opener.call_args.args[0].proxies, {"http": "http://system-proxy:8080", "https": "http://system-proxy:8080"})
        environment_proxy.assert_not_called()
        config_proxy.assert_not_called()


    def test_codex_home_expands_cross_platform_home_syntax(self):
        with mock.patch.dict("os.environ", {"CODEX_HOME": "~/.custom-codex"}):
            self.assertEqual(monitor_common.codex_home(), Path.home() / ".custom-codex")

    @contextmanager
    def account_directory(self):
        path = Path(__file__).parent / "tmp" / f"account-test-{uuid.uuid4().hex}"
        path.mkdir(parents=True)
        try:
            yield path
        finally:
            shutil.rmtree(path, ignore_errors=True)

    @staticmethod
    def skill_manager(codex_home, private, gemini):
        return SkillManager(codex_home, private, gemini, agents_skills=codex_home / ".agents" / "skills")

    @staticmethod
    def managed_skill_path(manager, name):
        manager.state["skills"][name] = {"shared": True, "installed": True}
        return manager.skills_root / name

    @staticmethod
    def complete_shared_unmanage(skills, name):
        _, package = skills.prepare_shared_unmanage(name)
        manifest, _ = skills.inspect_snapshot(package)
        return skills.unmanage(name, manifest["deletions"][name])

    def account_auth(self, account_id: str, refresh_token: str, **extra) -> dict:
        return {"auth_mode": "chatgpt", "tokens": {"account_id": account_id, "access_token": f"access-{account_id}", "id_token": f"id-{account_id}", "refresh_token": refresh_token}, **extra}

    def test_account_manager_bootstraps_current_account_without_changing_auth_bytes(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            original = json.dumps(self.account_auth("acct-a", "refresh-a", unknown={"kept": True}), separators=(",", ":")).encode()
            auth_path.write_bytes(original)
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            self.assertEqual(auth_path.read_bytes(), original)
            self.assertEqual((manager.root / "ppl-pro" / "auth.json").read_bytes(), original)
            self.assertEqual(manager.status()["items"][0]["label"], "Current account")
            self.assertEqual(manager.status()["activeAccountId"], "ppl-pro")
            self.assertNotIn("refresh-a", json.dumps(manager.status()))
            self.assertNotIn("access-acct-a", json.dumps(manager.status()))
            self.assertNotIn("acct-a", json.dumps(manager.status()))

    def test_account_manager_bootstraps_without_an_account_when_auth_is_missing(self):
        with self.account_directory() as directory:
            manager = AccountManager(directory / "auth.json", root=Path(directory / "auth.json").parent / "accounts")
            self.assertTrue(manager.status()["awaitingLogin"])
            self.assertIsNone(manager.status()["activeAccountId"])
            self.assertEqual(manager.status()["items"], [])

    def test_account_manager_new_login_and_switch_preserve_rotated_refresh_token(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-original")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-rotated", unknown="preserved")), encoding="utf-8")
            manager.reconcile_active_from_live()
            manager.create_account("Second")
            self.assertFalse(auth_path.exists())
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            self.assertFalse(manager.status()["awaitingLogin"])
            manager.switch("ppl-pro")
            restored = json.loads(auth_path.read_text(encoding="utf-8"))
            self.assertEqual(restored["tokens"]["refresh_token"], "refresh-rotated")
            self.assertEqual(restored["unknown"], "preserved")

    def test_account_activation_timeline_tracks_api_switches_and_survives_reload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            api_id = manager.create_account("API")["activeAccountId"]
            auth_path.write_text(json.dumps({"OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            self.assertFalse(manager.status()["awaitingLogin"])
            manager.switch("ppl-pro")
            manager.switch(api_id)

            expected = ["ppl-pro", api_id, "ppl-pro", api_id]
            self.assertEqual([row["accountSlotId"] for row in manager.attribution_timeline()], expected)
            self.assertEqual([row["accountSlotId"] for row in AccountManager(auth_path, root=Path(auth_path).parent / "accounts").attribution_timeline()], expected)

    def test_normal_account_config_changes_remain_common_without_changing_headers(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "old"\n\n[settings]\nlevel = 1\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.status()

            config_path.write_text('model = "new"\nadded = true\n\n[settings]\nlevel = 2\nextra = [1, 2]\n', encoding="utf-8")
            manager.status()

            self.assertEqual(tomllib.loads(manager.config_editor_payload()["commonToml"]), tomllib.loads(config_path.read_text(encoding="utf-8")))
            self.assertEqual(manager.active_account().get("configHeaderToml", ""), "")

    def test_normal_account_config_auto_update_tracks_only_registered_header_content(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "old"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.status()
            manager.update_common_account_header('registered = "old"\ncascade.key = "old"\narray = ["old"]\nremoved = true\n\n[provider]\nurl = "old"\n')

            config_path.write_text('model = "new"\nregistered = "new"\ncascade.key = "new"\narray = ["new"]\nnew_free = true\n\n[provider]\nurl = "new"\nextra = "included"\n\n[new_table]\nenabled = true\n', encoding="utf-8")
            self.assertTrue(manager.sync_config_from_disk())
            common_toml, header_toml = manager._config_editor_parts(manager.manifest["commonAccountHeaderToml"])

            self.assertEqual(tomllib.loads(common_toml), {"model": "new", "new_free": True, "new_table": {"enabled": True}})
            self.assertEqual(tomllib.loads(header_toml), {"registered": "new", "cascade": {"key": "new"}, "array": ["new"], "provider": {"url": "new", "extra": "included"}})

    def test_api_config_auto_update_keeps_unregistered_content_in_common_body(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps({"OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            config_path.write_text('model = "old"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.status()

            config_path.write_text('model = "new"\nnew_free = true\n\n[new_table]\nenabled = true\n', encoding="utf-8")
            self.assertFalse(manager.sync_config_from_disk())
            common_toml, header_toml = manager._config_editor_parts(manager.active_account().get("configHeaderToml", ""))

            self.assertEqual(tomllib.loads(common_toml), {"model": "new", "new_free": True, "new_table": {"enabled": True}})
            self.assertEqual(tomllib.loads(header_toml), {})

    def test_config_header_overlays_duplicate_body_values(self):
        manager = AccountManager.__new__(AccountManager)
        text = manager._compose_toml_parts('model = "body"\nbody_only = true\n\n[features]\ngoals = false\nbody_only = true\n\n[projects."C:\\\\Users\\\\Name"]\ntrust_level = "trusted"\n', 'model = "header"\n\n[features]\ngoals = true\nheader_only = true\n')
        merged = tomllib.loads(text)
        self.assertEqual(merged, {"model": "header", "body_only": True, "features": {"goals": True, "body_only": True, "header_only": True}, "projects": {"C:\\Users\\Name": {"trust_level": "trusted"}}})
        self.assertLess(text.index('model = "header"'), text.index('body_only = true'))

    def test_config_parts_reject_duplicates_within_one_part(self):
        manager = AccountManager.__new__(AccountManager)
        with self.assertRaises(AccountError):
            manager._validate_config_parts('model = "first"\nmodel = "second"\n')
        with self.assertRaises(AccountError):
            manager._validate_config_parts('', ('model = "first"\nmodel = "second"\n',))

    def test_manual_config_updates_normalize_repeated_empty_lines(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "old"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.update_common_config('model = "new"\n\n\n\n[settings]\nlevel = 1\n\n\n')
            saved = config_path.read_text(encoding="utf-8")
            self.assertNotIn("\n\n\n", saved)
            self.assertEqual(tomllib.loads(saved), {"model": "new", "settings": {"level": 1}})

    def test_config_disk_load_does_not_add_separators_between_entries(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "gpt-5"\nmodel_reasoning_effort = "high"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")

            for _ in range(3):
                common_toml, header_toml = manager._config_editor_parts()
                self.assertEqual(common_toml, 'model = "gpt-5"\nmodel_reasoning_effort = "high"\n')
                self.assertEqual(header_toml, "")
                manager.update_common_config(common_toml)

            self.assertEqual(config_path.read_text(encoding="utf-8"), 'model = "gpt-5"\nmodel_reasoning_effort = "high"\n')

    def test_toml_spacing_separates_tables_but_not_entries(self):
        manager = AccountManager.__new__(AccountManager)
        formatted = manager._format_toml('model = "gpt-5"\n\n[provider]\nname = "OpenAI"\n\nbase_url = "https://example.test"\n\n[features]\ngoals = true\n\njs_repl = false\n')
        self.assertEqual(formatted, 'model = "gpt-5"\n\n[provider]\nname = "OpenAI"\nbase_url = "https://example.test"\n\n[features]\ngoals = true\njs_repl = false\n')

    def test_toml_spacing_preserves_blank_lines_inside_multiline_values(self):
        manager = AccountManager.__new__(AccountManager)
        text = 'message = """first\n\nsecond"""\nvalues = [\n  1,\n\n  2,\n]\n\n[features]\ngoals = true\n'
        self.assertEqual(manager._format_toml(text), text)

    def test_account_switch_reuses_common_body_without_outgoing_header_keys(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps({"OPENAI_API_KEY": "sk-api-a"}), encoding="utf-8")
            config_path.write_text('model = "common"\napi_a = "a"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.status()
            manager.update_api_config("ppl-pro", 'api_a = "a"\n')
            api_header = manager.active_account()["configHeaderToml"]
            second_id = manager.create_account("Normal")["activeAccountId"]
            config_path.write_text('model = "common"\n', encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            manager.switch(second_id)
            self.assertEqual(tomllib.loads(config_path.read_text(encoding="utf-8")), {"model": "common"})
            self.assertEqual(manager._find("ppl-pro")["configHeaderToml"], api_header)

    def test_account_switch_updates_model_provider_in_latest_two_hundred_sessions_and_state(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            api_id = manager.create_account("API", "api", "sk-api")["activeAccountId"]
            manager.update_api_config(api_id, 'model_provider = "custom-provider"\n')
            manager.switch("ppl-pro")
            sessions_dir = directory / "sessions"
            sessions_dir.mkdir()
            paths = []
            session_ids = [str(uuid.UUID(int=index + 1)) for index in range(201)]
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                database.execute("CREATE TABLE threads (id TEXT PRIMARY KEY, model_provider TEXT NOT NULL)")
                database.executemany("INSERT INTO threads VALUES (?, 'old')", ((session_id,) for session_id in session_ids))
            for index, session_id in enumerate(session_ids):
                path = sessions_dir / f"session-{index:03}.jsonl"
                path.write_text(json.dumps({"session_id": session_id, "model_provider": "old", "nested": {"model_provider_id": "old"}, "text": '\"model_provider\":\"unchanged\"'}) + "\n", encoding="utf-8")
                os.utime(path, (index + 1, index + 1))
                paths.append(path)

            def check_database_before_shutdown():
                with closing(sqlite3.connect(directory / "state_5.sqlite")) as database:
                    self.assertEqual(database.execute("SELECT DISTINCT model_provider FROM threads").fetchall(), [("old",)])

            with mock.patch("monitor_accounts.stop_windows_codex_processes", side_effect=check_database_before_shutdown) as stop_processes:
                manager.switch(api_id)
            stop_processes.assert_called_once_with()

            self.assertEqual(json.loads(paths[0].read_text(encoding="utf-8"))["model_provider"], "old")
            for path in paths[1:]:
                updated = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(updated["model_provider"], "custom-provider")
                self.assertEqual(updated["nested"]["model_provider_id"], "custom-provider")
                self.assertEqual(updated["text"], '"model_provider":"unchanged"')
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                providers = dict(database.execute("SELECT id, model_provider FROM threads"))
            self.assertEqual(providers[session_ids[0]], "old")
            self.assertTrue(all(providers[session_id] == "custom-provider" for session_id in session_ids[1:]))

    def test_manual_session_provider_migration_includes_live_archived_and_state(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            (directory / "config.toml").write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.update_common_account_header('model_provider = "custom-provider"\n')
            session_ids = [str(uuid.UUID(int=index + 1)) for index in range(2)]
            paths = [directory / "sessions" / "live.jsonl", directory / "archived_sessions" / "archived.jsonl"]
            for path, session_id in zip(paths, session_ids):
                path.parent.mkdir()
                path.write_text(json.dumps({"session_id": session_id, "model_provider": "old"}) + "\n", encoding="utf-8")
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                database.execute("CREATE TABLE threads (id TEXT PRIMARY KEY, model_provider TEXT NOT NULL)")
                database.executemany("INSERT INTO threads VALUES (?, 'old')", ((session_id,) for session_id in session_ids))

            result = manager.migrate_all_session_model_providers()

            self.assertEqual(result, {"provider": "custom-provider", "sessionsScanned": 2, "sessionFilesUpdated": 2, "stateRowsUpdated": 2})
            self.assertTrue(all(json.loads(path.read_text(encoding="utf-8"))["model_provider"] == "custom-provider" for path in paths))
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                self.assertEqual({provider for provider, in database.execute("SELECT model_provider FROM threads")}, {"custom-provider"})

    def test_account_switch_restores_session_files_and_state_when_commit_fails(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            (directory / "config.toml").write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            api_id = manager.create_account("API", "api", "sk-api")["activeAccountId"]
            manager.update_api_config(api_id, 'model_provider = "custom-provider"\n')
            manager.switch("ppl-pro")
            session_id = str(uuid.uuid4())
            session_path = directory / "sessions" / "session.jsonl"
            session_path.parent.mkdir()
            original = json.dumps({"session_id": session_id, "model_provider": "old"}) + "\n"
            session_path.write_text(original, encoding="utf-8")
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                database.execute("CREATE TABLE threads (id TEXT PRIMARY KEY, model_provider TEXT NOT NULL)")
                database.execute("INSERT INTO threads VALUES (?, 'old')", (session_id,))

            with mock.patch.object(manager, "_save_manifest", side_effect=OSError("simulated failure")):
                with self.assertRaises(AccountError):
                    manager.switch(api_id)

            self.assertEqual(session_path.read_text(encoding="utf-8"), original)
            with closing(sqlite3.connect(directory / "state_5.sqlite")) as database, database:
                self.assertEqual(database.execute("SELECT model_provider FROM threads WHERE id = ?", (session_id,)).fetchone()[0], "old")

    def test_account_switch_defaults_session_model_provider_to_openai(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            api_id = manager.create_account("API", "api", "sk-api")["activeAccountId"]
            manager.update_api_config(api_id, 'model_provider = "custom-provider"\n')
            sessions_dir = directory / "sessions"
            sessions_dir.mkdir()
            session_path = sessions_dir / "session.jsonl"
            session_path.write_text('{"model_provider":"old","model_provider_id":"old"}\n', encoding="utf-8")

            manager.switch("ppl-pro")

            self.assertEqual(json.loads(session_path.read_text(encoding="utf-8")), {"model_provider": "openai", "model_provider_id": "openai"})

    def test_account_switch_skips_session_files_when_model_provider_is_unchanged(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model_provider = "custom-provider"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.create_account("Second")

            with mock.patch.object(manager, "_rewrite_recent_session_model_providers", wraps=manager._rewrite_recent_session_model_providers) as rewrite:
                manager.switch("ppl-pro")

            rewrite.assert_not_called()

    def test_api_config_auto_update_tracks_registered_paths_removals_and_new_content(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps({"OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            config_path.write_text('model = "common-old"\n\n[settings]\nlevel = 1\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.status()
            manager.update_api_config("ppl-pro", 'api_key = "old"\ncascade.key = "old"\narray = ["old"]\n\n[provider]\nurl = "old"\n\n[[provider.models]]\nname = "old"\n')

            config_path.write_text('model = "common-new"\napi_key = "new"\ncascade.key = "new"\nnew_free = true\n\n[settings]\nlevel = 2\nadded = [1, 2]\n\n[provider]\nurl = "new"\nextra = "included"\n\n[[provider.models]]\nname = "new"\n\n[new_table]\nenabled = true\n', encoding="utf-8")
            self.assertTrue(manager.sync_config_from_disk())
            common_toml, header_toml = manager._config_editor_parts(manager.active_account()["configHeaderToml"])

            self.assertEqual(tomllib.loads(common_toml), {"model": "common-new", "new_free": True, "settings": {"level": 2, "added": [1, 2]}, "new_table": {"enabled": True}})
            self.assertEqual(tomllib.loads(header_toml), {"api_key": "new", "cascade": {"key": "new"}, "provider": {"url": "new", "extra": "included", "models": [{"name": "new"}]}})
            self.assertNotIn("array", tomllib.loads(header_toml))

    def test_refreshed_auth_is_atomically_mirrored_to_active_account(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-original")
            auth["tokens"]["access_token"] = "x.eyJleHAiOjB9.x"
            auth_path.write_text(json.dumps(auth), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            with mock.patch.object(monitor_common, "request_json", return_value=(200, {"account_id": "acct-a", "access_token": "access-rotated", "refresh_token": "refresh-rotated", "id_token": "id-rotated"})):
                refresh_access_token(auth, object(), auth_path, 10)
            manager.reconcile_active_from_live()
            saved = json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["tokens"]["refresh_token"], "refresh-rotated")
            self.assertEqual(saved["tokens"]["access_token"], "access-rotated")

    def test_actual_token_refresh_holds_account_lock_and_mirrors_rotation(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-original")
            auth["tokens"]["access_token"] = "x.eyJleHAiOjB9.x"
            auth_path.write_text(json.dumps(auth), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            contender_acquired = []

            def refresh_response(*_args, **_kwargs):
                def contend_for_lock():
                    contender_acquired.append(manager.lock.acquire(timeout=0.05))
                    if contender_acquired[-1]:
                        manager.lock.release()

                thread = threading.Thread(target=contend_for_lock)
                thread.start()
                thread.join()
                return 200, {"account_id": "acct-a", "access_token": "access-rotated", "refresh_token": "refresh-rotated"}

            def reconcile_after_refresh():
                # A dashboard worker holding its data lock must be able to read accounts
                # before reconciliation waits for that data lock.
                def read_accounts():
                    contender_acquired.append(manager.lock.acquire(timeout=1))
                    if contender_acquired[-1]:
                        manager.lock.release()

                thread = threading.Thread(target=read_accounts)
                thread.start()
                thread.join()
                self.assertTrue(contender_acquired[-1])
                self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-rotated")
                manager.reconcile_active_from_live()

            with mock.patch.object(monitor_common, "request_json", side_effect=refresh_response):
                refresh_access_token(auth, object(), auth_path, 10, auth_lock=manager.lock, refreshed_callback=reconcile_after_refresh)
            self.assertEqual(contender_acquired, [False, True])
            saved = json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["tokens"]["refresh_token"], "refresh-rotated")

    def test_locked_refresh_skips_callback_when_reloaded_credentials_are_fresh(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-original")
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-new")), encoding="utf-8")
            with (
                mock.patch.object(monitor_common, "token_expired", side_effect=[True, False]),
                mock.patch.object(monitor_common, "request_json") as request,
            ):
                callback = mock.Mock()
                self.assertEqual(refresh_access_token(auth, object(), auth_path, 10, auth_lock=threading.RLock(), refreshed_callback=callback), auth["tokens"]["access_token"])
            request.assert_not_called()
            callback.assert_not_called()
            self.assertEqual(auth["tokens"]["refresh_token"], "refresh-new")

    def test_in_memory_token_refresh_persists_via_callback_without_auth_file(self):
        auth = self.account_auth("acct-a", "refresh-original")
        saved = []
        with (
            mock.patch.object(monitor_common, "token_expired", return_value=True),
            mock.patch.object(monitor_common, "request_json", return_value=(200, {"account_id": "acct-a", "access_token": "access-rotated", "refresh_token": "refresh-rotated"})),
            mock.patch.object(monitor_common, "write_json", side_effect=AssertionError("in-memory refresh must not write an auth file")),
        ):
            self.assertEqual(refresh_access_token(auth, object(), None, 10, refreshed_callback=lambda: saved.append(json.loads(json.dumps(auth)))), "access-rotated")
        self.assertEqual(saved[0]["tokens"]["refresh_token"], "refresh-rotated")
        self.assertIn("last_refresh", saved[0])

    def test_in_memory_token_refresh_requires_persistence_before_rotating(self):
        with mock.patch.object(monitor_common, "token_expired", return_value=True), mock.patch.object(monitor_common, "request_json") as request:
            with self.assertRaisesRegex(UsageError, "persistence callback"):
                refresh_access_token(self.account_auth("acct-a", "refresh-a"), object(), None, 10)
        request.assert_not_called()

    def test_token_refresh_starts_when_thirty_percent_of_lifetime_remains(self):
        with mock.patch.object(monitor_common, "jwt_payload", return_value={"iat": 100, "exp": 1100}):
            with mock.patch.object(monitor_common.time, "time", return_value=799.999):
                self.assertFalse(token_expired("synthetic-token"))
            with mock.patch.object(monitor_common.time, "time", return_value=800):
                self.assertTrue(token_expired("synthetic-token"))

    def test_token_refresh_uses_sixty_second_fallback_without_issued_at(self):
        with mock.patch.object(monitor_common, "jwt_payload", return_value={"exp": 1100}):
            with mock.patch.object(monitor_common.time, "time", return_value=1039.999):
                self.assertFalse(token_expired("synthetic-token"))
            with mock.patch.object(monitor_common.time, "time", return_value=1040):
                self.assertTrue(token_expired("synthetic-token"))

    def test_token_with_unusable_expiration_is_refreshed(self):
        with mock.patch.object(monitor_common, "jwt_payload", return_value={"iat": 100}):
            self.assertTrue(token_expired("synthetic-token"))

    def test_token_refresh_margin_is_capped_at_ten_minutes(self):
        with mock.patch.object(monitor_common, "jwt_payload", return_value={"iat": 100, "exp": 10100}):
            with mock.patch.object(monitor_common.time, "time", return_value=9499.999):
                self.assertFalse(token_expired("synthetic-token"))
            with mock.patch.object(monitor_common.time, "time", return_value=9500):
                self.assertTrue(token_expired("synthetic-token"))

    def test_rotating_token_refresh_does_not_retry_ambiguous_network_failure(self):
        class FailingOpener:
            def __init__(self):
                self.count = 0

            def open(self, request, timeout):
                self.count += 1
                raise urllib.error.URLError("response lost")

        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-a")
            auth["tokens"]["access_token"] = "x.eyJleHAiOjB9.x"
            auth_path.write_text(json.dumps(auth), encoding="utf-8")
            opener = FailingOpener()
            with self.assertRaisesRegex(UsageError, "not safely repeatable"):
                refresh_access_token(auth, opener, auth_path, 1, retries=3)
            self.assertEqual(opener.count, 1)

    def test_token_refresh_rejects_mismatched_account_without_changing_auth(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-a")
            auth["tokens"]["access_token"] = "x.eyJleHAiOjB9.x"
            original = json.dumps(auth).encode()
            auth_path.write_bytes(original)
            with mock.patch.object(monitor_common, "request_json", return_value=(200, {"account_id": "acct-b", "access_token": "access-b", "refresh_token": "refresh-b"})), mock.patch("sys.stderr", new_callable=StringIO) as stderr:
                with self.assertRaisesRegex(UsageError, "different account"):
                    refresh_access_token(auth, object(), auth_path, 10)
            self.assertEqual(auth_path.read_bytes(), original)
            self.assertEqual(auth["tokens"]["refresh_token"], "refresh-a")
            self.assertIn("refreshed account_id does not match", stderr.getvalue())

    def test_expired_token_401_forces_refresh_and_retries_usage_once(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            payload = base64.urlsafe_b64encode(json.dumps({"iat": 0, "exp": 9999999999}).encode()).decode().rstrip("=")
            auth = self.account_auth("acct-a", "refresh-a")
            auth["tokens"]["access_token"] = f"x.{payload}.x"
            auth_path.write_text(json.dumps(auth), encoding="utf-8")
            usage_response = {
                'rate_limit': {
                    'primary_window': {
                        'limit_window_seconds': 18000,
                        'used_percent': 12,
                        'reset_at': 1893456000,
                        'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                    },
                    'secondary_window': {
                        'limit_window_seconds': 604800,
                        'used_percent': 34,
                        'reset_at': 1893888000,
                        'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                    },
                },
                'plan_type': 'plus',
            }
            with (
                mock.patch.object(monitor_common, "request_json", return_value=(200, {"account_id": "acct-a", "access_token": "access-new", "refresh_token": "refresh-new"})) as refresh_request,
                mock.patch.object(monitor_quota, "request_json", side_effect=(monitor_common.UsageHttpError("GET", monitor_common.USAGE_ENDPOINT, 401, '{"code":"token_expired"}'), (200, usage_response))) as usage_request,
            ):
                result = monitor_quota.fetch_usage(auth, object(), auth_path, 10, allow_token_refresh=False)
            self.assertTrue(result["usage"]["complete"])
            self.assertEqual(usage_request.call_count, 2)
            refresh_request.assert_called_once()
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-new")

    def test_quota_fetch_caps_attempts_even_when_expired_token_is_refreshed(self):
        for statuses, expected_refresh_calls in (((500, 500, 500), 1), ((None, None, None), 1), ((None, 401, 500), 2), ((500, 500, 401), 1)):
            with self.subTest(statuses=statuses):
                opener = mock.Mock()
                opener.open.side_effect = [
                    TimeoutError("quota request timed out") if status is None else
                    urllib.error.HTTPError(monitor_common.USAGE_ENDPOINT, status, "quota request failed", {}, BytesIO(b'{"code":"token_expired"}' if status == 401 else b""))
                    for status in statuses
                ]
                with mock.patch.object(monitor_quota, "refresh_access_token", return_value="access-token") as refresh, mock.patch.object(monitor_common.time, "sleep"):
                    with self.assertRaises(UsageError):
                        monitor_quota.fetch_usage({}, opener, None, 10)
                self.assertEqual(opener.open.call_count, 3)
                self.assertEqual(refresh.call_count, expected_refresh_calls)

    def test_bootstrap_waits_for_complete_auth_instead_of_vaulting_it(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"tokens": {"account_id": "acct-a", "access_token": "access-a"}}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            self.assertTrue(manager.status()["awaitingLogin"])
            self.assertIn("refresh token", manager.status()["error"])
            self.assertFalse(manager._account_path("ppl-pro").exists())

    def test_incomplete_live_update_does_not_replace_complete_saved_credentials(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps({"tokens": {"account_id": "acct-a", "access_token": "partial-access"}}), encoding="utf-8")
            self.assertFalse(manager.reconcile_active_from_live()[0])
            saved = json.loads(manager._account_path("ppl-pro").read_text(encoding="utf-8"))
            self.assertEqual(saved["tokens"]["refresh_token"], "refresh-a")
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")

    def test_unrecorded_external_account_is_rejected_and_active_auth_is_recovered(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps(self.account_auth("acct-unknown", "refresh-unknown")), encoding="utf-8")
            with mock.patch("builtins.print") as output:
                changed, external_update = manager.reconcile_active_from_live()
            self.assertFalse(changed)
            self.assertIsNone(external_update)
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")
            self.assertIn("unrecorded account", output.call_args.args[0])

    def test_recorded_external_account_is_background_validated_before_replacement(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", quota_history=directory / "quota.jsonl", sample_log=directory / "samples.jsonl",
                codex_home=directory, sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print"):
                second_id = state.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            state.accounts.status()
            with mock.patch("builtins.print"):
                state.switch_account("ppl-pro")
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-external")), encoding="utf-8")
            usage_response = {
                'rate_limit': {
                    'primary_window': {
                        'limit_window_seconds': 18000,
                        'used_percent': 12,
                        'reset_at': 1893456000,
                        'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                    },
                    'secondary_window': {
                        'limit_window_seconds': 604800,
                        'used_percent': 34,
                        'reset_at': 1893888000,
                        'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                    },
                },
                'plan_type': 'plus',
            }
            with mock.patch.object(monitor_common, "token_expired", return_value=False), mock.patch.object(monitor_quota, "request_json", return_value=(200, usage_response)), mock.patch("builtins.print"):
                state.sync_active_account_from_live()
                state.wait_for_external_auth_validations(2)
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")
            self.assertEqual(json.loads(state.accounts._account_path(second_id).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-external")

    def test_startup_saves_complete_external_update_for_active_account(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-recorded")), encoding="utf-8")
            AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-external")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )

            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())

            self.assertEqual(json.loads(state.accounts._account_path("ppl-pro").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-external")

    def test_startup_recovers_incomplete_external_update_for_active_account(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-recorded")), encoding="utf-8")
            AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps({"tokens": {"account_id": "acct-a", "access_token": "partial-access"}}), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )

            with mock.patch("builtins.print"):
                args.agents_skills = directory / ".agents" / "skills"
                monitor_dashboard.UsageDashboardState(args, object())

            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-recorded")

    def test_active_account_refreshes_expired_token_and_mirrors_rotation(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-original")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())

            usage_response = {
                'rate_limit': {
                    'primary_window': {
                        'limit_window_seconds': 18000,
                        'used_percent': 12,
                        'reset_at': 1893456000,
                        'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                    },
                    'secondary_window': {
                        'limit_window_seconds': 604800,
                        'used_percent': 34,
                        'reset_at': 1893888000,
                        'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                    },
                },
                'plan_type': 'plus',
            }
            with (
                mock.patch.object(monitor_common, "request_json", return_value=(200, {"account_id": "acct-a", "access_token": "access-rotated", "refresh_token": "refresh-rotated"})) as refresh_request,
                mock.patch.object(monitor_quota, "request_json", return_value=(200, usage_response)) as usage_request,
            ):
                state.poll_once()
            saved = json.loads((state.accounts.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["tokens"]["refresh_token"], "refresh-rotated")
            refresh_request.assert_called_once()
            usage_request.assert_called_once()

    def test_active_account_uses_access_token_until_actual_expiration(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth = self.account_auth("acct-a", "refresh-a")
            auth["tokens"]["access_token"] = "synthetic-token"
            with mock.patch.object(monitor_common, "jwt_payload", return_value={"iat": 100, "exp": 1100}), mock.patch.object(monitor_common.time, "time", return_value=1000), mock.patch.object(monitor_common, "request_json") as refresh_request:
                self.assertEqual(refresh_access_token(auth, object(), auth_path, 10, allow_refresh=False), "synthetic-token")
            refresh_request.assert_not_called()

    def test_token_refresh_updates_local_vault_without_cloud_upload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-original")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            state.accounts.manifest["cloudBindingEnabled"] = True
            state.accounts.active_account()["cloud"] = {"state": "bound-local", "accountKey": "opaque", "boundMachineId": "machine"}
            state.accounts._save_manifest()
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-rotated")), encoding="utf-8")

            with mock.patch.object(state.cloud, "push") as push:
                self.assertTrue(args.auth_refreshed_callback())

            push.assert_not_called()
            self.assertEqual(json.loads((state.accounts.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-rotated")

    def test_valid_token_poll_does_not_hold_account_lock(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())

            def verify_unlocked(*_args, **_kwargs):
                acquired = []

                def acquire_from_another_thread():
                    acquired.append(state.accounts.lock.acquire(timeout=0.2))
                    if acquired[-1]:
                        state.accounts.lock.release()

                thread = threading.Thread(target=acquire_from_another_thread)
                thread.start()
                thread.join()
                self.assertEqual(acquired, [True])
                raise UsageError("stop after lock check")

            with mock.patch.object(monitor_dashboard, "collect_usage_sample", side_effect=verify_unlocked):
                with self.assertRaises(UsageError):
                    state.poll_once()

    def test_switch_during_unlocked_poll_discards_old_account_sample(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print"):
                second_id = state.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            state.accounts.status()
            with mock.patch("builtins.print"):
                state.switch_account("ppl-pro")

            def switch_while_request_is_in_flight(*_args, **_kwargs):
                with mock.patch("builtins.print"):
                    state.switch_account(second_id)
                return {"checkedAt": "2030-01-01T00:00:00Z", "windows": {}, "errors": {}}

            with mock.patch.object(monitor_dashboard, "collect_usage_sample", side_effect=switch_while_request_is_in_flight):
                self.assertEqual(state.poll_once(), {})
            self.assertEqual(state.accounts.status()["activeAccountId"], second_id)
            self.assertIsNone(state.last_sample)

    def test_account_switch_does_not_refresh_unchanged_usage_datasets(self):
        state = monitor_dashboard.UsageDashboardState.__new__(monitor_dashboard.UsageDashboardState)
        previous = {"activeAccountId": "account-a", "items": [{"id": "account-a", "label": "A"}, {"id": "account-b", "label": "B"}]}
        current = previous | {"activeAccountId": "account-b"}
        state.accounts = SimpleNamespace(status=mock.Mock(side_effect=(previous, current)), switch=mock.Mock(return_value=current))
        state.lock = threading.RLock()
        state.last_sample = {"activeAccountSlotId": "account-a"}
        state.last_error = "old error"
        state.inactive_account_poll_errors = {"account-b": {"at": "2030-01-01T00:00:00Z"}}
        state.usage_data = SimpleNamespace(refresh_accounts=mock.Mock(side_effect=AssertionError("account switch must not reload unchanged history")))
        state.dashboard_cache_event = threading.Event()
        state.wake_event = threading.Event()
        state.inactive_account_poll_event = threading.Event()
        state.device_auth = SimpleNamespace(activate=mock.Mock())

        with mock.patch("builtins.print"):
            result = state.switch_account("account-b")

        self.assertEqual(result["activeAccountId"], "account-b")
        state.usage_data.refresh_accounts.assert_not_called()
        self.assertIsNone(state.last_sample)
        self.assertIsNone(state.last_error)
        self.assertNotIn("account-b", state.inactive_account_poll_errors)
        self.assertTrue(state.dashboard_cache_event.is_set())
        self.assertTrue(state.wake_event.is_set())
        self.assertTrue(state.inactive_account_poll_event.is_set())

    def test_inactive_local_account_usage_is_recorded_every_three_minutes(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", quota_history=directory / "quota.jsonl", sample_log=directory / "samples.jsonl",
                codex_home=directory, sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print"):
                second_id = state.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            state.accounts.status()
            with mock.patch("builtins.print"):
                state.switch_account("ppl-pro")
            live_auth = auth_path.read_bytes()
            calls = []

            def usage(auth, _opener, polled_auth_path, *_args, **_kwargs):
                calls.append((auth["tokens"]["account_id"], polled_auth_path))
                self.assertIsNone(polled_auth_path)
                auth.update(self.account_auth("acct-b", "refresh-rotated"))
                _kwargs["refreshed_callback"]()
                return {"usage": {"windows": {
                    "5h": {"path": "$.rate_limit.primary", "values": {"used_percent": 12, "reset_at": 1893456000}},
                    "7d": {"path": "$.rate_limit.secondary", "values": {"used_percent": 34, "reset_at": 1893888000}},
                }}}

            with mock.patch.object(monitor_dashboard, "fetch_usage", side_effect=usage):
                self.assertEqual(state.poll_due_inactive_accounts(now=100), 1)
                self.assertEqual(state.inactive_account_poll_wait_seconds(now=100), 180)
                self.assertEqual(state.poll_due_inactive_accounts(now=279), 0)
                self.assertEqual(state.inactive_account_poll_wait_seconds(now=279), 1)
                self.assertEqual(state.poll_due_inactive_accounts(now=280), 1)

            self.assertEqual([account_id for account_id, _path in calls], ["acct-b", "acct-b"])
            self.assertTrue(all(path is None for _account_id, path in calls))
            self.assertEqual(auth_path.read_bytes(), live_auth)
            self.assertEqual(json.loads(state.accounts._account_path(second_id).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-rotated")
            rows = state.usage_data.datasets("local")[0]
            self.assertEqual([(row["accountSlotId"], row["accountLabel"]) for row in rows], [(second_id, "Second"), (second_id, "Second")])
            self.assertEqual(next(row["windows"]["5h"]["usedPercent"] for row in rows if "5h" in row["windows"]), 12.0)
            self.assertFalse(args.quota_history.exists())
            self.assertEqual(state.account_statuses[second_id]["windows"]["7d"]["usedPercent"], 34.0)
            with mock.patch("builtins.print"):
                state.switch_account(second_id)
            cached_status = state.status_payload()
            self.assertIsNone(state.last_sample)
            self.assertEqual(cached_status["display"]["statusBarText"], "5h 12.0% · 7d 34.0%")
            self.assertEqual(cached_status["lastSample"]["windows"]["5h"]["resetAt"], 1893456000)
            self.assertEqual(state.status_payload()["lastSample"]["windows"]["7d"]["usedPercent"], 34.0)
            self.assertTrue(state.wake_event.is_set())
            self.assertFalse(any(state.accounts.root.glob(".inactive-usage-*.json")))

    def test_in_memory_account_checks_preserve_rotation_and_reject_concurrent_changes(self):
        for operation in ("inactive", "session", "external"):
            for outcome in ("success", "usage failure", "credentials changed"):
                with self.subTest(operation=operation, outcome=outcome), self.account_directory() as directory:
                    auth_path = directory / "auth.json"
                    auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
                    manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
                    second_id = manager.create_account("Second")["activeAccountId"]
                    auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
                    manager.status()
                    manager.switch("ppl-pro")
                    credential = manager.inactive_ready_credentials()[0] | {"active": False}
                    live_auth = auth_path.read_bytes()
                    state = monitor_dashboard.UsageDashboardState.__new__(monitor_dashboard.UsageDashboardState)
                    state.accounts = manager
                    state.args = SimpleNamespace(auth=auth_path, quota_history=directory / "quota.jsonl")
                    state.opener = object()
                    state.lock = threading.RLock()
                    state.cloud = SimpleNamespace(machine_id="machine", usage_account_id=lambda account_id: account_id)
                    state._record_quota_sample_locked = mock.Mock()
                    state._update_account_status_locked = mock.Mock()
                    state._signal_dashboard_cache = mock.Mock()
                    state.external_auth_validation_fingerprints = set()
                    state.external_auth_validation_threads = set()
                    changed = json.dumps(self.account_auth("acct-b", "refresh-newer")).encode()

                    def rotate(*_args, **_kwargs):
                        if outcome == "credentials changed":
                            manager._account_path(second_id).write_bytes(changed)
                        return 200, {"account_id": "acct-b", "access_token": "access-rotated", "refresh_token": "refresh-rotated"}

                    usage_response = {
                        'rate_limit': {
                            'primary_window': {
                                'limit_window_seconds': 18000,
                                'used_percent': 12,
                                'reset_at': 1893456000,
                                'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                            },
                            'secondary_window': {
                                'limit_window_seconds': 604800,
                                'used_percent': 34,
                                'reset_at': 1893888000,
                                'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                            },
                        },
                        'plan_type': 'plus',
                    }
                    with (
                        mock.patch.object(monitor_common, "token_expired", return_value=True),
                        mock.patch.object(monitor_common, "request_json", side_effect=rotate),
                        mock.patch.object(monitor_quota, "request_json", side_effect=UsageError("usage unavailable") if outcome == "usage failure" else None, return_value=(200, usage_response)),
                        mock.patch.object(monitor_dashboard.tempfile, "mkstemp", wraps=monitor_dashboard.tempfile.mkstemp) as temporary,
                        mock.patch("builtins.print"),
                    ):
                        if operation == "external":
                            state._start_external_auth_validation(credential)
                            state.wait_for_external_auth_validations(2)
                            self.assertFalse(state.external_auth_validation_threads)
                            self.assertFalse(state.external_auth_validation_fingerprints)
                        else:
                            def check():
                                return state._poll_inactive_account(credential) if operation == "inactive" else state._retrieve_session_refresh_reset_at(credential, "5h")

                            if outcome == "success":
                                result = check()
                                if operation == "session":
                                    self.assertEqual(result, 1893456000)
                            else:
                                with self.assertRaisesRegex(UsageError, "usage unavailable" if outcome == "usage failure" else "credentials changed"):
                                    check()
                        self.assertFalse(any(call.kwargs.get("prefix") in {".inactive-usage-", ".session-refresh-usage-", ".external-auth-validation-"} for call in temporary.call_args_list))
                    self.assertEqual(auth_path.read_bytes(), live_auth)
                    if outcome == "credentials changed":
                        self.assertEqual(manager._account_path(second_id).read_bytes(), changed)
                    else:
                        self.assertEqual(json.loads(manager._account_path(second_id).read_bytes())["tokens"]["refresh_token"], "refresh-rotated")

    def test_session_refresh_config_normalizes_windows_and_validates_shape(self):
        self.assertEqual(normalize_session_refresh_windows([
            {"start": "05:30", "end": "07:00"},
            {"start": "04:00", "end": "06:00"},
            {"start": "07:00", "end": "08:15"},
        ]), [{"start": "04:00", "end": "08:15"}])
        self.assertEqual(normalize_session_refresh({"fiveHour": {"enabled": True, "windowsUtc": []}, "sevenDay": {"enabled": False}}), {
            "fiveHour": {"enabled": True, "windowsUtc": []}, "sevenDay": {"enabled": False},
        })
        for value in (
            {"fiveHour": {"enabled": "yes", "windowsUtc": []}, "sevenDay": {"enabled": False}},
            {"fiveHour": {"enabled": True, "windowsUtc": [{"start": "05:00", "end": "04:00"}]}, "sevenDay": {"enabled": False}},
            {"fiveHour": {"enabled": True, "windowsUtc": [{"start": "05:00", "end": "05:00"}]}, "sevenDay": {"enabled": False}},
        ):
            with self.assertRaises(AccountError):
                normalize_session_refresh(value)

    def test_account_session_refresh_config_is_local_and_migrates_legacy_boolean(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            config = {"fiveHour": {"enabled": True, "windowsUtc": [{"start": "05:00", "end": "06:00"}]}, "sevenDay": {"enabled": False}}
            status = manager.set_session_refresh("ppl-pro", config)
            self.assertEqual(status["items"][0]["sessionRefresh"], config)
            self.assertEqual(manager.session_refresh_credentials()[0]["sessionRefresh"], config)

    def test_session_refresh_uses_independent_toggles_and_utc_boundaries(self):
        now = datetime(2030, 1, 1, 5, 0, tzinfo=timezone.utc).timestamp()
        credential = {"id": "account", "label": "Account", "sessionRefresh": {"fiveHour": {"enabled": False, "windowsUtc": [{"start": "05:00", "end": "06:00"}]}, "sevenDay": {"enabled": True}}}
        self.assertTrue(monitor_dashboard.UsageDashboardState._session_refresh_window_allows(credential, "5h", now))
        self.assertFalse(monitor_dashboard.UsageDashboardState._session_refresh_window_allows(credential, "5h", datetime(2030, 1, 1, 6, 0, tzinfo=timezone.utc).timestamp()))
        self.assertTrue(monitor_dashboard.UsageDashboardState._session_refresh_window_allows({**credential, "sessionRefresh": {"fiveHour": {"enabled": True, "windowsUtc": []}, "sevenDay": {"enabled": False}}}, "5h", now))

        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [credential])
        state.account_statuses = {"account": {"windows": {
            "5h": {"usedPercent": 0, "resetAt": datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["5h"], timezone.utc).isoformat().replace("+00:00", "Z")},
            "7d": {"usedPercent": 0, "resetAt": datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["7d"], timezone.utc).isoformat().replace("+00:00", "Z")},
        }}}
        state.session_refresh_attempts, state.session_refresh_costs, state.session_refresh_reset_at = {}, {}, {}
        state.session_refresh_procedures, state.session_refresh_failed, state.session_refresh_suppressed_reset_at = set(), {}, {}
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            self.assertEqual(state._due_session_refreshes(), [(credential, "7d")])

    def test_session_refresh_queues_five_hour_work_until_allowed_window(self):
        credential = {"id": "account", "label": "Account", "active": True, "sessionRefresh": {"fiveHour": {"enabled": True, "windowsUtc": [{"start": "05:00", "end": "06:00"}]}, "sevenDay": {"enabled": False}}}
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.running = True
        state.accounts = SimpleNamespace()
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": "2030-01-01T09:00:00Z"}}}}
        state.session_refresh_attempts, state.session_refresh_costs, state.session_refresh_reset_at = {}, {}, {}
        state.session_refresh_procedures, state.session_refresh_failed, state.session_refresh_suppressed_reset_at = set(), {}, {}
        state.session_refresh_event = SimpleNamespace(wait=lambda _timeout: setattr(state, "running", False), clear=lambda: None)
        state._due_session_refreshes = mock.Mock(return_value=[(credential, "5h")])
        state._retrieve_session_refresh_reset_at = mock.Mock(return_value=monitor_dashboard.parse_timestamp("2030-01-01T09:00:01Z"))
        state._session_refresh_window_allows = mock.Mock(return_value=False)
        with mock.patch.object(monitor_dashboard, "refresh_session") as refresh, mock.patch.object(monitor_dashboard, "console_log") as logged:
            state.run_session_refreshing()
        refresh.assert_not_called()
        self.assertEqual(state.session_refresh_procedures, {("account", "5h")})
        logged.assert_called_once_with(f"Manual refresh needed for 'Account' (5h; next refresh at {monitor_common.format_console_timestamp('2030-01-01T09:00:00Z')}); queued until an allowed UTC window.", level="warning")

    def test_session_refresh_schedule_waits_for_next_utc_start(self):
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        credential = {"sessionRefresh": {"fiveHour": {"enabled": True, "windowsUtc": [{"start": "05:00", "end": "06:00"}]}, "sevenDay": {"enabled": False}}}
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [credential])
        self.assertEqual(state._session_refresh_schedule_wait_seconds(datetime(2030, 1, 1, 4, 30, tzinfo=timezone.utc).timestamp()), 30 * 60)

    def test_session_refresh_requires_a_fresh_full_quota_window(self):
        now = 1_000_000
        for label, duration in monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS.items():
            reset_at = datetime.fromtimestamp(now + duration, timezone.utc).isoformat().replace("+00:00", "Z")
            lagged_reset_at = datetime.fromtimestamp(now + duration - monitor_dashboard.SESSION_REFRESH_RESET_LATENCY_SECONDS, timezone.utc).isoformat().replace("+00:00", "Z")
            stale_reset_at = datetime.fromtimestamp(now + duration - monitor_dashboard.SESSION_REFRESH_RESET_LATENCY_SECONDS - 1, timezone.utc).isoformat().replace("+00:00", "Z")
            leading_reset_at = datetime.fromtimestamp(now + duration + 1, timezone.utc).isoformat().replace("+00:00", "Z")
            self.assertTrue(monitor_dashboard.UsageDashboardState._session_needs_refresh(label, {"usedPercent": 0, "resetAt": reset_at}, now))
            self.assertTrue(monitor_dashboard.UsageDashboardState._session_needs_refresh(label, {"usedPercent": 0, "resetAt": lagged_reset_at}, now))
            self.assertFalse(monitor_dashboard.UsageDashboardState._session_needs_refresh(label, {"usedPercent": 1, "resetAt": reset_at}, now))
            self.assertFalse(monitor_dashboard.UsageDashboardState._session_needs_refresh(label, {"usedPercent": 0, "resetAt": stale_reset_at}, now))
            self.assertFalse(monitor_dashboard.UsageDashboardState._session_needs_refresh(label, {"usedPercent": 0, "resetAt": leading_reset_at}, now))
        self.assertTrue(monitor_dashboard.UsageDashboardState._session_refresh_succeeded(now, now + 9))
        self.assertFalse(monitor_dashboard.UsageDashboardState._session_refresh_succeeded(now, now + 10))

    def test_session_refresh_allows_five_hour_window_for_pro_plans(self):
        now = 1_000_000
        reset_at = datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["5h"], timezone.utc).isoformat().replace("+00:00", "Z")
        for plan in ("pro", "pro_lite"):
            self.assertTrue(monitor_dashboard.UsageDashboardState._session_needs_refresh("5h", {"usedPercent": 0, "resetAt": reset_at, "plan": plan}, now))
        self.assertTrue(monitor_dashboard.UsageDashboardState._session_needs_refresh("5h", {"usedPercent": 0, "resetAt": reset_at, "plan": "plus"}, now))
        reset_at = datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["7d"], timezone.utc).isoformat().replace("+00:00", "Z")
        self.assertTrue(monitor_dashboard.UsageDashboardState._session_needs_refresh("7d", {"usedPercent": 0, "resetAt": reset_at, "plan": "pro"}, now))

    def test_session_refresh_clears_disabled_five_hour_procedure(self):
        key = ("account", "5h")
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [{"id": "account", "label": "Account", "sessionRefresh": {"fiveHour": {"enabled": False, "windowsUtc": []}, "sevenDay": {"enabled": True}}}])
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": "2030-01-01T05:00:00Z", "plan": "pro"}}}}
        state.session_refresh_attempts = {key: 3}
        state.session_refresh_costs = {key: 1.0}
        state.session_refresh_reset_at = {key: 1_000_000}
        state.session_refresh_procedures = {key}
        state.session_refresh_failed = {key: 1_000_000}
        state.session_refresh_suppressed_reset_at = {key: 1_000_000}
        self.assertEqual(state._due_session_refreshes(), [])
        self.assertEqual(state.session_refresh_attempts, {})
        self.assertEqual(state.session_refresh_reset_at, {})
        self.assertEqual(state.session_refresh_procedures, set())
        self.assertEqual(state.session_refresh_failed, {})
        self.assertEqual(state.session_refresh_suppressed_reset_at, {})

    def test_session_refresh_retries_immediately_until_condition_clears(self):
        now = 1_000_000
        reset_at = datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["5h"], timezone.utc).isoformat().replace("+00:00", "Z")
        credential = {"id": "account", "label": "Account", "active": True}
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [credential])
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {}
        state.session_refresh_costs = {}
        state.session_refresh_reset_at = {}
        state.session_refresh_procedures = set()
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            due = state._due_session_refreshes()
        self.assertEqual(due, [(credential, "5h")])
        state.session_refresh_suppressed_reset_at[("account", "5h")] = monitor_dashboard.parse_timestamp(reset_at)
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            self.assertEqual(state._due_session_refreshes(), [])
        state.session_refresh_suppressed_reset_at.clear()
        state.session_refresh_attempts[("account", "5h")] = 1
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            self.assertEqual(state._due_session_refreshes(), [(credential, "5h")])
        state.account_statuses["account"]["windows"]["5h"]["usedPercent"] = 1
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            self.assertEqual(state._due_session_refreshes(), [])
        self.assertEqual(state.session_refresh_attempts, {})
        self.assertEqual(state.session_refresh_procedures, set())
        self.assertEqual(state.session_refresh_failed, {})

    def test_session_refresh_starts_when_confirmation_reset_time_changes(self):
        reset_at = "2030-01-01T05:00:00Z"
        confirmed_reset_at = "2030-01-01T05:00:01Z"
        credential = {"id": "account", "label": "Account", "active": True}
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.running = True
        state.args = SimpleNamespace(codex_home=Path("codex-home"))
        state.accounts = SimpleNamespace()
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {}
        state.session_refresh_costs = {}
        state.session_refresh_reset_at = {}
        state.session_refresh_procedures = set()
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        state.session_refresh_event = SimpleNamespace(wait=lambda _timeout: setattr(state, "running", False), clear=lambda: None)
        state._due_session_refreshes = mock.Mock(return_value=[(credential, "5h")])
        state.sync_active_account_from_live = mock.Mock()

        def retrieve_reset_at(_credential, _label):
            state.account_statuses["account"]["windows"]["5h"]["resetAt"] = confirmed_reset_at
            return monitor_dashboard.parse_timestamp(confirmed_reset_at)

        state._retrieve_session_refresh_reset_at = mock.Mock(side_effect=retrieve_reset_at)

        with mock.patch.object(monitor_dashboard, "refresh_session", return_value=(True, None, 0.01234567)) as refresh, mock.patch.object(monitor_dashboard, "console_log") as logged:
            state.run_session_refreshing()

        logged.assert_any_call(f"Manual refresh needed for 'Account' (5h; next refresh at {monitor_common.format_console_timestamp('2030-01-01T05:00:01Z')}); starting manual refresh procedure.", level="warning")
        logged.assert_any_call("Manual refresh succeeded for 'Account' (5h) after 1 times; token API-equivalent cost: $0.01234567.")
        self.assertEqual(state._retrieve_session_refresh_reset_at.call_count, 2)
        refresh.assert_called_once()
        self.assertEqual(state.session_refresh_costs, {})
        self.assertEqual(state.session_refresh_suppressed_reset_at, {("account", "5h"): monitor_dashboard.parse_timestamp(confirmed_reset_at)})

    def test_session_refresh_does_not_confirm_when_probe_reports_no_usage(self):
        reset_at = "2030-01-01T05:00:00Z"
        confirmed_reset_at = "2030-01-01T05:00:01Z"
        credential = {"id": "account", "label": "Account", "active": True}
        key = ("account", "5h")
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.running = True
        state.args = SimpleNamespace(codex_home=Path("codex-home"))
        state.accounts = SimpleNamespace()
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {}
        state.session_refresh_costs = {}
        state.session_refresh_reset_at = {}
        state.session_refresh_procedures = set()
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        state.session_refresh_event = SimpleNamespace(wait=lambda _timeout: setattr(state, "running", False), clear=lambda: None)
        state._due_session_refreshes = mock.Mock(return_value=[(credential, "5h")])
        state._retrieve_session_refresh_reset_at = mock.Mock(return_value=monitor_dashboard.parse_timestamp(confirmed_reset_at))

        with mock.patch.object(monitor_dashboard, "refresh_session", return_value=(False, None, None)) as refresh, mock.patch.object(monitor_dashboard, "console_log") as logged:
            state.run_session_refreshing()

        refresh.assert_called_once()
        logged.assert_called_once_with(f"Manual refresh needed for 'Account' (5h; next refresh at {monitor_common.format_console_timestamp('2030-01-01T05:00:00Z')}); starting manual refresh procedure.", level="warning")
        self.assertEqual(state._retrieve_session_refresh_reset_at.call_count, 2)
        self.assertEqual(state.session_refresh_attempts, {key: 1})
        self.assertEqual(state.session_refresh_costs, {key: None})

    def test_session_refresh_reports_missing_usage_as_unknown_cost(self):
        with self.account_directory() as directory:
            with mock.patch.object(monitor_session_refresh, "find_codex_executable", return_value="codex"), mock.patch.object(monitor_session_refresh.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout=json.dumps({"type": "task_complete"}))):
                refreshed, auth_data, cost = monitor_session_refresh.refresh_session(directory)
        self.assertFalse(refreshed)
        self.assertIsNone(auth_data)
        self.assertIsNone(cost)

    def test_inactive_session_refresh_uses_disposable_home_outside_account_slot(self):
        with self.account_directory() as directory:
            account_root = directory / "accounts"
            account_root.mkdir()
            account_slot = account_root / "account"
            account_slot.mkdir()
            (account_slot / "auth.json").write_bytes(b"saved")
            credential = {"id": "account", "label": "Account", "active": False, "data": b"auth"}
            state = object.__new__(monitor_dashboard.UsageDashboardState)
            state.running = True
            state.accounts = SimpleNamespace(root=account_root)
            state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": "2030-01-01T05:00:00Z"}}}}
            state.session_refresh_attempts = {}
            state.session_refresh_costs = {}
            state.session_refresh_reset_at = {}
            state.session_refresh_procedures = set()
            state.session_refresh_failed = {}
            state.session_refresh_suppressed_reset_at = {}
            state.session_refresh_event = SimpleNamespace(wait=lambda _timeout: setattr(state, "running", False), clear=lambda: None)
            state._due_session_refreshes = mock.Mock(return_value=[(credential, "5h")])
            state._retrieve_session_refresh_reset_at = mock.Mock(return_value=monitor_dashboard.parse_timestamp("2030-01-01T05:00:01Z"))
            refresh_homes = []

            def fake_refresh(refresh_home, auth_data):
                refresh_home = Path(refresh_home)
                refresh_homes.append(refresh_home)
                (refresh_home / "nested").mkdir()
                (refresh_home / "nested" / "state.json").write_bytes(auth_data)
                return False, None, None

            with mock.patch.object(monitor_dashboard, "refresh_session", side_effect=fake_refresh):
                state.run_session_refreshing()

            self.assertEqual(len(refresh_homes), 1)
            self.assertEqual(refresh_homes[0].parent, account_root)
            self.assertNotEqual(refresh_homes[0], account_slot / "session-refresh")
            self.assertFalse(refresh_homes[0].exists())
            self.assertEqual((account_slot / "auth.json").read_bytes(), b"saved")

    def test_session_refresh_suppresses_matching_confirmation_reset_time(self):
        reset_at = "2030-01-01T05:00:00Z"
        credential = {"id": "account", "label": "Account", "active": True}
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.running = True
        state.args = SimpleNamespace(codex_home=Path("codex-home"))
        state.accounts = SimpleNamespace()
        state.account_statuses = {"account": {"windows": {"5h": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {}
        state.session_refresh_costs = {}
        state.session_refresh_reset_at = {}
        state.session_refresh_procedures = set()
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        state.session_refresh_event = SimpleNamespace(wait=lambda _timeout: setattr(state, "running", False), clear=lambda: None)
        state._due_session_refreshes = mock.Mock(return_value=[(credential, "5h")])
        state._retrieve_session_refresh_reset_at = mock.Mock(return_value=monitor_dashboard.parse_timestamp(reset_at))

        with mock.patch.object(monitor_dashboard, "refresh_session") as refresh, mock.patch.object(monitor_dashboard, "console_log") as logged:
            state.run_session_refreshing()

        refresh.assert_not_called()
        logged.assert_not_called()
        self.assertEqual(state._retrieve_session_refresh_reset_at.call_count, 1)
        self.assertEqual(state.session_refresh_suppressed_reset_at, {("account", "5h"): monitor_dashboard.parse_timestamp(reset_at)})

    def test_session_refresh_stops_when_usage_acquisition_is_unavailable(self):
        key = ("account", "7d")
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [{"id": "account", "label": "Account"}])
        state.account_statuses = {"account": {"windows": {"7d": {"usedPercent": None, "resetAt": "2030-01-08T00:00:00Z", "unavailable": True}}}}
        state.session_refresh_attempts = {key: 3}
        state.session_refresh_costs = {key: 1.0}
        state.session_refresh_reset_at = {key: 1_000_000}
        state.session_refresh_procedures = {key}
        state.session_refresh_failed = {key: 1_000_000}
        state.session_refresh_suppressed_reset_at = {key: 1_000_000}
        self.assertEqual(state._due_session_refreshes(), [])
        self.assertEqual(state.session_refresh_attempts, {})
        self.assertEqual(state.session_refresh_reset_at, {})
        self.assertEqual(state.session_refresh_procedures, set())
        self.assertEqual(state.session_refresh_failed, {})
        self.assertEqual(state.session_refresh_suppressed_reset_at, {})

    def test_session_refresh_restarts_one_hour_after_ten_consecutive_attempts(self):
        now = 1_000_000
        reset_at = datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["7d"], timezone.utc).isoformat().replace("+00:00", "Z")
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [{"id": "account", "label": "Account"}])
        state.account_statuses = {"account": {"windows": {"7d": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {("account", "7d"): monitor_dashboard.SESSION_REFRESH_MAX_ATTEMPTS}
        state.session_refresh_costs = {("account", "7d"): 0.12345678}
        state.session_refresh_reset_at = {("account", "7d"): now}
        state.session_refresh_procedures = {("account", "7d")}
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        with mock.patch.object(monitor_dashboard, "console_log") as logged, mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            due = state._due_session_refreshes()
        self.assertEqual(due, [])
        logged.assert_called_once_with("Manual refresh failed for 'Account' (7d) after 10 attempts; token API-equivalent cost: $0.12345678.", level="error")
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now + monitor_dashboard.SESSION_REFRESH_FAILURE_RETRY_SECONDS - 1):
            self.assertEqual(state._due_session_refreshes(), [])
        with mock.patch.object(monitor_dashboard.time, "time", return_value=now + monitor_dashboard.SESSION_REFRESH_FAILURE_RETRY_SECONDS):
            self.assertEqual(state._due_session_refreshes(), [({"id": "account", "label": "Account"}, "7d")])
        self.assertEqual(state.session_refresh_attempts, {})
        self.assertEqual(state.session_refresh_costs, {})
        self.assertEqual(state.session_refresh_procedures, set())
        self.assertEqual(state.session_refresh_failed, {})

    def test_session_refresh_failure_reports_unknown_cost(self):
        now = 1_000_000
        reset_at = datetime.fromtimestamp(now + monitor_dashboard.SESSION_REFRESH_WINDOW_SECONDS["7d"], timezone.utc).isoformat().replace("+00:00", "Z")
        state = object.__new__(monitor_dashboard.UsageDashboardState)
        state.accounts = SimpleNamespace(session_refresh_credentials=lambda: [{"id": "account", "label": "Account"}])
        state.account_statuses = {"account": {"windows": {"7d": {"usedPercent": 0, "resetAt": reset_at}}}}
        state.session_refresh_attempts = {("account", "7d"): monitor_dashboard.SESSION_REFRESH_MAX_ATTEMPTS}
        state.session_refresh_costs = {("account", "7d"): None}
        state.session_refresh_reset_at = {("account", "7d"): now}
        state.session_refresh_procedures = {("account", "7d")}
        state.session_refresh_failed = {}
        state.session_refresh_suppressed_reset_at = {}
        with mock.patch.object(monitor_dashboard, "console_log") as logged, mock.patch.object(monitor_dashboard.time, "time", return_value=now):
            state._due_session_refreshes()
        logged.assert_called_once_with("Manual refresh failed for 'Account' (7d) after 10 attempts; token API-equivalent cost: unavailable (Codex CLI did not report token usage).", level="error")

    def test_session_refresh_uses_sol_for_one_probe(self):
        with self.account_directory() as directory:
            usage_output = json.dumps({"type": "turn.completed", "usage": {"input_tokens": 14_641, "cached_input_tokens": 11_008, "cache_write_input_tokens": 0, "output_tokens": 718}})
            with mock.patch.object(monitor_session_refresh, "find_codex_executable", return_value="codex"), mock.patch.object(monitor_session_refresh.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout=usage_output)) as run:
                refreshed, auth_data, cost = monitor_session_refresh.refresh_session(directory)
        self.assertTrue(refreshed)
        self.assertIsNone(auth_data)
        self.assertEqual(cost, 0.0155468)
        self.assertIn("gpt-6.2-sol", run.call_args.args[0])
        self.assertIn('model_reasoning_effort="low"', run.call_args.args[0])
        self.assertTrue(run.call_args.args[0][-1].startswith("Explain "))
        self.assertIn("--json", run.call_args.args[0])
        self.assertEqual(run.call_count, 1)

    def test_inactive_poll_refresh_commit_does_not_overwrite_changed_credentials(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            credential = manager.inactive_ready_credentials()[0]
            changed = json.dumps(self.account_auth("acct-b", "refresh-newer")).encode()
            manager._account_path(credential["id"]).write_bytes(changed)
            refreshed = json.dumps(self.account_auth("acct-b", "refresh-polled")).encode()

            self.assertFalse(manager.commit_polled_credentials(credential["id"], credential["fingerprint"], refreshed))
            self.assertEqual(manager._account_path(credential["id"]).read_bytes(), changed)

    def test_inactive_ready_account_refreshes_expiring_access_token_but_empty_account_is_skipped(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", quota_history=directory / "quota.jsonl", sample_log=directory / "samples.jsonl",
                codex_home=directory, sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print"):
                second_id = state.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            state.accounts.status()
            with mock.patch("builtins.print"):
                empty_id = state.create_account("Empty")["activeAccountId"]
                state.switch_account("ppl-pro")

            usage_response = {
                'rate_limit': {
                    'primary_window': {
                        'limit_window_seconds': 18000,
                        'used_percent': 12,
                        'reset_at': 1893456000,
                        'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                    },
                    'secondary_window': {
                        'limit_window_seconds': 604800,
                        'used_percent': 34,
                        'reset_at': 1893888000,
                        'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                    },
                },
                'plan_type': 'plus',
            }
            with mock.patch.object(monitor_common, "token_expired", return_value=True), mock.patch.object(
                monitor_common, "request_json", return_value=(200, {"account_id": "acct-b", "access_token": "access-rotated", "refresh_token": "refresh-rotated"}),
            ) as refresh_request, mock.patch.object(monitor_quota, "request_json", return_value=(200, usage_response)):
                self.assertEqual(state.poll_due_inactive_accounts(now=100), 1)

            refresh_request.assert_called_once()
            self.assertEqual(json.loads(state.accounts._account_path(second_id).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-rotated")
            self.assertFalse(state.accounts._account_path(empty_id).exists())
            self.assertEqual([credential["id"] for credential in state.accounts.inactive_ready_credentials()], [second_id])

    def test_inactive_poll_failure_is_exposed_as_stale_account_health(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", quota_history=directory / "quota.jsonl", sample_log=directory / "samples.jsonl",
                codex_home=directory, sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print"):
                second_id = state.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            state.accounts.status()
            with mock.patch("builtins.print"):
                state.switch_account("ppl-pro")

            with mock.patch.object(state, "_poll_inactive_account", side_effect=UsageError("refresh rejected")), mock.patch("sys.stderr"):
                self.assertEqual(state.poll_due_inactive_accounts(now=100), 0)

            account = next(account for account in state.status_payload()["accounts"]["items"] if account["id"] == second_id)
            self.assertTrue(account["pollError"])
            self.assertTrue(account["stale"])
            self.assertIsNotNone(account["pollErrorAt"])

    def test_dashboard_prints_secret_free_account_events(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-secret-a")), encoding="utf-8")
            args = SimpleNamespace(
                auth=auth_path, state=directory / "state.json", history=directory / "history.jsonl", sample_log=directory / "samples.jsonl", codex_home=directory,
                sample_log_max_bytes=1024, compact_history_days=None,
            )
            args.agents_skills = directory / ".agents" / "skills"
            state = monitor_dashboard.UsageDashboardState(args, object())
            with mock.patch("builtins.print") as printed:
                second_id = state.create_account("Second\nAccount")["activeAccountId"]
                auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-secret-b")), encoding="utf-8")
                state.accounts.status()
                state.switch_account("ppl-pro")
                state.switch_account(second_id)
                state.rename_account(second_id, "Renamed Second")
                state.switch_account("ppl-pro")
                state.delete_account(second_id)
            output = "\n".join(call.args[0] for call in printed.call_args_list)
            self.assertIn("Account event: saved 'Current account' and prepared 'Second\\nAccount' for sign-in.", output)
            self.assertIn("Account event: switched from 'Second\\nAccount' to 'Current account'.", output)
            self.assertIn("Account event: switched from 'Current account' to 'Second\\nAccount'.", output)
            self.assertIn("Account event: renamed 'Second\\nAccount' to 'Renamed Second'.", output)
            self.assertIn("Account event: deleted 'Renamed Second'.", output)
            self.assertNotIn("refresh-secret", output)


    def test_account_rename_rolls_back_callback_when_manifest_save_fails(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=directory / "accounts")
            rollback = mock.Mock()
            with mock.patch.object(manager, "_save_manifest", side_effect=OSError("disk full")), self.assertRaises(AccountError):
                manager.rename("ppl-pro", "Renamed Pro", lambda account_id, label: rollback)
            rollback.assert_called_once_with()
            self.assertEqual(manager.active_account()["label"], "Current account")

    def test_account_rename_keeps_manifest_when_callback_fails(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=directory / "accounts")
            with self.assertRaises(AccountError):
                manager.rename("ppl-pro", "Renamed Pro", mock.Mock(side_effect=OSError("callback failed")))
            self.assertEqual(manager.active_account()["label"], "Current account")

    def test_account_manager_recovers_live_identity_mismatch(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            self.assertFalse(manager.reconcile_active_from_live()[0])
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")

    def test_new_account_accepts_rotated_id_token_and_saves_current_auth(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            changed = self.account_auth("acct-a", "refresh-new")
            changed["tokens"]["id_token"] = "id-another-login"
            auth_path.write_text(json.dumps(changed), encoding="utf-8")
            manager.create_account("Second")

            self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["id_token"], "id-another-login")
            self.assertFalse(auth_path.exists())
            self.assertNotEqual(manager.status()["activeAccountId"], "ppl-pro")
            self.assertEqual(len(manager.status()["items"]), 2)

    def test_switch_recovers_changed_account_id_even_when_id_token_matches(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            changed = self.account_auth("acct-other", "refresh-other")
            changed["tokens"]["id_token"] = "id-acct-a"
            auth_path.write_text(json.dumps(changed), encoding="utf-8")
            saved = (manager.root / "ppl-pro" / "auth.json").read_bytes()

            status = manager.switch(second_id)

            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-b")
            self.assertEqual((manager.root / "ppl-pro" / "auth.json").read_bytes(), saved)
            self.assertEqual(status["activeAccountId"], second_id)

    def test_account_change_recovers_when_verification_fields_are_missing(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            live = self.account_auth("acct-a", "refresh-a")
            del live["tokens"]["account_id"]
            auth_path.write_text(json.dumps(live), encoding="utf-8")

            status = manager.create_account("Second")

            self.assertTrue(status["awaitingLogin"])
            self.assertEqual(json.loads(manager._account_path("ppl-pro").read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")

    def test_signed_out_external_update_is_recovered_before_switch(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            signed_out = {"auth_mode": "chatgpt", "tokens": {}}
            auth_path.write_text(json.dumps(signed_out), encoding="utf-8")

            manager.switch(second_id)
            status = manager.switch("ppl-pro")

            self.assertEqual(status["activeAccountId"], "ppl-pro")
            self.assertTrue(next(account for account in status["items"] if account["id"] == "ppl-pro")["ready"])
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")

    def test_signed_out_external_update_recovers_saved_auth_before_release(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.manifest["cloudBindingEnabled"] = True
            manager._find("ppl-pro")["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine"}
            manager._save_manifest()
            signed_out = {"auth_mode": "chatgpt", "tokens": {}}
            auth_path.write_text(json.dumps(signed_out), encoding="utf-8")
            second_id = manager.create_account("Second")["activeAccountId"]
            cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(return_value={}))

            status = manager.release_cloud_account(cloud, "ppl-pro")

            self.assertEqual(status["activeAccountId"], second_id)
            self.assertEqual([account["id"] for account in status["items"]], [second_id])
            released = json.loads(cloud.release_account.call_args.args[1].decode("utf-8"))
            self.assertEqual(released["tokens"]["refresh_token"], "refresh-a")
            cloud.begin_account_transition.assert_called_once_with("release", accountId="ppl-pro", accountKey="key-a", authSha256=hashlib.sha256(json.dumps(self.account_auth("acct-a", "refresh-a")).encode()).hexdigest())

    def test_new_empty_accounts_support_create_switch_rename_and_delete(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            first_id = manager.create_account("First")["activeAccountId"]
            second_id = manager.create_account("Second")["activeAccountId"]
            manager.manifest["cloudBindingEnabled"] = True
            manager._save_manifest()

            self.assertEqual(manager.switch(first_id)["activeAccountId"], first_id)
            self.assertFalse(auth_path.exists())
            self.assertEqual(manager.rename(first_id, "First empty")["items"][0]["label"], "First empty")
            self.assertEqual(manager.switch(second_id)["activeAccountId"], second_id)
            status = manager.delete(first_id)

            self.assertEqual(status["activeAccountId"], second_id)
            self.assertEqual([account["id"] for account in status["items"]], [second_id])
            self.assertTrue(status["awaitingLogin"])
            self.assertFalse(auth_path.exists())

    def test_releasing_active_account_is_rejected(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            empty_id = manager.create_account("Empty")["activeAccountId"]
            manager.manifest["cloudBindingEnabled"] = True
            manager._find("ppl-pro")["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine"}
            manager._save_manifest()
            manager.switch("ppl-pro")
            cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(return_value={}))

            with self.assertRaises(AccountError) as raised:
                manager.release_cloud_account(cloud, "ppl-pro")

            self.assertEqual(raised.exception.status, 409)
            self.assertEqual(manager.status()["activeAccountId"], "ppl-pro")
            self.assertTrue(auth_path.exists())
            cloud.release_account.assert_not_called()

    def test_new_empty_account_release_uploads_transferable_placeholder(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            empty_id = manager.create_account("Empty")["activeAccountId"]
            manager.manifest["cloudBindingEnabled"] = True
            manager._save_manifest()
            manager.switch("ppl-pro")

            cloud = SimpleNamespace(
                new_account_key=mock.Mock(return_value="placeholder-key"), begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(),
                release_account=mock.Mock(return_value={}),
            )

            status = manager.release_cloud_account(cloud, empty_id)

            self.assertEqual(status["activeAccountId"], "ppl-pro")
            self.assertEqual([account["id"] for account in status["items"]], ["ppl-pro"])
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")
            cloud.new_account_key.assert_called_once_with()
            cloud.begin_account_transition.assert_called_once_with("release", accountId=empty_id, accountKey="placeholder-key", authSha256=hashlib.sha256(b"{}").hexdigest())
            cloud.release_account.assert_called_once_with("placeholder-key", b"{}", {"accountId": None, "email": None}, "Empty", ready=False, key_type="opaque", account_type="account", config_header_toml="")

    def test_duplicate_openai_profiles_release_to_distinct_opaque_cloud_keys(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second A")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-b")), encoding="utf-8")
            manager.status()
            third_id = manager.create_account("Third")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-c")), encoding="utf-8")
            manager.status()
            cloud = SimpleNamespace(
                new_account_key=mock.Mock(side_effect=("key-a", "key-b")), begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(return_value={}),
            )

            manager.release_cloud_account(cloud, "ppl-pro")
            status = manager.release_cloud_account(cloud, second_id)

            self.assertEqual([account["id"] for account in status["items"]], [third_id])
            self.assertEqual([call.args[0] for call in cloud.release_account.call_args_list], ["key-a", "key-b"])
            self.assertEqual([call.kwargs["key_type"] for call in cloud.release_account.call_args_list], ["opaque", "opaque"])
            self.assertEqual([json.loads(call.args[1])["tokens"]["refresh_token"] for call in cloud.release_account.call_args_list], ["refresh-a", "refresh-b"])

    def test_empty_cloud_account_binds_as_login_placeholder(self):
        with self.account_directory() as directory:
            manager = AccountManager(directory / "auth.json", root=Path(directory / "auth.json").parent / "accounts")
            cloud = SimpleNamespace(
                begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), machine_id="machine", delete_account_payloads=mock.Mock(),
                bind_account=mock.Mock(return_value=({"accountKey": "placeholder-key", "keyType": "opaque", "accountId": None, "label": "Empty", "ready": False}, b"{}", '"etag"')),
            )

            status = manager.bind_cloud_account(cloud, "placeholder-key")

            bound_record = manager._find_cloud_key("placeholder-key")
            bound = next(account for account in status["items"] if account["id"] == bound_record["id"])
            self.assertFalse(bound["ready"])
            self.assertFalse((manager.root / bound["id"] / "auth.json").exists())
            cloud.delete_account_payloads.assert_called_once_with("placeholder-key", '"etag"')

            manager.manifest["activeAccountId"] = bound["id"]
            manager._save_manifest()
            (directory / "auth.json").write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            self.assertTrue(manager.reconcile_pending_login())
            other_id = manager.create_account("Other")["activeAccountId"]
            release_cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(return_value={}))
            manager.switch(other_id)
            manager.release_cloud_account(release_cloud, bound["id"])
            self.assertEqual(release_cloud.release_account.call_args.args[0], "placeholder-key")
            self.assertTrue(release_cloud.release_account.call_args.kwargs["ready"])
            self.assertEqual(release_cloud.release_account.call_args.kwargs["key_type"], "opaque")

    def test_account_change_recovers_missing_live_auth_before_switching(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.unlink()

            status = manager.create_account("Second")

            self.assertNotEqual(status["activeAccountId"], "ppl-pro")
            self.assertTrue(status["awaitingLogin"])
            self.assertFalse(auth_path.exists())
            self.assertEqual(config_path.read_text(encoding="utf-8"), 'model = "gpt-5"\n')
            self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")
            self.assertEqual(manager._find("ppl-pro")["identity"]["accountId"], "acct-a")
            self.assertEqual(AccountManager(auth_path, root=Path(auth_path).parent / "accounts")._find("ppl-pro")["identity"]["accountId"], "acct-a")

    def test_account_change_recovers_empty_live_auth_before_switching(self):
        with self.account_directory() as directory:
            auth_path, config_path = directory / "auth.json", directory / "config.toml"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            config_path.write_text('model = "gpt-5"\n', encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text("{}\n", encoding="utf-8")

            status = manager.create_account("Second")

            self.assertTrue(status["awaitingLogin"])
            self.assertFalse(auth_path.exists())
            self.assertEqual(config_path.read_text(encoding="utf-8"), 'model = "gpt-5"\n')
            self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")
            self.assertEqual(manager._find("ppl-pro")["identity"]["accountId"], "acct-a")

    def test_account_change_recovers_incomplete_auth_from_a_different_user(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps({"auth_mode": "chatgpt", "tokens": {"account_id": "acct-b", "access_token": "access-b"}}), encoding="utf-8")

            status = manager.create_account("Second")

            self.assertNotEqual(status["activeAccountId"], "ppl-pro")
            self.assertEqual(json.loads(manager._account_path("ppl-pro").read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")

    def test_account_switch_recovers_missing_or_empty_live_auth(self):
        for empty_auth in (None, b"", b"{}\n"):
            with self.subTest(empty_auth=empty_auth), self.account_directory() as directory:
                auth_path = directory / "auth.json"
                auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
                manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
                second_id = manager.create_account("Second")["activeAccountId"]
                auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
                manager.status()
                manager.switch("ppl-pro")
                if empty_auth is None:
                    auth_path.unlink()
                else:
                    auth_path.write_bytes(empty_auth)

                status = manager.switch(second_id)

                self.assertEqual(status["activeAccountId"], second_id)
                self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-b")
                self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")
                self.assertEqual(manager._find("ppl-pro")["identity"]["accountId"], "acct-a")

    def test_incomplete_external_account_is_recovered_after_reload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text("{}\n", encoding="utf-8")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            auth_path.write_text(json.dumps({"auth_mode": "chatgpt", "tokens": {"account_id": "acct-other", "access_token": "access-other"}}), encoding="utf-8")

            status = manager.switch(second_id)

            self.assertEqual(status["activeAccountId"], second_id)
            self.assertEqual(json.loads(manager._account_path("ppl-pro").read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")

    def test_account_attribution_matches_registered_identity_and_marks_unregistered_unknown(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.rename("ppl-pro", "Recorded Account")
            self.assertEqual(manager.attribution_for_auth(self.account_auth("acct-a", "another-refresh")), {"accountSlotId": "ppl-pro", "accountLabel": "Recorded Account"})
            self.assertEqual(manager.attribution_for_auth(self.account_auth("not-registered", "refresh-x")), {"accountSlotId": "unknown", "accountLabel": "Unknown"})

    def test_duplicate_pending_openai_login_creates_an_independent_credential_profile(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            pending_id = manager.create_account("Duplicate")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-new")), encoding="utf-8")
            status = manager.status()

            self.assertEqual(status["activeAccountId"], pending_id)
            self.assertFalse(status["awaitingLogin"])
            self.assertIsNone(status["error"])
            self.assertIsNone(status["message"])
            self.assertTrue(auth_path.exists())
            self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")
            self.assertEqual(json.loads(manager._account_path(pending_id).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-new")
            self.assertTrue(manager._find(pending_id)["ready"])
            self.assertEqual(manager._find("ppl-pro")["identity"]["accountId"], manager._find(pending_id)["identity"]["accountId"])
            self.assertEqual(manager.attribution_for_auth(self.account_auth("acct-a", "another-refresh"))["accountSlotId"], pending_id)
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), manager)
            self.assertEqual(cloud.usage_account_id("ppl-pro"), cloud.usage_account_id(pending_id))

    def test_duplicate_openai_profiles_refresh_credentials_independently(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-b")), encoding="utf-8")
            manager.status()
            first_path = manager._account_path("ppl-pro")
            original_fingerprint = auth_fingerprint(first_path.read_bytes())

            self.assertTrue(manager.commit_polled_credentials("ppl-pro", original_fingerprint, json.dumps(self.account_auth("acct-a", "refresh-a-new")).encode()))
            self.assertEqual(json.loads(first_path.read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a-new")
            self.assertEqual(json.loads(manager._account_path(second_id).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-b")

    def test_duplicate_api_key_is_rejected_for_create_and_pending_login(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")

            with self.assertRaises(AccountError) as raised:
                manager.create_account("Duplicate API", "api", "sk-api")
            self.assertEqual(raised.exception.status, 409)

            pending_id = manager.create_account("Pending")["activeAccountId"]
            auth_path.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            status = manager.status()
            self.assertEqual(status["activeAccountId"], pending_id)
            self.assertTrue(status["awaitingLogin"])
            self.assertFalse(auth_path.exists())
            self.assertFalse(manager._find(pending_id)["ready"])

    def test_pending_login_requires_account_id_even_when_id_token_matches(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            original = self.account_auth("acct-a", "refresh-a")
            original["tokens"]["id_token"] = "stable-id-token"
            auth_path.write_text(json.dumps(original), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            pending_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps({"tokens": {"access_token": "access-new", "id_token": "stable-id-token", "refresh_token": "refresh-new"}}), encoding="utf-8")

            status = manager.status()

            self.assertEqual(status["activeAccountId"], pending_id)
            self.assertTrue(status["awaitingLogin"])
            self.assertIn("account_id", status["error"])
            self.assertTrue(auth_path.exists())
            self.assertEqual(json.loads((manager.root / "ppl-pro" / "auth.json").read_text(encoding="utf-8"))["tokens"]["refresh_token"], "refresh-a")

    def test_pending_account_survives_restart_and_ignores_incomplete_auth(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            pending_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps({"auth_mode": "chatgpt", "tokens": {"account_id": "acct-b", "access_token": "access-b"}}), encoding="utf-8")
            reloaded = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            self.assertEqual(reloaded.status()["activeAccountId"], pending_id)
            self.assertTrue(reloaded.status()["awaitingLogin"])
            self.assertIn("refresh token", reloaded.status()["error"])

    def test_account_switch_rolls_live_auth_back_when_manifest_commit_fails(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()

            def fail_save():
                raise OSError("simulated manifest failure")

            with mock.patch.object(manager, "_save_manifest", side_effect=fail_save):
                with self.assertRaises(AccountError) as raised:
                    manager.switch("ppl-pro")
            self.assertEqual(raised.exception.status, 500)
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-b")
            self.assertEqual(manager.status()["activeAccountId"], second_id)

    def test_account_switch_does_not_touch_universal_config_or_sessions(self):
        with self.account_directory() as home:
            auth_path = home / "auth.json"
            config_path = home / "config.toml"
            session_path = home / "sessions" / "sample.jsonl"
            session_path.parent.mkdir()
            config_path.write_bytes(b'model = "universal"\n')
            session_path.write_bytes(b'{"conversation":"shared"}\n')
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            self.assertEqual(config_path.read_bytes(), b'model = "universal"\n')
            self.assertEqual(session_path.read_bytes(), b'{"conversation":"shared"}\n')

    def test_account_rename_changes_only_manifest_label(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            original = json.dumps(self.account_auth("acct-a", "refresh-a"), separators=(",", ":")).encode()
            auth_path.write_bytes(original)
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            status = manager.rename("ppl-pro", "Renamed Pro")
            self.assertEqual(status["items"][0]["label"], "Renamed Pro")
            self.assertEqual(auth_path.read_bytes(), original)
            self.assertEqual((manager.root / "ppl-pro" / "auth.json").read_bytes(), original)

    def test_bound_local_account_rename_never_calls_cloud(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.manifest["cloudBindingEnabled"] = True
            manager.active_account()["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine", "etag": '"old"'}
            manager._save_manifest()

            cloud = SimpleNamespace(rename_account_state=mock.Mock(side_effect=AssertionError("cloud rename must not be called")))

            status = manager.rename("ppl-pro", "Local Name")

            self.assertEqual(status["items"][0]["label"], "Local Name")
            self.assertEqual(manager.active_account()["cloud"]["etag"], '"old"')
            cloud.rename_account_state.assert_not_called()

    def test_deleting_active_account_is_rejected_and_keeps_shared_files(self):
        with self.account_directory() as home:
            auth_path = home / "auth.json"
            config_path = home / "config.toml"
            session_path = home / "sessions" / "sample.jsonl"
            session_path.parent.mkdir()
            config_path.write_bytes(b'model = "universal"\n')
            session_path.write_bytes(b'{"conversation":"shared"}\n')
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            with self.assertRaises(AccountError) as raised:
                manager.delete("ppl-pro")
            self.assertEqual(raised.exception.status, 409)
            self.assertEqual(manager.status()["activeAccountId"], "ppl-pro")
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")
            self.assertTrue((manager.root / "ppl-pro").exists())
            self.assertEqual(config_path.read_bytes(), b'model = "universal"\n')
            self.assertEqual(session_path.read_bytes(), b'{"conversation":"shared"}\n')

    def test_deleting_only_account_is_rejected(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            with self.assertRaises(AccountError) as raised:
                manager.delete("ppl-pro")
            self.assertEqual(raised.exception.status, 409)
            self.assertTrue(auth_path.exists())

    def test_releasing_only_account_is_rejected(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock())

            with self.assertRaises(AccountError) as raised:
                manager.release_cloud_account(cloud, "ppl-pro")

            self.assertEqual(raised.exception.status, 409)
            self.assertTrue(auth_path.exists())
            cloud.release_account.assert_not_called()

    def test_account_delete_rolls_back_live_and_vault_when_manifest_save_fails(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            manager.switch(second_id)
            with mock.patch.object(manager, "_save_manifest", side_effect=OSError("simulated manifest failure")):
                with self.assertRaises(AccountError) as raised:
                    manager.delete("ppl-pro")
            self.assertEqual(raised.exception.status, 500)
            self.assertEqual(manager.status()["activeAccountId"], second_id)
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-b")
            self.assertTrue((manager.root / "ppl-pro" / "auth.json").exists())

    def test_deleting_bound_local_account_never_calls_cloud(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.switch("ppl-pro")
            manager.manifest["cloudBindingEnabled"] = True
            manager._find("ppl-pro")["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine"}
            manager._find(second_id)["cloud"] = {"state": "bound-local", "accountKey": "key-b", "boundMachineId": "machine"}
            manager._save_manifest()
            cloud = SimpleNamespace(delete_account_payloads=mock.Mock(return_value={"deleted": True}))

            status = manager.delete(second_id)

            self.assertEqual(status["activeAccountId"], "ppl-pro")
            self.assertEqual(json.loads(auth_path.read_text(encoding="utf-8"))["tokens"]["account_id"], "acct-a")
            self.assertFalse((manager.root / second_id).exists())
            cloud.delete_account_payloads.assert_not_called()

    def test_cloud_account_release_failure_leaves_local_credentials_and_active_account_unchanged(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager.manifest["cloudBindingEnabled"] = True
            manager._find("ppl-pro")["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine"}
            manager._save_manifest()
            before_live, before_vault, before_manifest = auth_path.read_bytes(), (manager.root / "ppl-pro" / "auth.json").read_bytes(), manager.manifest_path.read_bytes()
            cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(side_effect=CloudError("offline", 502)))

            with self.assertRaises(AccountError) as raised:
                manager.release_cloud_account(cloud, "ppl-pro")

            self.assertEqual(raised.exception.status, 502)
            self.assertEqual(auth_path.read_bytes(), before_live)
            self.assertEqual((manager.root / "ppl-pro" / "auth.json").read_bytes(), before_vault)
            self.assertEqual(manager.manifest_path.read_bytes(), before_manifest)
            self.assertEqual(manager.status()["activeAccountId"], second_id)
            cloud.clear_account_transition.assert_called_once_with()

    def test_compact_monitor_state_preserves_account_slot_on_state_and_sample(self):
        compact = compact_monitor_state({"activeAccountSlotId": "ppl-pro", "lastSample": {"checkedAt": "2030-01-01T00:00:00Z", "activeAccountSlotId": "ppl-pro", "windows": {}, "errors": {}}})
        self.assertEqual(compact["activeAccountSlotId"], "ppl-pro")
        self.assertEqual(compact["lastSample"]["activeAccountSlotId"], "ppl-pro")

    def test_poll_sleep_seconds_counts_from_acquire_start(self):
        self.assertEqual(poll_sleep_seconds(100, 60, now=112), 48)

    def test_poll_sleep_seconds_returns_zero_after_interval_overrun(self):
        self.assertEqual(poll_sleep_seconds(100, 60, now=175), 0)

    def test_poll_sleep_seconds_keeps_minimum_interval_of_one_second(self):
        self.assertEqual(poll_sleep_seconds(100, 0, now=100.25), 0.75)

    def test_quota_extraction_finds_5h_and_7d_windows(self):
        compact = compact_quota({
            'rate_limit': {
                'primary_window': {
                    'used_percent': 42.5,
                    'limit_window_seconds': 18000,
                    'reset_at': 1893456000,
                    'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                },
                'secondary_window': {
                    'used_percent': 61,
                    'limit_window_seconds': 604800,
                    'reset_at': 1893888000,
                    'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                },
            },
            'plan_type': 'plus',
        })

        windows = quota_history_windows({"checkedAt": "2030-01-01T00:00:00Z", "usage": compact})

        self.assertTrue(compact["complete"])
        self.assertEqual(windows["5h"]["usedPercent"], 42.5)
        self.assertEqual(windows["7d"]["usedPercent"], 61)
        self.assertEqual(windows["5h"]["resetAt"], 1893456000)
        self.assertEqual(windows["5h"]["plan"], "plus")
        self.assertEqual(windows["7d"]["plan"], "plus")
        self.assertEqual(windows["7d"]["planMultiplier"], 1.0)

    def test_quota_extraction_uses_parent_plan_as_window_fallback(self):
        compact = compact_quota({
            'rate_limit': {
                'primary_window': {
                    'used_percent': 3,
                    'limit_window_seconds': 18000,
                    'reset_at': 1893888000,
                    'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                },
                'secondary_window': {
                    'used_percent': 4,
                    'limit_window_seconds': 604800,
                    'reset_at': 1893888000,
                    'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                },
            },
            'plan_type': 'pro',
        })

        windows = quota_history_windows({"checkedAt": "2030-01-01T00:00:00Z", "usage": compact})

        self.assertEqual(windows["5h"]["plan"], "pro")
        self.assertEqual(windows["5h"]["planMultiplier"], 10.0)
        self.assertEqual(windows["7d"]["plan"], "pro")
        self.assertEqual(windows["7d"]["planMultiplier"], 10.0)

    def test_quota_extraction_treats_missing_5h_as_unavailable(self):
        compact = compact_quota({
            'rate_limit': {
                'secondary_window': {
                    'used_percent': 61,
                    'limit_window_seconds': 604800,
                    'reset_at': 1893888000,
                    'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                },
                'primary_window': None,
            },
            'plan_type': 'plus',
        })

        windows = quota_history_windows({"checkedAt": "2030-01-01T00:00:00Z", "usage": compact})

        self.assertTrue(compact["complete"])
        self.assertIsNone(windows["5h"]["usedPercent"])
        self.assertTrue(windows["5h"]["unavailable"])
        self.assertFalse(windows["7d"]["unavailable"])

    def test_quota_extraction_treats_missing_7d_as_unavailable(self):
        compact = compact_quota({
            'rate_limit': {
                'primary_window': {
                    'used_percent': 42,
                    'limit_window_seconds': 18000,
                    'reset_at': 1893888000,
                    'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                },
                'secondary_window': None,
            },
            'plan_type': 'plus',
        })

        windows = quota_history_windows({"checkedAt": "2030-01-01T00:00:00Z", "usage": compact})

        self.assertTrue(compact["complete"])
        self.assertIsNone(windows["7d"]["usedPercent"])
        self.assertTrue(windows["7d"]["unavailable"])
        self.assertFalse(windows["5h"]["unavailable"])

    def test_quota_extraction_reports_missing_used_percent(self):
        with self.assertRaisesRegex(UsageError, "Incompatible usage API response.*used_percent"):
            compact_quota({
                'plan_type': 'plus',
                'rate_limit': {
                    'primary_window': {
                        'limit_window_seconds': 18000,
                        'remaining_percent': 30,
                        'reset_at': 1893456000,
                        'reset_after_seconds': 1893456000 - int(monitor_common.time.time()),
                    },
                    'secondary_window': None,
                },
            })

    def test_collect_usage_sample_loads_auth_for_remote_usage(self):
        original_load_json = monitor_history.load_json
        original_fetch_usage = monitor_history.fetch_usage
        try:
            monitor_history.load_json = lambda path: {"authPath": str(path)}
            monitor_history.fetch_usage = lambda auth, opener, auth_path, timeout, debug, retries=3, *args: {
                "endpoint": "test",
                "status": 200,
                "usage": compact_quota({
                    'rate_limit': {
                        'primary_window': {
                            'used_percent': 12,
                            'limit_window_seconds': 18000,
                            'reset_at': 1893888000,
                            'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                        },
                        'secondary_window': {
                            'used_percent': 34,
                            'limit_window_seconds': 604800,
                            'reset_at': 1893888000,
                            'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                        },
                    },
                    'plan_type': 'plus',
                }),
            }

            sample = collect_usage_sample(SimpleNamespace(auth=Path("auth.json"), background_token_capture=True), object(), None)

            self.assertEqual(sample["windows"]["5h"]["usedPercent"], 12)
            self.assertEqual(sample["windows"]["7d"]["usedPercent"], 34)
            self.assertEqual(sample["errors"], {})
        finally:
            monitor_history.load_json = original_load_json
            monitor_history.fetch_usage = original_fetch_usage

    def test_collect_usage_sample_accepts_large_increase_without_retry(self):
        original_load_json = monitor_history.load_json
        original_fetch_usage = monitor_history.fetch_usage
        calls = []
        try:
            monitor_history.load_json = lambda path: {"authPath": str(path)}

            def fake_fetch_usage(auth, opener, auth_path, timeout, debug, retries=3, *args):
                calls.append(1)
                percent = 70 if len(calls) == 1 else 71
                debug.update({"rawResponse": remote_identity("user-old") | {"sample": len(calls)}})
                return {
                    "endpoint": "test",
                    "status": 200,
                    "usage": compact_quota({
                        'rate_limit': {
                            'primary_window': {
                                'used_percent': percent,
                                'limit_window_seconds': 18000,
                                'reset_at': 1893888000,
                                'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                            },
                            'secondary_window': {
                                'used_percent': 10,
                                'limit_window_seconds': 604800,
                                'reset_at': 1893888000,
                                'reset_after_seconds': 1893888000 - int(monitor_common.time.time()),
                            },
                        },
                        'plan_type': 'plus',
                    }),
                }

            monitor_history.fetch_usage = fake_fetch_usage

            sample = collect_usage_sample(
                SimpleNamespace(auth=Path("auth.json"), background_token_capture=True),
                object(),
                None,
                runtime_state={
                    "remoteUsageIdentity": remote_identity("user-old"),
                    "windows": {
                        "5h": {"baselinePercent": 10, "baselinePlan": "plus", "baselineMultiplier": 1.0},
                        "7d": {"baselinePercent": 10, "baselinePlan": "plus", "baselineMultiplier": 1.0},
                    },
                },
            )

            self.assertEqual(len(calls), 1)
            self.assertEqual(sample["windows"]["5h"]["usedPercent"], 70)
            self.assertEqual(sample["remoteUsage"]["rawResponse"]["sample"], 1)
        finally:
            monitor_history.load_json = original_load_json
            monitor_history.fetch_usage = original_fetch_usage

    def test_request_json_retries_network_errors_without_limit(self):
        class SuccessfulResponse:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def read(self):
                return b'{"ok": true}'

        class FailingOpener:
            def __init__(self):
                self.count = 0

            def open(self, request, timeout):
                self.count += 1
                if self.count <= 4:
                    raise urllib.error.URLError("temporary failure")
                return SuccessfulResponse()

        opener = FailingOpener()
        original_sleep = monitor_common.time.sleep
        try:
            monitor_common.time.sleep = lambda seconds: None
            status, data = request_json(opener, "GET", "https://example.invalid", {}, timeout=1, retries=2)

            self.assertEqual(status, 200)
            self.assertEqual(data, {"ok": True})
            self.assertEqual(opener.count, 5)
        finally:
            monitor_common.time.sleep = original_sleep

    def test_token_delta_uses_previous_persisted_sample(self):
        previous = {"totals": {"inputTokens": 10, "freshInputTokens": 9, "cachedInputTokens": 1, "outputTokens": 5, "totalTokens": 15, "requests": 1}}
        current = {"totals": {"inputTokens": 25, "freshInputTokens": 20, "cachedInputTokens": 5, "outputTokens": 15, "totalTokens": 40, "requests": 3}}

        sample = make_history_sample({"checkedAt": "2030-01-01T00:00:00Z", "tokenUsage": current}, previous)

        self.assertEqual(sample["tokenDelta"]["inputTokens"], 15)
        self.assertEqual(sample["tokenDelta"]["freshInputTokens"], 11)
        self.assertEqual(sample["tokenDelta"]["cachedInputTokens"], 4)
        self.assertEqual(sample["tokenDelta"]["cacheWriteInputTokens"], 0)
        self.assertEqual(sample["tokenDelta"]["outputTokens"], 10)
        self.assertEqual(sample["tokenDelta"]["totalTokens"], 25)
        self.assertEqual(sample["tokenDelta"]["requests"], 2)

    def test_cost_uses_uncached_cached_and_output_prices(self):
        costs = calculate_token_costs({
            "byModel": {
                "gpt-5.5": {
                    "freshInputTokens": 1_000_000,
                    "cachedInputTokens": 1_000_000,
                    "outputTokens": 1_000_000,
                },
            },
        })

        self.assertEqual(costs["inputCostUsd"], 5.0)
        self.assertEqual(costs["cachedInputCostUsd"], 0.5)
        self.assertEqual(costs["outputCostUsd"], 30.0)
        self.assertEqual(costs["totalCostUsd"], 35.5)

    def test_gpt_5_6_family_uses_tier_specific_prices(self):
        expected = {
            "gpt-5.6-sol": (4.0, 0.4, 5.0, 20.0, 29.4),
            "gpt-5.6-terra": (2.0, 0.2, 2.5, 12.0, 16.7),
            "gpt-5.6-luna": (0.2, 0.02, 0.25, 1.2, 1.67),
        }
        for model, (input_cost, cached_cost, cache_write_cost, output_cost, total_cost) in expected.items():
            with self.subTest(model=model):
                costs = calculate_token_costs({"byModel": {model: {"freshInputTokens": 1_000_000, "cachedInputTokens": 1_000_000, "cacheWriteInputTokens": 1_000_000, "outputTokens": 1_000_000}}})
                self.assertEqual(costs["inputCostUsd"], input_cost)
                self.assertEqual(costs["cachedInputCostUsd"], cached_cost)
                self.assertEqual(costs["cacheWriteInputCostUsd"], cache_write_cost)
                self.assertEqual(costs["outputCostUsd"], output_cost)
                self.assertEqual(costs["totalCostUsd"], total_cost)

    def test_fast_mode_changes_cost_without_changing_raw_token_counts(self):
        cases = {
            "gpt-5.4": (2.0, 2.5),
            "gpt-5.5": (2.5, 5.0),
            "gpt-5.6-sol": (2.0, 4.0),
            "gpt-5.6-terra": (2.0, 2.0),
            "gpt-5.6-luna": (2.0, 0.2),
            "gpt-5.3-codex": (2.0, 1.75),
        }
        for model, (multiplier, input_price) in cases.items():
            with self.subTest(model=model):
                raw_tokens = {"freshInputTokens": 1_000_000, "cachedInputTokens": 0, "cacheWriteInputTokens": 0, "outputTokens": 0}
                token_usage = {"byModel": {model: raw_tokens.copy()}, "fastByModel": {model: raw_tokens.copy()}}

                costs = calculate_token_costs(token_usage)

                self.assertEqual(costs["inputCostUsd"], input_price * multiplier)
                self.assertEqual(token_usage["byModel"][model], raw_tokens)
                self.assertEqual(monitor_tokens.fast_mode_cost_multiplier(model), multiplier)

    def test_gpt_5_6_pricing_accepts_provider_and_snapshot_model_ids(self):
        self.assertEqual(pricing_for_model("openai/gpt-5.6-sol-2026-06-26"), {"input": 4.0, "cachedInput": 0.4, "cacheWriteInput": 5.0, "output": 20.0})
        self.assertEqual(pricing_for_model("gpt-5.6-terra-20260626"), {"input": 2.0, "cachedInput": 0.2, "cacheWriteInput": 2.5, "output": 12.0})
        self.assertEqual(pricing_for_model("GPT-5.6-LUNA"), {"input": 0.2, "cachedInput": 0.02, "cacheWriteInput": 0.25, "output": 1.2})
        self.assertEqual(pricing_for_model("gpt-5.6"), {"input": 4.0, "cachedInput": 0.4, "cacheWriteInput": 5.0, "output": 20.0})

    def test_gpt_6_pricing_accepts_model_family_and_astra_model_ids(self):
        expected = {"input": 10.0, "cachedInput": 1.0, "cacheWriteInput": 12.5, "output": 50.0}
        self.assertEqual(pricing_for_model("gpt-6"), expected)
        self.assertEqual(pricing_for_model("gpt-6-astra"), expected)
        self.assertEqual(pricing_for_model("openai/gpt-6-astra-20260430"), expected)
        self.assertEqual(monitor_tokens.fast_mode_cost_multiplier("gpt-6-astra"), 2.0)
        costs = calculate_token_costs({"byModel": {"gpt-6": {"freshInputTokens": 1_000_000, "cachedInputTokens": 1_000_000, "cacheWriteInputTokens": 1_000_000, "outputTokens": 1_000_000}}})
        self.assertEqual(costs, {"inputCostUsd": 10.0, "cachedInputCostUsd": 1.0, "cacheWriteInputCostUsd": 12.5, "outputCostUsd": 50.0, "totalCostUsd": 73.5})

    def test_gpt_6_models_use_model_specific_prices(self):
        for model, prices, total in (
            ("gpt-6.2-astra", {"input": 8.0, "cachedInput": 0.4, "cacheWriteInput": 10.0, "output": 40.0}, 58.4),
            ("gpt-6.2-sol", {"input": 2.0, "cachedInput": 0.1, "cacheWriteInput": 2.5, "output": 10.0}, 14.6),
            ("gpt-6.1-sol", {"input": 2.0, "cachedInput": 0.1, "cacheWriteInput": 2.5, "output": 10.0}, 14.6),
            ("gpt-6.1-terra", {"input": 1.0, "cachedInput": 0.05, "cacheWriteInput": 1.25, "output": 5.0}, 7.3),
            ("gpt-6-sol", {"input": 2.0, "cachedInput": 0.2, "cacheWriteInput": 2.5, "output": 10.0}, 14.7),
            ("gpt-6-luna", {"input": 0.1, "cachedInput": 0.01, "cacheWriteInput": 0.125, "output": 0.5}, 0.735),
        ):
            with self.subTest(model=model):
                self.assertEqual(pricing_for_model(f"openai/{model}-2026-09-22"), prices)
                self.assertEqual(pricing_for_model(f"openai/{model}-20261027"), prices)
                self.assertEqual(pricing_for_model(model.upper()), prices)
                tokens = {"freshInputTokens": 1_000_000, "cachedInputTokens": 1_000_000, "cacheWriteInputTokens": 1_000_000, "outputTokens": 1_000_000}
                self.assertEqual(calculate_token_costs({"byModel": {model: tokens}})["totalCostUsd"], total)
                self.assertEqual(monitor_tokens.pricing_epoch_for_model(model, "fast")["rates"], {key: value * 2 for key, value in prices.items()})

    def test_gpt_5_6_price_epochs_use_event_time_and_resolved_fast_rates(self):
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-terra", "default", "2026-07-29T23:59:59Z")["rates"]["input"], 2.5)
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-terra", "default", "2026-07-30T00:00:00Z")["rates"]["input"], 2.0)
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-sol", "fast", "2026-07-29T23:59:59Z")["rates"]["input"], 12.5)
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-sol", "fast", "2026-07-30T00:00:00Z")["rates"]["input"], 10.0)
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-sol", "fast", "2026-08-20T23:59:59Z")["rates"]["input"], 10.0)
        self.assertEqual(monitor_tokens.pricing_epoch_for_model("gpt-5.6-sol", "fast", "2026-08-21T00:00:00Z")["rates"]["input"], 8.0)

    def test_token_ledger_rejects_baselines_and_prices_rebuilt_events(self):
        with self.account_directory() as directory:
            old_cost = {"inputCostUsd": 2.5, "cachedInputCostUsd": 0.0, "cacheWriteInputCostUsd": 0.0, "outputCostUsd": 0.0, "totalCostUsd": 2.5}
            first_tokens = {"inputTokens": 1_000_000, "freshInputTokens": 1_000_000, "cachedInputTokens": 0, "cacheWriteInputTokens": 0, "outputTokens": 0, "totalTokens": 1_000_000, "requests": 1}
            legacy = {"sessionId": "historical", "updatedAt": "2026-07-20T00:00:00Z", "accountSlotId": "account", "accountLabel": "Account", "tokens": first_tokens, "cost": old_cost, "byModel": {"gpt-5.6-terra": {"tokens": first_tokens, "cost": old_cost}}}
            events = [
                {"eventId": "historical:1", "sessionId": "historical", "checkedAt": "2026-07-20T00:00:00Z", "model": "gpt-5.6-terra", "serviceTier": "default", "tokens": {"input": 1_000_000, "cachedInput": 0, "cacheWriteInput": 0, "output": 0}},
                {"eventId": "historical:2", "sessionId": "historical", "checkedAt": "2026-08-01T00:00:00Z", "model": "gpt-5.6-terra", "serviceTier": "default", "tokens": {"input": 1_000_000, "cachedInput": 0, "cacheWriteInput": 0, "output": 0}},
            ]

            with self.assertRaises(ValueError):
                monitor_token_ledger.canonical_token_ledger_rows([{"schemaVersion": 2, "recordType": "sessionBaseline", "session": legacy}])
            ledger = monitor_token_ledger._usage_records(events, "account", "Account", [])
            rows = monitor_token_ledger.token_sessions_from_ledger(ledger)
            repeated = monitor_token_ledger.token_sessions_from_ledger(monitor_token_ledger.canonical_token_ledger_rows(ledger))
            with mock.patch.dict(monitor_tokens.MODEL_PRICES_PER_MILLION, {"gpt-5.6-terra": {"input": 99.0, "cachedInput": 99.0, "cacheWriteInput": 99.0, "output": 99.0}}):
                reloaded = monitor_token_ledger.token_sessions_from_ledger(ledger)

        self.assertEqual(rows[0]["cost"]["totalCostUsd"], 4.5)
        self.assertEqual(repeated[0]["cost"]["totalCostUsd"], 4.5)
        self.assertEqual(reloaded[0]["cost"]["totalCostUsd"], 4.5)
        self.assertEqual([row["recordType"] for row in ledger], ["usage", "usage"])
        self.assertEqual(ledger[1]["cost"]["totalCostUsd"], 2.0)
        self.assertNotIn("pricingId", ledger[1])

    def test_token_ledger_uses_event_time_price_epochs_without_legacy_data(self):
        events = [
            {"eventId": "session:1", "sessionId": "session", "checkedAt": "2026-07-20T00:00:00Z", "model": "gpt-5.6-luna", "serviceTier": "default", "tokens": {"input": 1_000_000, "cachedInput": 0, "cacheWriteInput": 0, "output": 0}},
            {"eventId": "session:2", "sessionId": "session", "checkedAt": "2026-08-01T00:00:00Z", "model": "gpt-5.6-luna", "serviceTier": "default", "tokens": {"input": 1_000_000, "cachedInput": 0, "cacheWriteInput": 0, "output": 0}},
        ]

        ledger = monitor_token_ledger._usage_records(events, "account", "Account", [])
        sessions = monitor_token_ledger.token_sessions_from_ledger(ledger)

        self.assertEqual(sessions[0]["cost"]["totalCostUsd"], 1.2)
        self.assertEqual([row["cost"]["totalCostUsd"] for row in ledger], [1.0, 0.2])
        self.assertTrue(all(row["recordType"] == "usage" and "pricingId" not in row for row in ledger))

    def test_token_ledger_splits_one_session_across_normal_and_api_account_activations(self):
        events = [
            {"eventId": "session:1", "sessionId": "session", "checkedAt": "2030-01-01T00:30:00Z", "model": "gpt-5.5", "serviceTier": "default", "tokens": {"input": 100, "cachedInput": 20, "cacheWriteInput": 10, "output": 5}},
            {"eventId": "session:2", "sessionId": "session", "checkedAt": "2030-01-01T01:30:00Z", "model": "gpt-5.5", "serviceTier": "default", "tokens": {"input": 200, "cachedInput": 40, "cacheWriteInput": 20, "output": 10}},
        ]
        timeline = [
            {"checkedAt": "2030-01-01T00:00:00Z", "accountSlotId": "normal", "accountLabel": "Normal"},
            {"checkedAt": "2030-01-01T01:00:00Z", "accountSlotId": "api", "accountLabel": "API"},
        ]

        usage_rows = monitor_token_ledger._usage_records(events, "api", "API", timeline)
        sessions = monitor_token_ledger.token_sessions_from_ledger(usage_rows)

        self.assertEqual([(row["accountSlotId"], row["tokens"]["freshInputTokens"]) for row in sessions], [("normal", 70), ("api", 140)])
        self.assertEqual([row["accountSlotId"] for row in usage_rows], ["normal", "api"])

    def test_token_ledger_ignores_inactive_account_polling_when_given_the_activation_timeline(self):
        event = {"eventId": "session:1", "sessionId": "session", "checkedAt": "2030-01-01T01:30:00Z", "model": "gpt-5.5", "serviceTier": "default", "tokens": {"input": 100, "cachedInput": 0, "cacheWriteInput": 0, "output": 10}}
        activation_timeline = [{"checkedAt": "2030-01-01T01:00:00Z", "accountSlotId": "api", "accountLabel": "UU API Pro"}]

        usages = monitor_token_ledger._usage_records([event], "api", "UU API Pro", activation_timeline)
        usage_row = usages[0]

        self.assertEqual((usage_row["accountSlotId"], usage_row["accountLabel"]), ("api", "UU API Pro"))

    def test_history_sample_preserves_cumulative_cost_by_normalized_model(self):
        token_usage = {
            "totals": empty_token_totals(),
            "byModel": {
                "openai/gpt-5.6-sol-2026-06-26": {"freshInputTokens": 1_000_000, "cachedInputTokens": 0, "cacheWriteInputTokens": 0, "outputTokens": 0},
                "gpt-5.5": {"freshInputTokens": 1_000_000, "cachedInputTokens": 0, "cacheWriteInputTokens": 0, "outputTokens": 0},
            },
        }

        sample = make_history_sample({"checkedAt": "2030-01-01T00:00:00Z", "tokenUsage": token_usage}, None)

        self.assertEqual(sample["costByModel"]["gpt-5.6-sol"]["totalCostUsd"], 4)
        self.assertEqual(sample["costByModel"]["gpt-5.5"]["totalCostUsd"], 5)
        self.assertEqual(sample["cost"]["totalCostUsd"], 9)

    def test_parse_token_usage_uses_canonical_fields(self):
        self.assertEqual(parse_token_usage({"input_tokens": 100, "cached_input_tokens": 20, "cache_write_input_tokens": 30, "output_tokens": 10}), {"input": 100, "cachedInput": 20, "cacheWriteInput": 30, "output": 10})
        self.assertEqual(parse_token_usage({"input_tokens": 100, "output_tokens": 10}), {"input": 100, "cachedInput": 0, "cacheWriteInput": 0, "output": 10})
        self.assertEqual(parse_token_usage({"input_tokens": 0, "output_tokens": 0, "prompt_tokens": 100, "completion_tokens": 10, "cache_creation_input_tokens": 40}), {"input": 0, "cachedInput": 0, "cacheWriteInput": 0, "output": 0})
        self.assertIsNone(parse_token_usage({"prompt_tokens": 100, "completion_tokens": 10}))

    def canonical_session_scan(self, directory, db_name="usage.sqlite3", sync=True):
        store = getattr(self, "_canonical_scan_stores", {}).get((directory, db_name))
        if store is None:
            store = CanonicalDataStore(directory / db_name, "machine-a", lambda _slot: "v3:a", threading.RLock())
            self.addCleanup(store.index.close)
            self._canonical_scan_stores = {**getattr(self, "_canonical_scan_stores", {}), (directory, db_name): store}
        usage = store.sources.scan(directory)
        if not sync:
            return usage
        cost, cost_by_model = store.sources.sync_ledger("slot", "Slot", [], store.normalize_new_ledger)
        _, ledger = store.datasets("local")
        return usage | {"cost": cost, "costByModel": cost_by_model, "sessions": monitor_token_ledger.token_sessions_from_ledger(ledger)}

    def test_codex_session_scan_records_cumulative_deltas_by_session_and_model(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            rows = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "session-a", "session_id": "session-a"}},
                {"timestamp": "2030-01-01T00:00:01Z", "type": "turn_context", "payload": {"model": "openai/gpt-5.5-2030-01-01"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 100, "cached_input_tokens": 40, "cache_write_input_tokens": 2, "output_tokens": 10})}},
                {"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 150, "cached_input_tokens": 80, "cache_write_input_tokens": 5, "output_tokens": 20})}},
            ]
            (session_dir / "rollout.jsonl").write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")

            usage = self.canonical_session_scan(directory)

            self.assertEqual(len(usage["sessions"]), 1)
            session = usage["sessions"][0]
            self.assertEqual(session["sessionId"], "session-a")
            self.assertEqual(session["tokens"]["freshInputTokens"], 65)
            self.assertEqual(session["tokens"]["cachedInputTokens"], 80)
            self.assertEqual(session["tokens"]["cacheWriteInputTokens"], 5)
            self.assertEqual(session["tokens"]["outputTokens"], 20)
            self.assertEqual(session["tokens"]["requests"], 2)
            self.assertEqual(list(session["byModel"]), ["gpt-5.5"])
            self.assertEqual(session["cost"]["totalCostUsd"], 0.00099)

    def test_codex_session_scan_attributes_only_fast_turn_tokens_to_adjusted_cost(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            rows = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "session-fast", "session_id": "session-fast"}},
                {"timestamp": "2030-01-01T00:00:01Z", "type": "turn_context", "payload": {"model": "gpt-5.5", "thread_settings": {"service_tier": "default"}}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 100, "output_tokens": 10})}},
                {"timestamp": "2030-01-01T00:01:01Z", "type": "turn_context", "payload": {"model": "gpt-5.5", "thread_settings": {"service_tier": "fast"}}},
                {"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 150, "output_tokens": 20})}},
            ]
            (session_dir / "rollout.jsonl").write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")

            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["inputTokens"], 150)
            self.assertEqual(usage["totals"]["outputTokens"], 20)
            self.assertEqual(usage["fastByModel"]["gpt-5.5"]["inputTokens"], 50)
            self.assertEqual(usage["fastByModel"]["gpt-5.5"]["outputTokens"], 10)
            session_model = usage["sessions"][0]["byModel"]["gpt-5.5"]
            self.assertEqual(session_model["tokens"]["totalTokens"], 170)
            self.assertEqual(session_model["fastTokens"]["totalTokens"], 60)
            self.assertEqual(session_model["cost"]["totalCostUsd"], 0.002175)

    def test_codex_session_scan_reuses_unchanged_file_without_content_reads(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "stable.jsonl"
            path.write_text("\n".join(json.dumps(row) for row in [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "stable"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 10, "output_tokens": 2})}},
            ]) + "\n", encoding="utf-8")
            expected = self.canonical_session_scan(directory)

            with mock.patch.object(Path, "open", autospec=True, side_effect=Path.open) as opened:
                actual = self.canonical_session_scan(directory)

            opened.assert_not_called()
            self.assertEqual(actual, expected)

    def test_codex_session_scan_reads_only_appended_bytes(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "append.jsonl"
            path.write_text("\n".join(json.dumps(row) for row in [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "append"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 10, "output_tokens": 2})}},
            ]) + "\n", encoding="utf-8")
            self.canonical_session_scan(directory)
            offset = path.stat().st_size
            appended = (json.dumps({"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 25, "output_tokens": 5})}}) + "\n").encode()
            with path.open("ab") as stream:
                stream.write(appended)
            positions, read_sizes = [], []
            original_open = Path.open

            class TrackedStream:
                def __init__(self, stream):
                    self.stream = stream

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.stream.close()

                def seek(self, position, *args):
                    positions.append(position)
                    return self.stream.seek(position, *args)

                def read(self, *args):
                    data = self.stream.read(*args)
                    read_sizes.append(len(data))
                    return data

            with mock.patch.object(Path, "open", autospec=True, side_effect=lambda opened_path, *args, **kwargs: TrackedStream(original_open(opened_path, *args, **kwargs))):
                usage = self.canonical_session_scan(directory, sync=False)
            self._canonical_scan_stores[(directory, "usage.sqlite3")].sources.sync_ledger("slot", "Slot", [], self._canonical_scan_stores[(directory, "usage.sqlite3")].normalize_new_ledger)

            self.assertEqual(positions, [offset])
            self.assertEqual(read_sizes, [offset, len(appended)])
            self.assertEqual(usage["totals"]["inputTokens"], 25)
            self.assertEqual(usage["totals"]["outputTokens"], 5)
            self.assertEqual(usage["totals"]["requests"], 2)

    def test_codex_session_scan_finishes_bytes_appended_during_read(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "growing.jsonl"
            path.write_text(json.dumps({"type": "session_meta", "payload": {"id": "growing"}}) + "\n" + json.dumps({"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 10, "output_tokens": 2})}}) + "\n", encoding="utf-8")
            appended = (json.dumps({"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 20, "output_tokens": 4})}}) + "\n").encode()
            original_open, grew = Path.open, []

            class GrowingStream:
                def __init__(self, stream):
                    self.stream = stream

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.stream.close()

                def __getattr__(self, name):
                    return getattr(self.stream, name)

                def read(self, *args):
                    data = self.stream.read(*args)
                    if not grew:
                        grew.append(True)
                        with original_open(path, "ab") as writer:
                            writer.write(appended)
                    return data

            with mock.patch.object(Path, "open", autospec=True, side_effect=lambda opened_path, *args, **kwargs: GrowingStream(original_open(opened_path, *args, **kwargs))):
                usage = self.canonical_session_scan(directory, sync=False)
            store = self._canonical_scan_stores[(directory, "usage.sqlite3")]
            store.sources.sync_ledger("slot", "Slot", [], store.normalize_new_ledger)

            self.assertEqual(usage["totals"]["inputTokens"], 20)
            self.assertEqual(usage["totals"]["requests"], 2)

    def test_codex_session_scan_bounds_continuous_append_drain(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "continuously-growing.jsonl"
            def token_line(value):
                return (json.dumps({
                    "timestamp": f"2030-01-01T00:0{value // 10}:00Z", "type": "event_msg",
                    "payload": {"type": "token_count", "info": token_count_info({"input_tokens": value, "output_tokens": value // 5})},
                }) + "\n").encode()
            path.write_bytes(json.dumps({"type": "session_meta", "payload": {"id": "continuously-growing"}}).encode() + b"\n" + token_line(10))
            original_open, appended_values = Path.open, []

            class GrowingStream:
                def __init__(self, stream):
                    self.stream = stream

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.stream.close()

                def __getattr__(self, name):
                    return getattr(self.stream, name)

                def read(self, *args):
                    data = self.stream.read(*args)
                    value = 20 + len(appended_values) * 10
                    appended_values.append(value)
                    with original_open(path, "ab") as writer:
                        writer.write(token_line(value))
                    return data

            with mock.patch.object(Path, "open", autospec=True, side_effect=lambda opened_path, *args, **kwargs: GrowingStream(original_open(opened_path, *args, **kwargs))):
                usage = self.canonical_session_scan(directory, sync=False)
            store = self._canonical_scan_stores[(directory, "usage.sqlite3")]
            store.sources.sync_ledger("slot", "Slot", [], store.normalize_new_ledger)

            self.assertEqual(appended_values, [20, 30, 40])
            self.assertEqual((usage["totals"]["inputTokens"], usage["totals"]["requests"]), (30, 3))
            caught_up = self.canonical_session_scan(directory)
            self.assertEqual((caught_up["totals"]["inputTokens"], caught_up["totals"]["requests"]), (40, 4))

    def test_codex_session_scan_waits_for_partial_line_completion(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "partial.jsonl"
            metadata = json.dumps({"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "partial"}}).encode() + b"\n"
            token_line = json.dumps({"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 13, "output_tokens": 3})}}).encode()
            path.write_bytes(metadata + token_line[:len(token_line) // 2])

            self.assertEqual(self.canonical_session_scan(directory)["totals"]["requests"], 0)
            with path.open("ab") as stream:
                stream.write(token_line[len(token_line) // 2:] + b"\n")
            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["inputTokens"], 13)
            self.assertEqual(usage["totals"]["requests"], 1)

    def test_codex_session_scan_preserves_valid_final_line_without_newline(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "final.jsonl"
            path.write_text(json.dumps({"type": "session_meta", "payload": {"id": "final"}}) + "\n" + json.dumps({"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 11, "output_tokens": 2})}}), encoding="utf-8")

            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["inputTokens"], 11)
            self.assertEqual(usage["totals"]["requests"], 1)
            with path.open("a", encoding="utf-8") as stream:
                stream.write("\n" + json.dumps({"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 15, "output_tokens": 3})}}) + "\n")

            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["inputTokens"], 15)
            self.assertEqual(usage["totals"]["requests"], 2)

    def test_codex_session_scan_does_not_drop_token_events_with_metadata_keywords(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            (session_dir / "keyword.jsonl").write_text(json.dumps({"type": "session_meta", "payload": {"id": "keyword"}}) + "\n" + json.dumps({
                "timestamp": "2030-01-01T00:01:00Z", "type": "event_msg",
                "payload": {"type": "token_count", "note": "session_meta thread_settings_applied", "info": token_count_info({"input_tokens": 9, "output_tokens": 2})},
            }) + "\n", encoding="utf-8")

            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["inputTokens"], 9)
            self.assertEqual(usage["totals"]["requests"], 1)

    def test_codex_session_scan_rebuilds_truncated_and_replaced_files(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "changed.jsonl"
            rows = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "original", "padding": "x" * 500}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 100, "output_tokens": 10})}},
            ]
            path.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
            self.canonical_session_scan(directory)
            truncated = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "truncated"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 7, "output_tokens": 1})}},
            ]
            path.write_text("\n".join(json.dumps(row) for row in truncated) + "\n", encoding="utf-8")

            usage = self.canonical_session_scan(directory)
            sessions = {session["sessionId"]: session for session in usage["sessions"]}
            self.assertEqual(sessions["truncated"]["tokens"]["inputTokens"], 7)
            replacement = path.with_suffix(".replacement")
            replaced = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "replaced"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 19, "output_tokens": 4})}},
            ]
            replacement.write_text("\n".join(json.dumps(row) for row in replaced) + "\n", encoding="utf-8")
            os.replace(replacement, path)

            usage = self.canonical_session_scan(directory)
            sessions = {session["sessionId"]: session for session in usage["sessions"]}
            self.assertEqual(sessions["replaced"]["tokens"]["inputTokens"], 19)

    def test_codex_session_scan_retains_canonical_ledger_when_source_file_is_deleted(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "deleted.jsonl"
            path.write_text("\n".join(json.dumps(row) for row in [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "deleted"}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 8, "output_tokens": 2})}},
            ]) + "\n", encoding="utf-8")
            self.assertEqual(self.canonical_session_scan(directory)["filesScanned"], 1)

            path.unlink()
            usage = self.canonical_session_scan(directory)

            self.assertEqual(usage["totals"]["totalTokens"], 10)
            self.assertEqual([session["sessionId"] for session in usage["sessions"]], ["deleted"])

    def test_codex_incremental_aggregation_matches_clean_rebuild(self):
        with self.account_directory() as directory:
            session_dir = directory / "sessions" / "2030" / "01" / "01"
            session_dir.mkdir(parents=True)
            path = session_dir / "equivalent.jsonl"
            initial = [
                {"timestamp": "2030-01-01T00:00:00Z", "type": "session_meta", "payload": {"id": "child", "session_id": "parent"}},
                {"timestamp": "2030-01-01T00:00:01Z", "type": "turn_context", "payload": {"model": "gpt-5.5", "thread_settings": {"service_tier": "default"}}},
                {"timestamp": "2030-01-01T00:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 100, "output_tokens": 10})}},
                {"timestamp": "2030-01-01T00:01:01Z", "type": "event_msg", "payload": {"type": "thread_settings_applied"}},
            ]
            path.write_text("\n".join(json.dumps(row) for row in initial) + "\n", encoding="utf-8")
            self.canonical_session_scan(directory)
            appended = [
                {"timestamp": "2030-01-01T00:01:02Z", "type": "turn_context", "payload": {"model": "gpt-5.5", "thread_settings": {"service_tier": "fast"}}},
                {"timestamp": "2030-01-01T00:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": token_count_info({"input_tokens": 140, "output_tokens": 20})}},
            ]
            with path.open("a", encoding="utf-8") as stream:
                stream.write("\n".join(json.dumps(row) for row in appended) + "\n")
            incremental = self.canonical_session_scan(directory)

            self.assertEqual(self.canonical_session_scan(directory, "clean.sqlite3"), incremental)

    def test_priority_service_tier_is_treated_as_fast(self):
        self.assertEqual(monitor_tokens.normalize_service_tier("priority"), "fast")

    def test_cache_write_tokens_are_excluded_from_fresh_input(self):
        totals = empty_token_totals()

        add_token_delta(totals, {"input": 100, "cachedInput": 20, "cacheWriteInput": 30, "output": 10})

        self.assertEqual(totals["inputTokens"], 100)
        self.assertEqual(totals["freshInputTokens"], 50)
        self.assertEqual(totals["cachedInputTokens"], 20)
        self.assertEqual(totals["cacheWriteInputTokens"], 30)
        self.assertEqual(totals["outputTokens"], 10)

    def test_pro_multiplier_aliases_map_to_pro_plan(self):
        for alias in ("10x", "10 x", "pro", "20x"):
            self.assertEqual(__import__("monitor_history").quota_plan({"plan_type": alias}), {"type": "pro", "multiplier": 10})


    def test_dashboard_status_payload_uses_only_current_in_memory_state(self):
        sample = {
            "checkedAt": "2030-01-01T00:01:00Z", "percentCheckedAt": "2030-01-01T00:00:00Z", "activeAccountSlotId": "account-a", "cost": {"totalCostUsd": 1.5},
            "windows": {"5h": {"usedPercent": 12, "resetAt": "2030-01-01T05:00:00Z"}, "7d": {"usedPercent": 34, "resetAt": "2030-01-08T00:00:00Z"}},
        }
        state = monitor_dashboard.UsageDashboardState.__new__(monitor_dashboard.UsageDashboardState)
        state.args = SimpleNamespace(history=Path("missing-history"), quota_history=Path("missing-quota"), token_session_history=Path("missing-tokens"), state=Path("missing-state"))
        state.lock = threading.Lock()
        state.accounts = SimpleNamespace(status=lambda: {"activeAccountId": "account-a", "awaitingLogin": False, "items": [{"id": "account-a", "label": "A"}]}, attribution_timeline=lambda: [])
        state.cloud = SimpleNamespace(usage_account_id=lambda slot: slot, config=lambda: {"control": {}})
        state.usage_data = SimpleNamespace(index=SimpleNamespace(metrics={}))
        state.account_statuses = {}
        state.inactive_account_poll_errors = {}
        state.last_sample, state.last_error, state.runtime_state = sample, None, {}
        state.wake_event = threading.Event()
        state.session_refresh_event = threading.Event()

        payload = state.status_payload()

        self.assertEqual(payload["display"]["statusBarText"], "5h 12.0% · 7d 34.0%")
        self.assertEqual(payload["lastSample"]["cost"]["totalCostUsd"], 1.5)
        self.assertEqual(len(payload["revision"]), 20)


    def test_status_includes_all_account_usage_and_revises_when_inactive_usage_changes(self):
        state = monitor_dashboard.UsageDashboardState.__new__(monitor_dashboard.UsageDashboardState)
        state.args = SimpleNamespace()
        state.lock = threading.Lock()
        state.accounts = SimpleNamespace(status=lambda: {
            "activeAccountId": "a", "awaitingLogin": False,
            "items": [{"id": account_id, "label": account_id, "ready": True} for account_id in ("a", "b", "empty")],
        }, attribution_timeline=lambda: [])
        state.cloud = SimpleNamespace(usage_account_id=lambda slot: slot, config=lambda: {"control": {}})
        state.usage_data = SimpleNamespace(index=SimpleNamespace(metrics={}))
        state.inactive_account_poll_errors = {}
        state.last_sample, state.last_error, state.runtime_state = None, None, {}
        state.account_statuses = {
            account_id: {"checkedAt": "2030-01-01T00:00:00Z", "windows": {"5h": {"usedPercent": percent, "resetAt": 1893456000}}, "access_token": "secret"}
            for account_id, percent in (("a", 10), ("b", 70))
        }
        payload = state.status_payload()
        self.assertEqual(set(payload["accountStatuses"]), {"a", "b", "empty"})
        self.assertEqual(payload["accountStatuses"]["a"]["lastSample"], payload["lastSample"])
        self.assertEqual(payload["accountStatuses"]["b"]["lastSample"]["windows"]["5h"], {"usedPercent": 70, "resetAt": 1893456000, "plan": "plus"})
        self.assertIn("70.0%", payload["accountStatuses"]["b"]["display"]["statusBarText"])
        self.assertIsNone(payload["accountStatuses"]["empty"]["lastSample"])
        self.assertNotIn("secret", json.dumps(payload))
        state.account_statuses["b"]["windows"]["5h"]["usedPercent"] = 80
        self.assertNotEqual(state.status_payload()["revision"], payload["revision"])

    def test_dashboard_uses_text_nodes_instead_of_html_injection_sinks(self):
        html = dashboard_html()

        self.assertNotIn("innerHTML", html)
        self.assertNotIn("outerHTML", html)
        self.assertNotIn("insertAdjacentHTML", html)

    def test_dashboard_instance_lock_rejects_only_a_live_instance(self):
        first = monitor_dashboard.DashboardInstanceLock()
        second = monitor_dashboard.DashboardInstanceLock()
        self.assertTrue(first.acquire())
        try:
            self.assertFalse(second.acquire())
        finally:
            first.release()
        self.assertTrue(second.acquire())
        second.release()

    def test_dashboard_server_reports_an_existing_instance_before_binding(self):
        lock = mock.Mock()
        lock.acquire.return_value = False
        with self.account_directory() as directory, mock.patch.object(monitor_dashboard, "DashboardInstanceLock", return_value=lock), mock.patch.object(monitor_dashboard, "DashboardHTTPServer") as server, mock.patch.object(monitor_dashboard, "UsageDashboardState") as state_class, mock.patch("sys.stderr", new_callable=StringIO) as stderr:
            self.assertEqual(monitor_dashboard.serve_dashboard(SimpleNamespace(data_home=directory), None), 1)

        server.assert_not_called()
        state_class.assert_not_called()
        self.assertIn("another monitor instance is already running", stderr.getvalue())

    def test_dashboard_server_reports_occupied_port_before_initializing_state(self):
        with self.account_directory() as directory, mock.patch.object(monitor_dashboard, "DashboardHTTPServer", side_effect=OSError(10048, "address already in use")), mock.patch.object(monitor_dashboard, "UsageDashboardState") as state_class, mock.patch("sys.stderr", new_callable=StringIO) as stderr:
            self.assertEqual(monitor_dashboard.serve_dashboard(SimpleNamespace(data_home=directory), None), 1)

        state_class.assert_not_called()
        self.assertIn("0.0.0.0:8765 is unavailable", stderr.getvalue())

    def test_dashboard_server_binds_configured_all_interfaces_ip(self):
        with self.account_directory() as directory:
            (directory / "config.json").write_text(json.dumps({"server": {"host": "0.0.0.0"}}), encoding="utf-8")
            with mock.patch.object(monitor_dashboard, "DashboardHTTPServer", side_effect=OSError("stop")) as server, mock.patch("sys.stderr", new_callable=StringIO):
                self.assertEqual(monitor_dashboard.serve_dashboard(SimpleNamespace(data_home=directory), None), 1)

        server.assert_called_once_with(("0.0.0.0", 8765), mock.ANY)

    def test_dashboard_server_config_keeps_fixed_port_and_validates_ip(self):
        with self.account_directory() as directory:
            config_path = directory / "config.json"
            self.assertEqual(load_server_config(config_path), {"host": "0.0.0.0"})
            config_path.write_text(json.dumps({"server": {"host": "0.0.0.0"}}), encoding="utf-8")
            self.assertEqual(load_server_config(config_path), {"host": "0.0.0.0"})
            config_path.write_text(json.dumps({"server": {"host": "localhost"}}), encoding="utf-8")
            with self.assertRaisesRegex(CloudError, "127.0.0.1 or 0.0.0.0"):
                load_server_config(config_path)

    def test_cloud_manager_saves_only_dashboard_bind_ip(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)

            self.assertEqual(cloud.update_server_config("0.0.0.0"), {"host": "0.0.0.0", "restartRequired": True})
            self.assertEqual(json.loads(cloud.config_path.read_text(encoding="utf-8"))["server"], {"host": "0.0.0.0"})

    def test_dashboard_display_formats_usage_and_remaining_time_for_extension(self):
        now = datetime.fromisoformat("2030-01-01T00:00:00+00:00").timestamp()
        display = dashboard_display({
            "checkedAt": "2030-01-01T00:00:00Z",
            "windows": {
                "5h": {"usedPercent": 42.25, "resetAt": "2030-01-01T01:00:00Z"},
                "7d": {"usedPercent": 61, "resetAt": "2030-01-02T00:00:00Z"},
            },
        }, now)

        self.assertEqual(display["statusBarText"], "5h 42.2% · 7d 61.0%")
        self.assertEqual(display["windows"]["5h"]["timeText"], "80.0%")
        self.assertTrue(display["windows"]["5h"]["resetText"].endswith("(1h 0m remaining)"))
        self.assertIn("5h: 42.2% used", display["tooltip"])
        self.assertEqual(display["lastUpdateText"], "0s ago")
        self.assertIn("Last update 0s ago", display["tooltip"])

    def test_dashboard_display_uses_last_accepted_percent_timestamp(self):
        now = datetime.fromisoformat("2030-01-01T00:01:07+00:00").timestamp()
        display = dashboard_display({"checkedAt": "2030-01-01T00:01:05Z", "percentCheckedAt": "2030-01-01T00:00:00Z"}, now)

        self.assertEqual(display["percentCheckedAt"], "2030-01-01T00:00:00Z")
        self.assertEqual(display["lastUpdateText"], "67s ago")
        self.assertIn("Last update 67s ago", display["tooltip"])








    def test_quota_history_sample_does_not_require_cost_or_trusted_delta_baseline(self):
        sample = {"checkedAt": "2030-01-01T00:00:00Z", "accountSlotId": "account-a", "accountLabel": "Account A", "windows": {"5h": {"usedPercent": 42}, "7d": {"usedPercent": 61}}}

        row = monitor_history.quota_history_rows_from_sample(sample)[0]

        self.assertEqual(row["windows"]["5h"]["usedPercent"], 42.0)
        self.assertEqual(row["windows"]["5h"]["plan"], "plus")
        self.assertNotIn("cost", row)

    def test_dashboard_groups_duplicate_profiles_by_usage_identity_and_last_used_label(self):
        status = {
            "activeAccountId": "profile-bbbbb2",
            "items": [
                {"id": "profile-aaaaa1", "label": "Primary", "ready": True},
                {"id": "profile-bbbbb2", "label": "Secondary", "ready": True},
            ],
        }
        projected = monitor_dashboard.dashboard_account_status(status, lambda _account_id: "usage-shared", [
            {"accountSlotId": "profile-aaaaa1"}, {"accountSlotId": "profile-bbbbb2"},
        ], ["profile-bbbbb2", "profile-aaaaa1"])

        self.assertEqual(projected["usageGroups"], [{"id": "usage-shared", "label": "Secondary", "profileCount": 2, "isApiAccount": False}])
        self.assertEqual({account["usageAccountId"] for account in projected["items"]}, {"usage-shared"})

        collided = monitor_dashboard.dashboard_account_status({**status, "items": [{**account, "label": "Shared"} for account in status["items"]]}, lambda _account_id: "usage-shared")
        self.assertEqual([account["displayLabel"] for account in collided["items"]], ["Shared · aaaaa1", "Shared · bbbbb2"])
        remote = monitor_dashboard.dashboard_remote_accounts([
            {"accountKey": "aaaaaa111111", "label": "Shared"}, {"accountKey": "bbbbbb222222", "label": "shared"},
        ])
        self.assertEqual([account["displayLabel"] for account in remote], ["Shared · aaaaaa", "shared · bbbbbb"])
        self.assertTrue(all(account["canBind"] for account in remote))

    def test_management_account_actions_follow_api_identity_and_not_binding_state(self):
        accounts = SimpleNamespace(
            status=lambda: {"activeAccountId": "local-api", "items": [{"id": "local-api", "label": "Local API", "ready": True, "active": True, "accountType": "api", "isApiAccount": True, "cloudState": "shared", "accountKey": "legacy-local"}]},
            api_identity_ids=lambda: {"local-api": "same-api"}, cloud_account_keys=lambda: {"legacy-local"}, config_editor_payload=lambda: {}, attribution_timeline=lambda: [],
        )
        cloud = SimpleNamespace(
            usage_account_id=lambda account_id: account_id, config=lambda: {"server": {"host": "127.0.0.1"}}, editable_config=lambda: {}, redacted_status=lambda: {"webdav": {"enabled": True}},
            cached_remote_accounts=lambda: [
                {"accountKey": "remote-api", "label": "Remote API", "accountType": "api", "_apiIdentityId": "same-api", "bindingState": "released"},
                {"accountKey": "remote-other", "label": "Other API", "accountType": "api", "_apiIdentityId": "other-api"},
                {"accountKey": "legacy-local", "label": "Normal", "accountType": "account", "bindingState": "bound-local"},
            ],
        )
        state = SimpleNamespace(
            accounts=accounts, cloud=cloud, skills=SimpleNamespace(inventory=lambda _refresh: ({"items": []}, [])),
            device_auth=SimpleNamespace(status=lambda: None), sync_device_auth=lambda _accounts=None: None,
        )

        payload = monitor_dashboard.management_payload(state)

        self.assertFalse(payload["accounts"]["items"][0]["canShare"])
        self.assertEqual([account["canLink"] for account in payload["remoteAccounts"][:2]], [False, True])
        self.assertFalse(payload["remoteAccounts"][2]["canBind"])
        serialized = json.dumps(payload)
        self.assertNotIn("cloudState", serialized)
        self.assertNotIn("bindingState", serialized)
        self.assertNotIn("same-api", serialized)


    def test_switching_duplicate_profiles_reuses_the_newest_shared_quota_status(self):
        accounts = monitor_dashboard.dashboard_account_status({
            "activeAccountId": "profile-a",
            "items": [{"id": "profile-a", "label": "A", "ready": True}, {"id": "profile-b", "label": "B", "ready": True}],
        }, lambda _account_id: "usage-shared")
        state = SimpleNamespace(last_sample=None, runtime_state={}, account_statuses={
            "profile-a": {"checkedAt": "2030-01-01T00:00:00Z", "windows": {"5h": {"usedPercent": 10}}},
            "profile-b": {"checkedAt": "2030-01-01T00:01:00Z", "windows": {"5h": {"usedPercent": 20}}},
        })

        status = monitor_dashboard.UsageDashboardState._active_account_status_locked(state, accounts)

        self.assertEqual(status["windows"]["5h"]["usedPercent"], 20)
        self.assertEqual((status["activeAccountSlotId"], status["accountSlotId"], status["accountLabel"]), ("profile-a", "profile-a", "A"))

    def test_management_payload_exposes_only_non_sensitive_status_fields(self):
        state = SimpleNamespace(
            skills=SimpleNamespace(inventory=lambda _refresh: ({"version": 1, "privatePath": "C:/private", "items": [{"name": "alpha", "errors": {}}]}, [])),
            cloud=SimpleNamespace(usage_account_id=lambda slot: slot, config=lambda: {"server": {"host": "127.0.0.1"}}, editable_config=lambda: {"server": {"host": "127.0.0.1"}, "webdav": {"enabled": True, "baseUrl": "https://private.example.test", "username": "private-user", "remoteRoot": "private-root"}, "secretsConfigured": {"password": True, "encryptionPassphrase": True, "controlPassword": True}}, redacted_status=lambda: {"configPath": "C:/private/config.json", "webdav": {"enabled": True, "baseUrl": "https://private.example.test", "username": "private-user"}, "secretsConfigured": {"password": True}, "autoSync": {}}, cached_remote_accounts=lambda: [{"accountKey": "opaque-key", "accountId": "acct-secret", "email": "private@example.test", "label": "Cloud A", "revisionId": "revision-secret"}]),
            accounts=SimpleNamespace(status=lambda: {"activeAccountId": "local-a", "awaitingLogin": False, "items": [{"id": "local-a", "label": "Account A", "email": "private@example.test", "ready": True, "active": True, "accountKey": "opaque-key"}]}, attribution_timeline=lambda: [], api_identity_ids=lambda: {}, config_editor_payload=lambda: {}, cloud_account_keys=lambda: {"opaque-key"}),
            device_auth=SimpleNamespace(status=lambda: None), sync_device_auth=lambda _accounts=None: None,
            projection_errors=[],
        )

        serialized = json.dumps(monitor_dashboard.management_payload(state))

        for expected in ("Account A", "Cloud A", "alpha", "opaque-key"):
            self.assertIn(expected, serialized)
        for expected in ("https://private.example.test", "private-user", "private-root"):
            self.assertIn(expected, serialized)
        for sensitive in ("private@example.test", "acct-secret", "revision-secret", "C:/private", "passwordHash", "cookieSecret"):
            self.assertNotIn(sensitive, serialized)

    def test_client_disconnect_detection_matches_browser_abort_errors(self):
        self.assertTrue(is_client_disconnect(ConnectionAbortedError(10053, "connection aborted")))
        self.assertTrue(is_client_disconnect(ConnectionResetError(10054, "connection reset")))
        self.assertTrue(is_client_disconnect(BrokenPipeError(32, "broken pipe")))
        self.assertFalse(is_client_disconnect(RuntimeError("server bug")))

    def test_dashboard_server_suppresses_client_disconnect_tracebacks(self):
        server = DashboardHTTPServer.__new__(DashboardHTTPServer)
        with mock.patch.object(http.server.ThreadingHTTPServer, "handle_error") as default_handler:
            try:
                raise ConnectionAbortedError(10053, "connection aborted")
            except ConnectionAbortedError:
                server.handle_error(None, ("127.0.0.1", 12345))
        default_handler.assert_not_called()

    def test_dashboard_server_reports_unexpected_exceptions(self):
        server = DashboardHTTPServer.__new__(DashboardHTTPServer)
        with mock.patch.object(http.server.ThreadingHTTPServer, "handle_error") as default_handler:
            try:
                raise RuntimeError("server bug")
            except RuntimeError:
                server.handle_error(None, ("127.0.0.1", 12345))
        default_handler.assert_called_once_with(None, ("127.0.0.1", 12345))


    def test_skill_management_installs_real_directory_and_backs_up(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            source = directory / "codex" / "skills" / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("demo", encoding="utf-8")
            with mock.patch("monitor_skills.os.symlink", side_effect=AssertionError("symlink creation")):
                manager.manage(["demo"])
            installed = manager.skills_root / "demo"
            backup = manager.backup_root / "demo" / "SKILL.md"
            self.assertFalse(source.exists())
            self.assertFalse(installed.is_symlink())
            self.assertEqual(backup.read_text(encoding="utf-8"), "demo")
            (installed / "SKILL.md").write_text("new contents", encoding="utf-8")
            manager.refresh_backups()
            self.assertEqual(backup.read_text(encoding="utf-8"), "new contents")
            self.assertEqual(manager.skill_snapshots(), {})
            manager.set_shared("demo", True)
            self.complete_shared_unmanage(manager, "demo")
            manager.reconcile()
            self.assertTrue(installed.is_dir())
            self.assertTrue(backup.is_file())
            self.assertEqual(manager.status()["items"], [])
            self.assertIn("demo", manager.state["deletions"])

    def test_skill_failed_install_keeps_the_original_and_can_retry(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            source = manager.paths["codex"] / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("demo", encoding="utf-8")
            with mock.patch("monitor_skills._copy_verified", side_effect=OSError("copy failed")), self.assertRaises(OSError):
                manager.manage(["demo"])
            self.assertTrue(source.is_dir())
            self.assertFalse((manager.skills_root / "demo").exists())
            manager.manage(["demo"])
            self.assertFalse(source.exists())

    def test_skill_commit_failure_rolls_back_moved_original(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            source = manager.paths["codex"] / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("demo", encoding="utf-8")
            write_json = monitor_skills.atomic_write_json

            def fail_on_state(path, payload):
                if path == manager.state_path:
                    raise OSError("state write failed")
                write_json(path, payload)

            with mock.patch("monitor_skills.atomic_write_json", side_effect=fail_on_state), self.assertRaises(OSError):
                manager.manage(["demo"])
            self.assertTrue(source.is_dir())
            self.assertFalse((manager.skills_root / "demo").exists())
            self.assertFalse((manager.backup_root / "demo").exists())
            manager.manage(["demo"])
            self.assertFalse(source.exists())

    def test_skill_fetch_and_restore_preserve_unmanaged_installed_conflict(self):
        with self.account_directory() as directory:
            local = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            local_skill = local.skills_root / "demo"
            remote_skill = self.managed_skill_path(remote, "demo")
            for path, content in ((local_skill, "local"), (remote_skill, "remote")):
                path.mkdir()
                (path / "SKILL.md").write_text(content, encoding="utf-8")
            for operation in (local.merge, local.restore):
                with self.assertRaisesRegex(SkillError, "conflicts with a local folder"):
                    operation(remote.snapshot())
            self.assertEqual((local_skill / "SKILL.md").read_text(encoding="utf-8"), "local")
            self.assertEqual(local.skill_snapshots(), {})
            self.assertEqual(local.scan()[0]["sources"], ["agents"])

    def test_skill_names_reject_shell_metacharacters_and_windows_aliases(self):
        for name in ("demo", "demo.skill-2", "A_1"):
            self.assertEqual(_safe_name(name), name)
        for name in ("evil&whoami", "evil|whoami", "../demo", ".hidden", " demo", "demo ", "demo.", "CON", "nul.txt", "COM1", "LPT9.log", "a" * 129):
            with self.subTest(name=name), self.assertRaises(SkillError):
                _safe_name(name)

    def test_skill_snapshot_rejects_nonportable_skill_name(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            buffer = BytesIO()
            manifest = {"version": 1, "skills": {"evil&whoami": [{"path": "SKILL.md", "size": 4, "sha256": hashlib.sha256(b"demo").hexdigest()}]}, "deletions": {}, "clearedDeletions": {}}
            with zipfile.ZipFile(buffer, "w") as archive:
                archive.writestr("manifest.json", json.dumps(manifest))
                archive.writestr("skills/evil&whoami/SKILL.md", b"demo")

            with self.assertRaises(SkillError):
                manager.inspect_snapshot(buffer.getvalue())

    def test_skill_snapshot_rejects_paths_that_collide_or_fail_on_windows(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            for paths in (("SKILL.md", "Docs/Readme.md", "docs/README.md"), ("SKILL.md", "nested/CON.txt"), ("SKILL.md", "trailing. ")):
                with self.subTest(paths=paths):
                    buffer = BytesIO()
                    manifest = {"version": 1, "skills": {"demo": [{"path": path, "size": 1, "sha256": hashlib.sha256(b"x").hexdigest()} for path in paths]}, "deletions": {}, "clearedDeletions": {}}
                    with zipfile.ZipFile(buffer, "w") as archive:
                        archive.writestr("manifest.json", json.dumps(manifest))
                        for path in paths:
                            archive.writestr(f"skills/demo/{path}", b"x")
                    with self.assertRaisesRegex(SkillError, "portable|collide"):
                        manager.inspect_snapshot(buffer.getvalue())

    def test_skill_snapshot_rejects_case_colliding_skill_names(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            buffer = BytesIO()
            row = [{"path": "SKILL.md", "size": 1, "sha256": hashlib.sha256(b"x").hexdigest()}]
            manifest = {"version": 1, "skills": {"Alpha": row, "alpha": row}, "deletions": {}, "clearedDeletions": {}}
            with zipfile.ZipFile(buffer, "w") as archive:
                archive.writestr("manifest.json", json.dumps(manifest))
                archive.writestr("skills/Alpha/SKILL.md", b"x")
                archive.writestr("skills/alpha/SKILL.md", b"x")

            with self.assertRaisesRegex(SkillError, "collide"):
                manager.inspect_snapshot(buffer.getvalue())

    def test_skill_management_preserves_different_same_name_originals(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            for app in ("codex", "gemini"):
                target = manager.paths[app] / "demo"
                target.mkdir(parents=True)
                (target / "SKILL.md").write_text(app, encoding="utf-8")
            with self.assertRaisesRegex(SkillError, "copies differ"):
                manager.manage(["demo"])
            self.assertTrue(all((manager.paths[app] / "demo" / "SKILL.md").is_file() for app in ("codex", "gemini")))
            self.assertFalse((manager.skills_root / "demo").exists())

    def test_skill_upgrade_only_removes_verified_legacy_copy(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            backup = manager.backup_root / "demo"
            backup.mkdir()
            (backup / "SKILL.md").write_text("original", encoding="utf-8")
            old = manager.paths["codex"] / "demo"
            old.mkdir(parents=True)
            (old / "SKILL.md").write_text("different", encoding="utf-8")
            (old / ".codex-switch-managed-copy.json").write_text('{"token":"legacy"}', encoding="utf-8")
            manager.state["skills"]["demo"] = {"shared": True, "codex": True, "codexCopyToken": "legacy"}
            self.assertTrue(manager.reconcile())
            self.assertTrue(old.is_dir())
            (old / "SKILL.md").write_text("original", encoding="utf-8")
            self.assertEqual(manager.reconcile(), [])
            self.assertFalse(old.exists())
            self.assertTrue(backup.is_dir())
            self.assertTrue((manager.skills_root / "demo").is_dir())
            self.assertTrue(manager.status()["items"][0]["shared"])

    def test_skill_unmanage_records_deletion_tombstone_in_snapshot(self):
        with self.account_directory() as directory:
            codex_home, private = directory / "codex", directory / "private"
            source = codex_home / "skills" / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("demo", encoding="utf-8")
            manager = self.skill_manager(codex_home, private, directory / "gemini")
            manager.manage(["demo"])

            manager.set_shared("demo", True)
            self.complete_shared_unmanage(manager, "demo")

            manifest, _ = manager.inspect_snapshot(manager.snapshot())
            self.assertNotIn("demo", manifest["skills"])
            self.assertEqual(len(manifest["deletions"]["demo"]), 1)
            self.assertEqual(manifest["deletions"]["demo"][0]["id"], manager.state["deletions"]["demo"][0]["id"])

    def test_skill_fetch_tombstone_removes_stale_install_and_keeps_backup(self):
        with self.account_directory() as directory:
            codex_home, private = directory / "codex", directory / "private"
            stale = self.skill_manager(codex_home, private, directory / "gemini")
            managed = private / "skills" / "demo"
            managed.mkdir(parents=True)
            (managed / "SKILL.md").write_text("stale", encoding="utf-8")
            stale.reconcile()
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            remote_skill = self.managed_skill_path(remote, "demo")
            remote_skill.mkdir(parents=True)
            (remote_skill / "SKILL.md").write_text("remote", encoding="utf-8")
            self.complete_shared_unmanage(remote, "demo")

            result = stale.merge(remote.snapshot())

            self.assertEqual(result["deleted"], ["demo"])
            self.assertTrue(managed.exists())
            self.assertFalse((codex_home / "skills" / "demo").exists())
            self.assertNotIn("demo", stale.state["skills"])
            self.assertEqual(stale.state["deletions"], remote.state["deletions"])

    def test_local_tombstone_suppresses_stale_remote_fetch_after_unmanage(self):
        with self.account_directory() as directory:
            local = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            local_skill = self.managed_skill_path(local, "demo")
            local_skill.mkdir(parents=True)
            (local_skill / "SKILL.md").write_text("local", encoding="utf-8")
            self.complete_shared_unmanage(local, "demo")
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            remote_skill = self.managed_skill_path(remote, "demo")
            remote_skill.mkdir(parents=True)
            (remote_skill / "SKILL.md").write_text("stale remote", encoding="utf-8")

            result = local.merge(remote.snapshot())

            self.assertEqual(result["added"], [])
            self.assertTrue((local.skills_root / "demo").exists())
            self.assertNotIn("demo", local.state["skills"])

    def test_skill_push_tombstone_suppresses_stale_local_copy(self):
        with self.account_directory() as directory:
            stale = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            stale_skill = self.managed_skill_path(stale, "demo")
            stale_skill.mkdir(parents=True)
            (stale_skill / "SKILL.md").write_text("stale", encoding="utf-8")
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            remote_skill = self.managed_skill_path(remote, "demo")
            remote_skill.mkdir(parents=True)
            (remote_skill / "SKILL.md").write_text("remote", encoding="utf-8")
            self.complete_shared_unmanage(remote, "demo")

            merged, added, updated, deleted = stale.snapshot_merged_with_remote(remote.snapshot(), stale.snapshot())

            manifest, _ = stale.inspect_snapshot(merged)
            self.assertNotIn("demo", manifest["skills"])
            self.assertEqual((added, updated, deleted), ([], [], []))
            self.assertEqual(manifest["deletions"], remote.state["deletions"])

    def test_shared_unmanage_requires_verified_webdav_delete_and_reuses_intent(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            installed = skills.skills_root / "demo"
            installed.mkdir()
            (installed / "SKILL.md").write_text("demo", encoding="utf-8")
            skills.manage(["demo"])
            skills.set_shared("demo", True)
            backup = skills.backup_root / "demo"
            cloud = CloudManager(directory / "private", skills, None)
            self.addCleanup(cloud.operation_queue.close)
            self.assertIsNone(skills.unmanage_local("demo"))
            with self.assertRaisesRegex(CloudError, "WebDAV is disabled"):
                cloud.unmanage_skill("demo")
            self.assertTrue(skills.status()["items"][0]["shared"])
            cloud._config["webdav"]["enabled"] = True

            package = skills.skill_snapshots()["demo"]
            digest = skills.skill_package_hash(package)
            pointer = "skills/current.enc"
            stored = {pointer: json.dumps({"version": 2, "packages": {"demo": {"packageId": digest, "contentSha256": digest}}}).encode(),
                      f"skills/packages/{digest}.enc": package}

            def put(path, body, **_kwargs):
                stored[path] = body
                if path == pointer and lose_response:
                    raise CloudError("Lost response after PUT")
                return '"etag"'

            lose_response = True
            client = SimpleNamespace(ensure_directories=mock.Mock(), list=lambda _path: [], put=mock.Mock(side_effect=put),
                                     get=mock.Mock(side_effect=lambda path: (stored[path], '"etag"')))
            box = SimpleNamespace(encrypt=lambda _purpose, body: body, decrypt=lambda _purpose, body: body)
            with mock.patch.object(cloud, "_connection", return_value=(client, box)):
                with self.assertRaisesRegex(CloudError, "Lost response"):
                    cloud.unmanage_skill("demo")
                entry = json.loads(stored[pointer])["packages"]["demo"]
                tombstone = stored[f"skills/packages/{entry['packageId']}.enc"]
                verified_rows = skills.inspect_snapshot(tombstone)[0]["deletions"]["demo"]
                self.assertEqual(verified_rows[0]["id"], skills.state["skills"]["demo"]["pendingUnmanage"]["id"])
                self.assertEqual(skills.skill_snapshots(), {})
                skills.merge(tombstone)
                skills.restore(tombstone)
                self.assertTrue(skills.status()["items"][0]["shared"])
                self.assertEqual(skills.scan(), [])
                lose_response = False
                result = cloud.unmanage_skill("demo")
            self.assertEqual(result["cloud"]["deleted"], ["demo"])
            self.assertEqual(skills.state["deletions"]["demo"], verified_rows)
            status, scan = skills.inventory()
            self.assertEqual(status["items"], [])
            self.assertEqual([(item["name"], item["sources"]) for item in scan], [("demo", ["agents"])])
            self.assertTrue((installed / "SKILL.md").is_file())
            self.assertTrue((backup / "SKILL.md").is_file())
            self.assertEqual(sum(call.args[0] == pointer for call in client.put.call_args_list), 1)

    def test_skill_inventory_is_current_after_partial_manage_and_local_unmanage(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            source = skills.paths["codex"] / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("demo", encoding="utf-8")
            self.assertEqual([item["name"] for item in skills.inventory()[1]], ["demo"])
            with self.assertRaisesRegex(SkillError, "not found"):
                skills.manage(["demo", "missing"])
            status, scan = skills.inventory()
            self.assertEqual([item["name"] for item in status["items"]], ["demo"])
            self.assertEqual(scan, [])
            self.assertTrue(skills.unmanage_local("demo")["unmanaged"])
            status, scan = skills.inventory()
            self.assertEqual(status["items"], [])
            self.assertEqual([item["name"] for item in scan], ["demo"])
            self.assertEqual(skills.state["deletions"], {})

    def test_skill_share_state_is_saved_and_queued_while_webdav_is_disabled(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            managed = self.managed_skill_path(skills, "demo")
            managed.mkdir(parents=True)
            (managed / "SKILL.md").write_text("demo", encoding="utf-8")
            skills.reconcile()
            skills.set_shared("demo", False)
            cloud = CloudManager(directory / "private", skills, None)

            result = cloud.set_skill_shared("demo", True)

            self.assertTrue(result["shared"])
            self.assertTrue(result["cloud"]["pending"])
            self.assertIn("demo", cloud._pending_skill_pushes)
            self.assertTrue(skills.state["skills"]["demo"]["shared"])

    def test_explicit_share_clears_known_tombstone_and_allows_readding_skill(self):
        with self.account_directory() as directory:
            codex_home, private = directory / "codex", directory / "private"
            manager = self.skill_manager(codex_home, private, directory / "gemini")
            manager.state["deletions"]["demo"] = [{"id": "deleted-revision", "deletedAt": "2026-01-01T00:00:00Z"}]
            source = codex_home / "skills" / "demo"
            source.mkdir(parents=True)
            (source / "SKILL.md").write_text("intentional re-add", encoding="utf-8")

            manager.manage(["demo"])
            manager.set_shared("demo", True)

            manifest, _ = manager.inspect_snapshot(manager.snapshot())
            self.assertEqual(manifest["clearedDeletions"]["demo"], ["deleted-revision"])
            merged, _, _, deleted = manager.snapshot_merged_with_remote(manager._build_snapshot({}, {}, manager.state["deletions"], {}), manager.snapshot())
            self.assertIn("demo", manager.inspect_snapshot(merged)[0]["skills"])
            self.assertEqual(deleted, [])

    def test_unshare_keeps_local_managed_skill_and_tombstone_removes_shared_peer(self):
        with self.account_directory() as directory:
            origin = self.skill_manager(directory / "origin-codex", directory / "origin-private", directory / "origin-gemini")
            peer = self.skill_manager(directory / "peer-codex", directory / "peer-private", directory / "peer-gemini")
            for manager in (origin, peer):
                skill = self.managed_skill_path(manager, "demo")
                skill.mkdir(parents=True)
                (skill / "SKILL.md").write_text("demo", encoding="utf-8")
                manager.reconcile()

            origin.set_shared("demo", False)
            tombstone = origin.skill_snapshots({"demo"})["demo"]
            result = peer.merge(tombstone)

            self.assertTrue((origin.skills_root / "demo" / "SKILL.md").is_file())
            self.assertFalse(origin.status()["items"][0]["shared"])
            self.assertNotIn("demo", origin.inspect_snapshot(tombstone)[0]["skills"])
            self.assertEqual(result["deleted"], ["demo"])
            self.assertFalse((peer.skills_root / "demo").exists())
            self.assertFalse((directory / "peer-codex" / "skills" / "demo").exists())

    def test_restore_preserves_local_only_managed_skill(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            local = self.managed_skill_path(manager, "local")
            local.mkdir(parents=True)
            (local / "SKILL.md").write_text("local", encoding="utf-8")
            manager.reconcile()
            manager.set_shared("local", False)
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            shared = self.managed_skill_path(remote, "shared")
            shared.mkdir(parents=True)
            (shared / "SKILL.md").write_text("shared", encoding="utf-8")

            result = manager.restore(remote.snapshot())

            self.assertEqual((manager.skills_root / "local" / "SKILL.md").read_text(encoding="utf-8"), "local")
            self.assertFalse(manager.state["skills"]["local"]["shared"])
            self.assertTrue(manager.state["skills"]["shared"]["shared"])
            self.assertEqual(set(result["restored"]), {"shared"})

    def test_skill_merge_applies_remote_then_managed_then_local_precedence(self):
        with self.account_directory() as directory:
            codex_home, private = directory / "codex", directory / "private"
            manager = self.skill_manager(codex_home, private, directory / "gemini")
            for name, content in (("updated", "managed-old"), ("managed-only", "keep")):
                target = private / "skills" / name
                target.mkdir(parents=True)
                (target / "SKILL.md").write_text(content, encoding="utf-8")
            local = codex_home / "skills" / "updated"
            local.mkdir(parents=True)
            (local / "SKILL.md").write_text("local", encoding="utf-8")
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            for name, content in (("updated", "webdav"), ("new", "new-webdav")):
                target = self.managed_skill_path(remote, name)
                target.mkdir(parents=True)
                (target / "SKILL.md").write_text(content, encoding="utf-8")

            manager.reconcile()
            result = manager.merge(remote.snapshot())

            self.assertEqual(result["added"], ["new"])
            self.assertEqual(result["updated"], ["updated"])
            self.assertEqual((private / "skills" / "updated" / "SKILL.md").read_text(encoding="utf-8"), "webdav")
            self.assertEqual((private / "skills" / "managed-only" / "SKILL.md").read_text(encoding="utf-8"), "keep")
            self.assertFalse((codex_home / "skills" / "new").exists())
            self.assertNotEqual(local.resolve(), (private / "skills" / "updated").resolve())
            self.assertEqual((local / "SKILL.md").read_text(encoding="utf-8"), "local")

    def test_skill_snapshot_rejects_traversal_and_preserves_assignments_outside_payload(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            buffer = BytesIO()
            manifest = {"version": 1, "skills": {"demo": [{"path": "../escape", "size": 1, "sha256": "x"}]}}
            with zipfile.ZipFile(buffer, "w") as archive:
                archive.writestr("manifest.json", json.dumps(manifest))
                archive.writestr("skills/demo/../escape", b"x")
            with self.assertRaises(SkillError):
                manager.inspect_snapshot(buffer.getvalue())
            self.assertNotIn(b"assignments", manager.snapshot())

    def test_skill_content_hash_detects_new_managed_skill(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            initial_hash = manager.content_hashes()
            skill = self.managed_skill_path(manager, "added")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("added", encoding="utf-8")

            self.assertNotEqual(manager.content_hashes(), initial_hash)

    def test_skill_direct_hashes_match_packages_without_building_zips(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            skill = self.managed_skill_path(manager, "demo")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("demo", encoding="utf-8")
            manager.status()
            manager.state["skills"]["demo"]["clearedDeletions"] = ["old-delete"]
            manager.state["deletions"] = {
                "demo": [{"id": "old-delete", "deletedAt": "2026-01-01T00:00:00Z"}],
                "removed": [{"id": "removed-delete", "deletedAt": "2026-01-02T00:00:00Z"}],
            }

            with mock.patch.object(manager, "skill_snapshots", side_effect=AssertionError("ZIP path used for change detection")):
                direct = manager.content_hashes()
            packages = manager.skill_snapshots()

            self.assertEqual(direct, {name: manager.skill_package_hash(package) for name, package in packages.items()})

    def test_skill_manifest_cache_reads_only_changed_files(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            skill = self.managed_skill_path(manager, "demo")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("demo", encoding="utf-8")
            payload = skill / "payload.txt"
            payload.write_text("initial", encoding="utf-8")
            original = manager.content_hashes()
            original_read_bytes = Path.read_bytes
            reads = []

            def track_read(path):
                reads.append(path.resolve())
                return original_read_bytes(path)

            with mock.patch.object(Path, "read_bytes", new=track_read):
                self.assertEqual(manager.content_hashes(), original)
                self.assertEqual(reads, [])
                payload.write_text("modified-content", encoding="utf-8")
                changed = manager.content_hashes()

            self.assertNotEqual(changed, original)
            self.assertEqual(reads, [payload.resolve()])

    def test_skill_manifest_cache_performs_bounded_full_rehash(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            skill = self.managed_skill_path(manager, "demo")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("demo", encoding="utf-8")
            (skill / "payload.txt").write_text("payload", encoding="utf-8")
            with mock.patch("monitor_skills.time.monotonic", return_value=0):
                expected = manager.content_hashes()
            original_read_bytes = Path.read_bytes
            reads = []

            def track_read(path):
                reads.append(path.resolve())
                return original_read_bytes(path)

            with mock.patch.object(Path, "read_bytes", new=track_read), mock.patch("monitor_skills.time.monotonic", return_value=MANIFEST_FULL_REHASH_SECONDS - 1):
                self.assertEqual(manager.content_hashes(), expected)
            self.assertEqual(reads, [])
            with mock.patch.object(Path, "read_bytes", new=track_read), mock.patch("monitor_skills.time.monotonic", return_value=MANIFEST_FULL_REHASH_SECONDS):
                self.assertEqual(manager.content_hashes(), expected)
            self.assertEqual(set(reads), {(skill / "SKILL.md").resolve(), (skill / "payload.txt").resolve()})

    def test_skill_snapshot_rejects_tree_change_during_packaging(self):
        with self.account_directory() as directory:
            manager = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            skill = self.managed_skill_path(manager, "demo")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("demo", encoding="utf-8")
            manifest = manager._tree_manifest_cached(skill)
            original_read_bytes = Path.read_bytes
            changed = False

            def change_tree_after_read(path):
                nonlocal changed
                data = original_read_bytes(path)
                if not changed:
                    changed = True
                    (skill / "added.txt").write_text("added", encoding="utf-8")
                return data

            with mock.patch.object(Path, "read_bytes", new=change_tree_after_read), self.assertRaises(SkillError) as raised:
                manager._snapshot_files(skill, manifest)
            self.assertEqual(raised.exception.status, 409)

    def test_crypto_box_authenticates_purpose_passphrase_and_completion(self):
        correct_hash = passphrase_hash("correct horse", "https://dav.example/", "user")
        descriptor = CryptoBox.descriptor(correct_hash)
        box = CryptoBox(correct_hash, descriptor)
        payload = box.encrypt("skills", b"private content")

        self.assertEqual(box.decrypt("skills", payload), b"private content")
        with self.assertRaises(CloudError):
            CryptoBox(passphrase_hash("wrong", "https://dav.example/", "user"), descriptor)
        with self.assertRaises(CloudError):
            box.decrypt("accounts", payload)
        with self.assertRaises(CloudError):
            box.decrypt("skills", payload[:-1])

    def test_sensitive_request_headers_are_not_copied_to_redirects(self):
        class Response:
            status = 200
            headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            @staticmethod
            def read():
                return b"{}"

        class Opener:
            request = None

            def open(self, request, timeout=None):
                self.request = request
                return Response()

        opener = Opener()
        monitor_common.request_json(opener, "GET", "https://origin.example/usage", {"Authorization": "Bearer secret", "ChatGPT-Account-Id": "account-secret", "Accept": "application/json"})
        handler = monitor_common.SafeRedirectHandler()
        redirected = handler.redirect_request(opener.request, None, 302, "Found", {}, "https://origin.example/other")
        self.assertEqual({key.lower() for key in opener.request.unredirected_hdrs}, {"authorization", "chatgpt-account-id"})
        self.assertFalse({"authorization", "chatgpt-account-id"} & {key.lower() for key, _ in redirected.header_items()})
        with self.assertRaises(urllib.error.HTTPError) as raised:
            handler.redirect_request(opener.request, None, 302, "Found", {}, "https://other.example/usage")
        raised.exception.close()

        webdav = WebDavClient({"baseUrl": "https://dav.example/", "remoteRoot": "root", "username": "user", "password": "secret"})
        webdav.opener = Opener()
        webdav.request("GET", "item")
        redirected = handler.redirect_request(webdav.opener.request, None, 302, "Found", {}, "https://dav.example/other")
        self.assertIn("authorization", {key.lower() for key in webdav.opener.request.unredirected_hdrs})
        self.assertNotIn("authorization", {key.lower() for key, _ in redirected.header_items()})

    def test_sensitive_redirect_handler_rejects_https_downgrade(self):
        request = urllib.request.Request("https://origin.example/usage")

        with self.assertRaises(urllib.error.HTTPError) as raised:
            monitor_common.SafeRedirectHandler().redirect_request(request, None, 302, "Found", {}, "http://origin.example/usage")
        raised.exception.close()

    def test_webdav_requires_https_except_literal_loopback(self):
        with self.assertRaises(CloudError):
            WebDavClient({"baseUrl": "http://dav.example/", "username": "user", "password": "secret"})
        for url in ("http://localhost:8080/", "http://127.0.0.1:8080/", "http://[::1]:8080/"):
            with self.subTest(url=url):
                self.assertEqual(WebDavClient({"baseUrl": url, "username": "user", "password": "secret"}).base, url)

    def test_webdav_list_method_does_not_shadow_annotation_builtin(self):
        self.assertEqual(WebDavClient.list_details.__annotations__["return"], "list[dict]")

    def test_webdav_directory_creation_retries_temporary_failures(self):
        webdav = WebDavClient({"baseUrl": "https://dav.example/", "remoteRoot": "root", "username": "user", "password": "secret"})
        webdav.request = mock.Mock(side_effect=(CloudError("unavailable", 502, http_status=503, category="http"), CloudError("offline", 502, category="network"), (b"", None, 201)))
        with mock.patch("monitor_cloud.time.sleep") as sleep:
            webdav.ensure_directories("usage")
        self.assertEqual(webdav.request.call_count, 3)
        self.assertEqual(sleep.call_args_list, [mock.call(WEBDAV_MKCOL_RETRY_SECONDS), mock.call(WEBDAV_MKCOL_RETRY_SECONDS)])

    def test_webdav_directory_creation_does_not_retry_permanent_failures(self):
        webdav = WebDavClient({"baseUrl": "https://dav.example/", "remoteRoot": "root", "username": "user", "password": "secret"})
        webdav.request = mock.Mock(side_effect=CloudError("unauthorized", 502, http_status=401, category="http"))
        with mock.patch("monitor_cloud.time.sleep") as sleep, self.assertRaisesRegex(CloudError, "unauthorized"):
            webdav.ensure_directories("usage")
        webdav.request.assert_called_once_with("MKCOL", "usage", expected=(201, 405))
        sleep.assert_not_called()

    def test_cloud_crypto_initialization_requires_exact_http_404(self):
        manager = object.__new__(CloudManager)
        manager.config = mock.Mock(return_value={"webdav": {"enabled": True, "baseUrl": "https://dav.example/", "username": "user", "password": "secret", "encryptionPassphraseHash": passphrase_hash("passphrase", "https://dav.example/", "user")}})
        failures = (
            CloudError("network", 502, category="network"),
            CloudError("unauthorized", 502, http_status=401, category="http"),
            CloudError("server error", 502, http_status=500, category="http"),
            CloudError("protocol", 502, http_status=404, category="protocol"),
        )
        for failure in failures:
            client = SimpleNamespace(ensure_directories=mock.Mock(), get=mock.Mock(side_effect=failure), put=mock.Mock())
            with self.subTest(category=failure.category, http_status=failure.http_status), mock.patch.object(manager, "_contract_client", return_value=client), self.assertRaises(CloudError):
                manager._connection(True)
            client.put.assert_not_called()

    def test_cloud_crypto_initialization_verifies_readback_without_capability_probe(self):
        manager = object.__new__(CloudManager)
        manager.config = mock.Mock(return_value={"webdav": {"enabled": True, "baseUrl": "https://dav.example/", "username": "user", "password": "secret", "encryptionPassphraseHash": passphrase_hash("passphrase", "https://dav.example/", "user")}})

        class Client:
            def __init__(self, enforce_condition=True):
                self.data = None
                self.enforce_condition = enforce_condition
                self.put_count = 0

            def ensure_directories(self, _path):
                pass

            def get(self, _path):
                if self.data is None:
                    raise CloudError("missing", 502, http_status=404, category="http")
                return self.data, '"etag"'

            def put(self, _path, data, create=False):
                self.put_count += 1
                if self.data is not None and create and self.enforce_condition:
                    raise CloudError("exists", 409, http_status=412, category="http")
                self.data = data
                return '"etag"'

        client = Client()
        with mock.patch.object(manager, "_contract_client", return_value=client), mock.patch("monitor_cloud.CryptoBox") as crypto:
            crypto.descriptor.return_value = {"version": 1}
            connected_client, connected_box = manager._connection(True)
        self.assertIs(connected_client, client)
        self.assertIs(connected_box, crypto.return_value)
        self.assertEqual(client.put_count, 1)

        client = Client(enforce_condition=False)
        with mock.patch.object(manager, "_contract_client", return_value=client), mock.patch("monitor_cloud.CryptoBox") as crypto:
            crypto.descriptor.return_value = {"version": 1}
            self.assertIs(manager._connection(True)[0], client)
            self.assertEqual(client.put_count, 1)

    def test_webdav_test_decrypts_existing_payload_before_protocol_writes(self):
        manager = object.__new__(CloudManager)
        manager._config = {"webdav": {}}
        manager._queue = CloudOperationQueue()
        self.addCleanup(manager._queue.close)
        manager._operation_lock = threading.RLock()
        manager._state = {"conditionalWritesVerified": False}
        manager._save_state = mock.Mock()
        manager.config = mock.Mock(return_value={"webdav": {"allowOptimisticWrites": True}})
        client = mock.Mock()
        client.get.side_effect = [(b"encrypted", '"payload-etag"'), (b"first", '"first-etag"'), (b"updated", '"updated-etag"')]
        client.put.side_effect = ['"first-etag"', CloudError("exists", 409, http_status=412, category="http"), CloudError("mismatch", 409, http_status=412, category="http"), '"updated-etag"']
        box = mock.Mock()
        with mock.patch.object(manager, "_connection", return_value=(client, box)), mock.patch.object(manager, "_encrypted_inventory", return_value=[("skills/packages/package.enc", "skill-package:package")]):
            result = manager.test()

        box.decrypt.assert_called_once_with("skill-package:package", b"encrypted")
        self.assertTrue(result["encryptedPayloadVerified"])
        self.assertEqual([check["status"] for check in result["checks"]], ["passed", "passed", "passed", "passed", "passed", "passed"])
        self.assertEqual(result["checks"][0]["name"], "Connection and account verification")
        self.assertEqual(result["checks"][1]["name"], "Encrypted data decryption")
        manager._save_state.assert_called_once_with()

    def test_webdav_test_rejects_existing_payload_that_cannot_be_decrypted(self):
        manager = object.__new__(CloudManager)
        manager._config = {"webdav": {}}
        manager._queue = CloudOperationQueue()
        self.addCleanup(manager._queue.close)
        manager._operation_lock = threading.RLock()
        client, box = mock.Mock(), mock.Mock()
        client.get.return_value = b"encrypted", '"payload-etag"'
        box.decrypt.side_effect = CloudError("Encrypted payload authentication failed", 409)
        with mock.patch.object(manager, "_connection", return_value=(client, box)), mock.patch.object(manager, "_encrypted_inventory", return_value=[("skills/packages/package.enc", "skill-package:package")]), self.assertRaisesRegex(CloudError, "authentication failed") as caught:
            manager.test()

        client.put.assert_not_called()
        self.assertEqual(caught.exception.details[-1]["name"], "Encrypted data decryption")
        self.assertEqual(caught.exception.details[-1]["status"], "failed")

    def test_webdav_test_allows_empty_encrypted_inventory(self):
        manager = object.__new__(CloudManager)
        manager._config = {"webdav": {}}
        manager._queue = CloudOperationQueue()
        self.addCleanup(manager._queue.close)
        manager._operation_lock = threading.RLock()
        manager._state = {"conditionalWritesVerified": False}
        manager._save_state = mock.Mock()
        manager.config = mock.Mock(return_value={"webdav": {"allowOptimisticWrites": True}})
        client, box = mock.Mock(), mock.Mock()
        client.get.side_effect = [(b"first", '"first-etag"'), (b"updated", '"updated-etag"')]
        client.put.side_effect = ['"first-etag"', CloudError("exists", 409, http_status=412, category="http"), CloudError("mismatch", 409, http_status=412, category="http"), '"updated-etag"']
        with mock.patch.object(manager, "_connection", return_value=(client, box)), mock.patch.object(manager, "_encrypted_inventory", return_value=[]):
            result = manager.test()

        box.decrypt.assert_not_called()
        self.assertFalse(result["encryptedPayloadVerified"])
        self.assertEqual(result["checks"][1], {"name": "Encrypted data decryption", "status": "skipped", "detail": "No encrypted cloud payload exists yet."})


    def test_webdav_put_accepts_success_without_etag_or_readback(self):
        client = object.__new__(WebDavClient)
        client.request = mock.Mock(return_value=(b"", None, 201))
        client.get = mock.Mock(return_value=(b"content", '"strong-etag"'))

        self.assertIsNone(client.put("test.bin", b"content", create=True))
        client.get.assert_not_called()

    def test_webdav_conditional_get_reuses_unchanged_etag(self):
        client = object.__new__(WebDavClient)
        client.request = mock.Mock(return_value=(b"", None, 304))

        self.assertEqual(client.get_if_changed("skills/current.enc", '"current"'), (None, '"current"'))
        client.request.assert_called_once_with("GET", "skills/current.enc", headers={"If-None-Match": '"current"'}, expected=(200, 304))

    def test_webdav_delete_accepts_missing_payload(self):
        client = object.__new__(WebDavClient)
        client.request = mock.Mock(return_value=(b"", None, 404))

        client.delete("skills/packages/old.enc")

        client.request.assert_called_once_with("DELETE", "skills/packages/old.enc", expected=(200, 204, 404))

    def test_webdav_conditional_delete_uses_if_match(self):
        client = object.__new__(WebDavClient)
        client.request = mock.Mock(return_value=(b"", None, 204))

        client.delete("accounts/key.enc", etag='"state-etag"')

        client.request.assert_called_once_with("DELETE", "accounts/key.enc", headers={"If-Match": '"state-etag"'}, expected=(200, 204, 404))

    def test_cloud_account_payload_delete_verifies_and_removes_one_file(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            key = "account-key"
            client = SimpleNamespace(get=mock.Mock(return_value=(json.dumps(combined_account({"version": 1, "accountKey": key})).encode(), '"account-etag"')), delete=mock.Mock())
            box = SimpleNamespace(decrypt=lambda _purpose, payload, *_args: payload)
            cloud._state["remote"]["accounts"][key] = {"state": {"accountKey": key}}
            with mock.patch.object(cloud, "_connection", return_value=(client, box)):
                result = cloud.delete_account_payloads(key)
            self.assertEqual(result, {"accountKey": key, "deleted": True, "alreadyDeleted": False})
            client.delete.assert_called_once_with(f"accounts/{key}.enc", etag='"account-etag"')
            self.assertNotIn(key, cloud._state["remote"]["accounts"])

    def test_cloud_account_payload_delete_reports_already_deleted_when_remote_payload_is_missing(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            key = "missing-account-key"

            class Client:
                def __init__(self):
                    self.deleted = []

                def get(self, path):
                    raise CloudError("WebDAV GET failed with HTTP 404", 502)

                def list(self, path):
                    raise CloudError("WebDAV LIST failed with HTTP 404", 502)

                def delete(self, path, etag=None):
                    self.deleted.append((path, etag))

            client = Client()
            cloud._state["remote"]["accounts"][key] = {"state": {"accountKey": key}}
            with mock.patch.object(cloud, "_connection", return_value=(client, SimpleNamespace())):
                result = cloud.delete_account_payloads(key)

            self.assertEqual(result, {"accountKey": key, "deleted": True, "alreadyDeleted": True})
            self.assertEqual(client.deleted, [])
            self.assertNotIn(key, cloud._state["remote"]["accounts"])

    def test_skill_upload_removes_only_preexisting_unreferenced_packages(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            skill = self.managed_skill_path(skills, "demo")
            skill.mkdir(parents=True)
            (skill / "SKILL.md").write_text("demo", encoding="utf-8")
            cloud = CloudManager(directory / "private", skills, None)

            class Client:
                def __init__(self):
                    self.files = {"skills/packages/old.enc": b"old", "skills/packages/older.enc": b"older"}
                    self.deleted = []

                def ensure_directories(self, _path):
                    pass

                def list(self, path):
                    return ["old.enc", "older.enc"] if path == "skills/packages" else []

                def put(self, path, data, **_kwargs):
                    self.files[path] = data
                    if path == "skills/current.enc":
                        self.files["skills/packages/concurrent.enc"] = b"concurrent"
                    return '"etag"'

                def get(self, path):
                    if path not in self.files:
                        raise CloudError("WebDAV GET failed with HTTP 404", 502)
                    return self.files[path], '"etag"'

                def delete(self, path):
                    self.deleted.append(path)
                    self.files.pop(path, None)

            client = Client()
            box = SimpleNamespace(encrypt=lambda _purpose, payload: payload, decrypt=lambda _purpose, payload: payload)
            with mock.patch.object(cloud, "_connection", return_value=(client, box)):
                result = cloud.upload_skills()

            self.assertEqual(set(client.deleted), {"skills/packages/old.enc", "skills/packages/older.enc"})
            self.assertIn(f"skills/packages/{next(iter(result['localSha256'].values()))}.enc", client.files)
            self.assertIn("skills/packages/concurrent.enc", client.files)

    def test_cloud_account_metadata_never_contains_encoded_credentials(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            payload = combined_account({"version": 1, "accountKey": "key"}, b'{"tokens":{"access_token":"private"}}')
            state, auth = cloud._account_data("key", payload)
            self.assertNotIn("auth", state)
            self.assertNotIn("authSize", state)
            self.assertNotIn("private", json.dumps(state))
            self.assertEqual(auth, b'{"tokens":{"access_token":"private"}}')

    def test_cloud_fetch_downloads_only_changed_remote_metadata(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            local = json.loads(cloud.state_path.read_text(encoding="utf-8"))
            local["remote"] = {
                "accounts": {"same": {"etag": '"same"', "state": {"version": 1, "accountKey": "same", "label": "Unchanged"}}, "removed": {"etag": '"removed"', "state": {"version": 1, "accountKey": "removed"}}},
                "skills": {"version": 2, "indexEtag": '"old-pointer"', "indexId": "old", "packages": {}}
            }
            cloud.state_path.write_text(json.dumps(local), encoding="utf-8")
            cloud._state = local

            class Client:
                def __init__(self):
                    self.downloads = []

                def ensure_directories(self, path):
                    self.path = path

                def list_details(self, path):
                    return [{"name": "same.enc", "etag": '"same"'}, {"name": "changed.enc", "etag": '"changed"'}]

                def get(self, path):
                    self.downloads.append(path)
                    return json.dumps(combined_account({"version": 1, "accountKey": "changed", "label": "Changed", "boundMachineId": None})).encode(), '"changed"'

                def get_if_changed(self, path, etag):
                    return json.dumps({"version": 2, "packages": {"new-skill": {"packageId": "a" * 64, "contentSha256": "a" * 64}}, "updatedAt": "now"}).encode(), '"new-pointer"'

            client = Client()
            box = SimpleNamespace(decrypt=lambda _purpose, payload, *_args: payload)
            usage = {"packagesDownloaded": 2, "payloadsDownloaded": 2, "fetchedAt": "now"}
            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_fetch_usage_data", return_value=usage) as fetch_usage, mock.patch.object(
                skills, "merge", return_value={"added": ["new-skill"], "updated": ["updated-skill"], "projectionErrors": []}
            ), mock.patch.object(cloud, "_download_skill_snapshot", side_effect=lambda client, box, index, names: (client.downloads.append("skills/packages/" + "a" * 64 + ".enc") or b"snapshot")):
                result = cloud.fetch()

            saved = json.loads(cloud.state_path.read_text(encoding="utf-8"))["remote"]
            self.assertEqual(client.downloads, ["accounts/changed.enc", "skills/packages/" + "a" * 64 + ".enc"])
            self.assertEqual(result, {
                "accountsChanged": 1, "accountsRemoved": 1, "skillsChanged": True, "skillsAdded": ["new-skill"], "skillsUpdated": ["updated-skill"], "skillsDeleted": [],
                "usage": usage, "projectionErrors": [], "fetchedAt": saved["fetchedAt"]
            })
            fetch_usage.assert_called_once_with(client, box)
            self.assertEqual(set(saved["accounts"]), {"same", "changed"})
            self.assertEqual(saved["skills"]["indexEtag"], '"new-pointer"')
            self.assertEqual(cloud._state["skills"]["localSha256"], {})

    def test_cloud_fetch_skips_unchanged_version_two_packages(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            content_hash = "a" * 64
            cloud._state["remote"]["skills"] = {"version": 2, "indexEtag": '"current"', "indexId": "index", "packages": {"alpha": {"packageId": content_hash, "contentSha256": content_hash}}}

            class Client:
                def __init__(self):
                    self.listed = False

                def ensure_directories(self, _path):
                    pass

                def list_details(self, _path):
                    self.listed = True
                    return []

                def get_if_changed(self, _path, etag):
                    return None, etag

            client = Client()
            with mock.patch.object(cloud, "_connection", return_value=(client, SimpleNamespace())), mock.patch.object(skills, "content_hashes", return_value={"alpha": content_hash}), mock.patch.object(cloud, "_download_skill_snapshot") as download, mock.patch.object(skills, "merge") as merge:
                result = cloud.fetch()

            self.assertTrue(client.listed)
            download.assert_not_called()
            merge.assert_not_called()
            self.assertFalse(result["skillsChanged"])
            self.assertEqual(cloud._state["skills"]["indexEtag"], '"current"')

    def test_cloud_fetch_records_changed_pointer_when_local_packages_already_match(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            content_hash = "a" * 64
            cloud._state["remote"]["skills"] = {"version": 2, "indexEtag": '"old"', "indexId": "old-index", "packages": {}}
            new_index = {"version": 2, "indexEtag": '"new"', "indexId": "new-index", "packages": {"alpha": {"packageId": content_hash, "contentSha256": content_hash}}}

            class Client:
                def ensure_directories(self, _path):
                    pass

                def list_details(self, _path):
                    return []

                def get_if_changed(self, _path, _etag):
                    return b"new-pointer", '"new"'

            with mock.patch.object(cloud, "_connection", return_value=(Client(), SimpleNamespace())), mock.patch.object(cloud, "_parse_skill_pointer", return_value=new_index), mock.patch.object(skills, "content_hashes", return_value={"alpha": content_hash}), mock.patch.object(cloud, "_download_skill_snapshot") as download, mock.patch.object(skills, "merge") as merge:
                result = cloud.fetch()

            download.assert_not_called()
            merge.assert_not_called()
            self.assertTrue(result["skillsChanged"])
            self.assertEqual(cloud._state["skills"]["indexId"], "new-index")
            self.assertEqual(cloud._state["remote"]["skills"], new_index)

    def test_cloud_fetch_downloads_only_mismatched_version_two_packages(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            alpha_hash, beta_hash = "a" * 64, "b" * 64
            index = {
                "version": 2, "indexEtag": '"current"', "indexId": "index",
                "packages": {"alpha": {"packageId": alpha_hash, "contentSha256": alpha_hash}, "beta": {"packageId": beta_hash, "contentSha256": beta_hash}},
            }
            cloud._state["remote"]["skills"] = index

            class Client:
                def ensure_directories(self, _path):
                    pass

                def list_details(self, _path):
                    return []

                def get_if_changed(self, _path, etag):
                    return None, etag

            def content_hashes(names=None):
                return {"alpha": alpha_hash, "beta": "local-beta"} if names is not None else {"alpha": alpha_hash, "beta": beta_hash}

            with mock.patch.object(cloud, "_connection", return_value=(Client(), SimpleNamespace())), mock.patch.object(skills, "content_hashes", side_effect=content_hashes), mock.patch.object(cloud, "_download_skill_snapshot", return_value=b"beta") as download, mock.patch.object(skills, "merge", return_value={"added": [], "updated": ["beta"], "deleted": [], "projectionErrors": []}) as merge:
                result = cloud.fetch()

            download.assert_called_once_with(mock.ANY, mock.ANY, index, {"beta"})
            merge.assert_called_once_with(b"beta")
            self.assertEqual(result["skillsUpdated"], ["beta"])

    def test_cloud_fetch_reapplies_cached_webdav_snapshot_over_local_managed_changes(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._state["remote"]["skills"] = {"version": 2, "indexEtag": '"current"', "indexId": "snapshot", "packages": {"demo": {"packageId": "a" * 64, "contentSha256": "base"}}, "updatedAt": "then"}
            cloud._state["skills"] = {"indexEtag": '"current"', "indexId": "snapshot", "localSha256": {"demo": "base"}}

            class Client:
                def ensure_directories(self, _path):
                    pass

                def list_details(self, _path):
                    return []

                def get_if_changed(self, _path, etag):
                    return None, etag

                def get(self, path):
                    self.path = path
                    return b"snapshot", '"snapshot-etag"'

            client = Client()
            box = SimpleNamespace(decrypt=lambda _purpose, payload, *_args: payload)
            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(
                skills, "merge", return_value={"added": [], "updated": ["demo"], "projectionErrors": []}
            ) as merge, mock.patch.object(cloud, "_download_skill_snapshot", return_value=b"snapshot"), mock.patch.object(skills, "content_hashes", side_effect=({"demo": "modified"}, {"demo": "base"}, {"demo": "base"})):
                result = cloud.fetch()

            merge.assert_called_once_with(b"snapshot")
            self.assertTrue(result["skillsChanged"])
            self.assertEqual(result["skillsUpdated"], ["demo"])

    def test_cloud_fetch_lists_accounts_without_downloading_or_uploading_them(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            accounts = SimpleNamespace(lock=threading.RLock(), manifest={"accounts": []}, overwrite_from_cloud=mock.Mock(return_value={"localWinners": ["local-id"]}), push_bound_accounts=mock.Mock(return_value=[]))
            cloud = CloudManager(directory / "private", skills, accounts)
            state = {"version": 1, "accountKey": "owned", "label": "Owned", "boundMachineId": cloud.machine_id, "revisionId": "revision"}

            class Client:
                def ensure_directories(self, _path):
                    pass

                def list_details(self, _path):
                    return [{"name": "owned.enc", "etag": '"owned-etag"'}]

                def get(self, _path):
                    return json.dumps(combined_account(state)).encode(), '"owned-etag"'

                def get_if_changed(self, _path, _etag):
                    raise CloudError("WebDAV GET failed with HTTP 404", 502)

            box = SimpleNamespace(decrypt=lambda _purpose, payload, *_args: payload)
            with mock.patch.object(cloud, "_connection", return_value=(Client(), box)):
                result = cloud.fetch()

            accounts.overwrite_from_cloud.assert_not_called()
            accounts.push_bound_accounts.assert_not_called()
            self.assertNotIn("accountsUpdated", result)

    def test_cloud_push_uploads_skills_and_usage_but_no_account_payloads(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)

            usage = {"packagesUploaded": 2, "pendingRecords": 0, "oldestBufferedAt": None, "nextUploadAt": None, "pushedAt": "now"}
            with mock.patch.object(cloud, "upload_skills", return_value={"snapshotId": "skills", "changed": False}) as upload_skills, mock.patch.object(cloud, "_push_usage_data", return_value=usage) as push_usage:
                result = cloud.push()

            upload_skills.assert_called_once_with()
            push_usage.assert_called_once_with()
            self.assertEqual(result, {"skills": {"snapshotId": "skills", "changed": False}, "accounts": {"pushedAccounts": []}, "usage": usage, "changed": True})

            empty_usage = {"packagesUploaded": 0, "pendingRecords": 0, "oldestBufferedAt": None, "nextUploadAt": None, "pushedAt": "now"}
            with mock.patch.object(cloud, "upload_skills", return_value={"snapshotId": "skills", "changed": False}), mock.patch.object(cloud, "_push_usage_data", return_value=empty_usage):
                self.assertFalse(cloud.push()["changed"])

    def test_cloud_account_operations_wait_for_the_shared_push_fetch_serialization_lock(self):
        with self.account_directory() as directory:
            entered_delete, release_delete, entered_release = threading.Event(), threading.Event(), threading.Event()

            def delete_account(_cloud, _account_id):
                entered_delete.set()
                release_delete.wait(2)
                return {"deleted": True}

            accounts = SimpleNamespace(lock=threading.RLock(), manifest={"accounts": []}, share_cloud_account=delete_account, release_cloud_account=lambda _cloud, _account_id: entered_release.set() or {"released": True})
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), accounts)
            delete_thread = threading.Thread(target=cloud.share_local_account, args=("account-a",))
            release_thread = threading.Thread(target=cloud.release_local_account, args=("account-b",))

            delete_thread.start()
            self.assertTrue(entered_delete.wait(1))
            release_thread.start()
            self.assertFalse(entered_release.wait(0.05))
            release_delete.set()
            delete_thread.join(1)
            release_thread.join(1)

            self.assertFalse(delete_thread.is_alive())
            self.assertFalse(release_thread.is_alive())
            self.assertTrue(entered_release.is_set())

    def test_skill_push_retains_remote_only_skills_and_local_wins_same_name(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            for name, content in (("shared", "local-v2"), ("local-only", "local")):
                target = self.managed_skill_path(skills, name)
                target.mkdir(parents=True)
                (target / "SKILL.md").write_text(content, encoding="utf-8")
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            for name, content in (("shared", "remote-v1"), ("remote-only", "remote")):
                target = self.managed_skill_path(remote, name)
                target.mkdir(parents=True)
                (target / "SKILL.md").write_text(content, encoding="utf-8")
            remote_snapshot = remote.snapshot()
            remote_snapshot_id = hashlib.sha256(remote_snapshot).hexdigest()
            cloud = CloudManager(directory / "private", skills, None)
            remote_packages = remote.skill_snapshots()
            packages = {name: {"packageId": remote.skill_package_hash(data), "contentSha256": remote.skill_package_hash(data)} for name, data in remote_packages.items()}
            stored = {"skills/current.enc": json.dumps({"version": 2, "packages": packages}).encode(),
                **{f"skills/packages/{packages[name]['packageId']}.enc": data for name, data in remote_packages.items()}}

            def put(path, data, **_kwargs):
                stored[path] = data
                return '"new"'

            client = SimpleNamespace(
                ensure_directories=mock.Mock(), list=mock.Mock(return_value=[f"{remote_snapshot_id}.enc"]), put=mock.Mock(side_effect=put),
                get=mock.Mock(side_effect=lambda path: (stored[path], '"remote-pointer"' if path == "skills/current.enc" else '"snapshot"')),
                delete=mock.Mock(side_effect=lambda path: stored.pop(path, None))
            )
            box = SimpleNamespace(encrypt=lambda _purpose, payload: payload, decrypt=lambda _purpose, payload: payload)

            with mock.patch.object(cloud, "_connection", return_value=(client, box)):
                result = cloud.upload_skills()

            pointer = json.loads(stored["skills/current.enc"])
            self.assertEqual(pointer["version"], 2)
            self.assertTrue(all(set(skills.split_snapshot(stored[f"skills/packages/{item['packageId']}.enc"])) == {name} for name, item in pointer["packages"].items()))
            merged_snapshot = skills.combine_snapshots([stored[f"skills/packages/{item['packageId']}.enc"] for item in pointer["packages"].values()])
            _, merged = skills.inspect_snapshot(merged_snapshot)
            self.assertEqual(set(merged), {"shared", "local-only", "remote-only"})
            self.assertEqual(merged["shared"]["SKILL.md"], b"local-v2")
            self.assertEqual(merged["local-only"]["SKILL.md"], b"local")
            self.assertEqual(merged["remote-only"]["SKILL.md"], b"remote")
            client.put.assert_any_call("skills/current.enc", mock.ANY, etag='"remote-pointer"')
            self.assertEqual(result["localSha256"], skills.content_hashes())
            pointer_puts = len([call for call in client.put.call_args_list if call.args[0] == "skills/current.enc"])

            with mock.patch.object(cloud, "_connection", return_value=(client, box)):
                unchanged = cloud.upload_skills()

            self.assertFalse(unchanged["changed"])
            self.assertEqual(unchanged["added"], [])
            self.assertEqual(unchanged["updated"], [])
            self.assertEqual(len([call for call in client.put.call_args_list if call.args[0] == "skills/current.enc"]), pointer_puts)

    def test_skill_upload_merges_remote_tombstone_before_stale_local_content(self):
        with self.account_directory() as directory:
            stale = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            stale_skill = self.managed_skill_path(stale, "demo")
            stale_skill.mkdir(parents=True)
            (stale_skill / "SKILL.md").write_text("stale", encoding="utf-8")
            stale.reconcile()
            remote = self.skill_manager(directory / "remote-codex", directory / "remote-private", directory / "remote-gemini")
            remote_skill = self.managed_skill_path(remote, "demo")
            remote_skill.mkdir(parents=True)
            (remote_skill / "SKILL.md").write_text("remote", encoding="utf-8")
            self.complete_shared_unmanage(remote, "demo")
            tombstone = remote.skill_snapshots({"demo"})["demo"]
            package_id = remote.skill_package_hash(tombstone)
            pointer = {"version": 2, "packages": {"demo": {"packageId": package_id, "contentSha256": package_id, "updatedAt": "now"}}, "updatedAt": "now"}
            stored = {"skills/current.enc": json.dumps(pointer).encode(), f"skills/packages/{package_id}.enc": tombstone}

            class Client:
                def ensure_directories(self, _path):
                    pass

                def list(self, path):
                    return [f"{package_id}.enc"] if path == "skills/packages" else []

                def get(self, path):
                    return stored[path], '"etag"'

                def put(self, path, data, **_kwargs):
                    stored[path] = data
                    return '"new"'

            cloud = CloudManager(directory / "private", stale, None)
            box = SimpleNamespace(encrypt=lambda _purpose, payload: payload, decrypt=lambda _purpose, payload: payload)

            with mock.patch.object(cloud, "_connection", return_value=(Client(), box)):
                result = cloud.upload_skills({"demo"})

            self.assertFalse(result["changed"])
            self.assertFalse(stale_skill.exists())
            self.assertNotIn("demo", stale.state["skills"])
            self.assertEqual(json.loads(stored["skills/current.enc"]), pointer)

    def test_auto_update_config_round_trips_through_management_payload(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            result = cloud.update_config({
                "server": cloud.config()["server"], "autoUpdate": {"enabled": True},
                "webdav": {**{key: cloud.config()["webdav"][key] for key in ("enabled", "baseUrl", "username", "remoteRoot", "skillsAutoUpload", "usageDataAutoSync", "allowOptimisticWrites")}, "password": "", "encryptionPassphrase": ""},
            })

            self.assertEqual(result["config"]["autoUpdate"], {"enabled": True})
            self.assertEqual(json.loads(cloud.config_path.read_text(encoding="utf-8"))["autoUpdate"], {"enabled": True})
            self.assertNotIn("password", result["config"]["webdav"])
            html = Path("management.html").read_text(encoding="utf-8")
            self.assertIn('id="autoUpdateEnabled" type="checkbox"', html)
            self.assertIn('autoUpdate:{enabled:document.getElementById("autoUpdateEnabled").checked}', html)

    def test_empty_passphrase_disables_webdav_payload_encryption(self):
        box = CryptoBox("", CryptoBox.descriptor(""))

        self.assertEqual(box.encrypt("skills", b"plain cloud data"), b"plain cloud data")
        self.assertEqual(box.decrypt("skills", b"plain cloud data"), b"plain cloud data")
        with self.assertRaises(CloudError) as caught:
            CryptoBox("", CryptoBox.descriptor(passphrase_hash("secret", "https://example.test", "user")))
        self.assertTrue(caught.exception.decrypt_failed)

    def test_config_reload_consumes_raw_passphrase_and_clears_staging_field(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            config = json.loads(cloud.config_path.read_text(encoding="utf-8"))
            config["webdav"].update({"baseUrl": "https://example.test", "username": "user", "encryptionPassphrase": "edited outside the monitor"})
            cloud.config_path.write_text(json.dumps(config), encoding="utf-8")

            cloud.reload_config()

            saved = json.loads(cloud.config_path.read_text(encoding="utf-8"))["webdav"]
            self.assertEqual(saved["encryptionPassphrase"], "")
            self.assertEqual(saved["encryptionPassphraseHash"], passphrase_hash("edited outside the monitor", "https://example.test", "user"))

    def test_enabled_webdav_accepts_empty_passphrase_and_hash(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)

            cloud.update_config({
                "server": {"host": "127.0.0.1"},
                "webdav": {"enabled": True, "baseUrl": "https://example.test", "username": "user", "password": "password", "remoteRoot": "root", "encryptionPassphrase": "", "skillsAutoUpload": True, "usageDataAutoSync": True, "allowOptimisticWrites": True},
            })

            self.assertEqual(cloud.config()["webdav"]["encryptionPassphrase"], "")
            self.assertEqual(cloud.config()["webdav"]["encryptionPassphraseHash"], "")

    def test_cloud_overwrite_preserves_root_contract_and_uploads_local_skills(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            cloud.update_config({"server": {"host": "127.0.0.1"}, "webdav": {"enabled": True, "baseUrl": "https://example.test", "username": "user", "password": "password", "remoteRoot": "root", "encryptionPassphrase": "", "skillsAutoUpload": True, "usageDataAutoSync": True, "allowOptimisticWrites": True}})
            client = mock.Mock()

            client.list.return_value = ["data-contract.json", "crypto.json", "skills", "usage", "accounts"]
            with mock.patch.object(cloud, "_contract_client", return_value=client), mock.patch.object(cloud, "upload_skills", return_value={"changed": True}) as upload:
                result = cloud.overwrite_cloud_from_local()

            self.assertEqual(client.delete.call_args_list, [mock.call(name) for name in ("crypto.json", "skills", "usage", "accounts")])
            upload.assert_called_once_with()
            self.assertTrue(result["overwritten"])
            self.assertFalse(result["encryptionEnabled"])

    def test_initial_control_password_rejects_old_default_and_can_only_be_set_once(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)

            with self.assertRaisesRegex(CloudError, "other than 123456"):
                cloud.initialize_control_password("123456")
            self.assertEqual(cloud.config()["control"]["passwordHash"], "")

            result = cloud.initialize_control_password("a unique control password")

            self.assertTrue(result["controlPasswordConfigured"])
            self.assertTrue(control_password_matches("a unique control password", cloud.config()["control"]["passwordHash"], cloud.config()["control"]["passwordSalt"]))
            with self.assertRaisesRegex(CloudError, "already configured"):
                cloud.initialize_control_password("another password")


    def test_passphrase_hash_uses_normalized_webdav_identity_salt(self):
        first = passphrase_hash("cloud-secret", "https://dav.jianguoyun.com/dav/", "user")
        second = passphrase_hash("cloud-secret", "dav.jianguoyun.com/dav", "user")
        descriptor = CryptoBox.descriptor(first)

        self.assertEqual(first, second)
        self.assertTrue(valid_passphrase_hash(first))
        self.assertEqual(normalized_webdav_identity("https://dav.jianguoyun.com/dav/", "user"), "dav.jianguoyun.com/dav\nuser")
        self.assertEqual(base64.b64decode(descriptor["salt"]), webdav_passphrase_salt("dav.jianguoyun.com/dav", "user"))
        self.assertEqual(CryptoBox(first, descriptor).key, CryptoBox(second, descriptor).key)

    def test_config_update_applies_secrets_immediately_and_rotates_remote_passphrase(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            old_hash = passphrase_hash("old passphrase", "https://old.example.test", "old-user")
            new_hash = passphrase_hash("new passphrase", "https://new.example.test", "new-user")
            old_box = CryptoBox(old_hash, CryptoBox.descriptor(old_hash))
            package = "a" * 64
            data_path = f"usage/v5/data/machine/{package}.enc"
            descriptor_path = f"usage/v5/packages/machine/{package}.enc"
            catalog = json.dumps({"version": 1, "hasNext": False, "packages": [["machine", package]]}).encode()
            stored = {
                "crypto.json": json.dumps(CryptoBox.descriptor(old_hash), separators=(",", ":")).encode(),
                "skills/packages/package.enc": old_box.encrypt("skill-package:package", b"skill data"),
                "accounts/account.enc": old_box.encrypt("account:account", b"account data"),
                "usage/v5/catalog/0.json": catalog,
                data_path: old_box.encrypt(f"usage-v5-data:machine:{package}", b"usage data"),
                descriptor_path: old_box.encrypt(f"usage-v5-package:machine:{package}", b"usage descriptor"),
            }

            class Client:
                def ensure_directories(self, _path):
                    pass

                def get(self, path):
                    return stored[path], f'"{hashlib.sha256(stored[path]).hexdigest()}"'

                def put(self, path, data, etag=None):
                    self.assertEqual(etag, self.get(path)[1])
                    stored[path] = data
                    return self.get(path)[1]

                def list(self, path):
                    return {"skills": ["packages"], "skills/packages": ["package.enc"], "accounts": ["account.enc"]}.get(path, [])

                assertEqual = self.assertEqual

            cloud._config["webdav"].update({"enabled": True, "baseUrl": "https://old.example.test", "username": "old-user", "password": "old-password", "encryptionPassphraseHash": old_hash})
            atomic_write_json(cloud.config_path, cloud._config)
            values = {
                "server": {"host": "127.0.0.1"}, "controlPassword": "new-control-password",
                "webdav": {"enabled": True, "baseUrl": "https://new.example.test", "username": "new-user", "password": "new-webdav-password", "remoteRoot": "new-root", "encryptionPassphrase": "new passphrase", "skillsAutoUpload": False, "usageDataAutoSync": False, "allowOptimisticWrites": False},
            }
            with mock.patch.object(cloud, "_contract_client", return_value=Client()):
                result = cloud.update_config(values)

            saved = json.loads(cloud.config_path.read_text(encoding="utf-8"))
            self.assertTrue(result["passphraseChanged"])
            self.assertTrue(result["controlPasswordChanged"])
            self.assertTrue(result["restartRequired"])
            self.assertNotIn("machineName", saved)
            self.assertEqual(saved["webdav"]["password"], "new-webdav-password")
            self.assertEqual(saved["webdav"]["encryptionPassphraseHash"], new_hash)
            self.assertTrue(control_password_matches("new-control-password", saved["control"]["passwordHash"], saved["control"]["passwordSalt"]))
            self.assertNotIn("new passphrase", cloud.config_path.read_text(encoding="utf-8"))
            new_box = CryptoBox(new_hash, json.loads(stored["crypto.json"]))
            self.assertEqual(new_box.decrypt("skill-package:package", stored["skills/packages/package.enc"]), b"skill data")
            self.assertEqual(new_box.decrypt("account:account", stored["accounts/account.enc"]), b"account data")
            self.assertEqual(new_box.decrypt(f"usage-v5-data:machine:{package}", stored[data_path]), b"usage data")
            self.assertEqual(new_box.decrypt(f"usage-v5-package:machine:{package}", stored[descriptor_path]), b"usage descriptor")
            self.assertEqual(stored["usage/v5/catalog/0.json"], catalog)

    def test_failed_passphrase_rotation_keeps_uploaded_payloads_without_rollback(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            old_hash = passphrase_hash("old passphrase", "https://example.test", "user")
            old_box = CryptoBox(old_hash, CryptoBox.descriptor(old_hash))
            stored = {"crypto.json": json.dumps(CryptoBox.descriptor(old_hash), separators=(",", ":")).encode()}
            for name in ("first", "second"):
                stored[f"skills/packages/{name}.enc"] = old_box.encrypt(f"skill-package:{name}", name.encode())
            original = dict(stored)

            class Client:
                failed = False

                def ensure_directories(self, _path):
                    pass

                def get(self, path):
                    if path not in stored:
                        raise CloudError("HTTP 404", 502, http_status=404)
                    return stored[path], f'"{hashlib.sha256(stored[path]).hexdigest()}"'

                def put(self, path, data, etag=None):
                    if path.endswith("second.enc") and not self.failed:
                        self.failed = True
                        raise CloudError("simulated upload failure", 502)
                    stored[path] = data
                    return self.get(path)[1]

                def list(self, path):
                    return {"skills/packages": ["first.enc", "second.enc"]}.get(path, [])

            cloud._config["webdav"].update({"enabled": True, "baseUrl": "https://example.test", "username": "user", "password": "password", "encryptionPassphraseHash": old_hash})
            atomic_write_json(cloud.config_path, cloud._config)
            values = {
                "server": cloud._config["server"], "controlPassword": "",
                "webdav": {**{key: cloud._config["webdav"][key] for key in ("enabled", "baseUrl", "username", "remoteRoot", "skillsAutoUpload", "usageDataAutoSync", "allowOptimisticWrites")}, "password": "", "encryptionPassphrase": "new passphrase"},
            }
            with mock.patch.object(cloud, "_contract_client", return_value=Client()), self.assertRaisesRegex(CloudError, "simulated upload failure"):
                cloud.update_config(values)

            self.assertNotEqual(stored["skills/packages/first.enc"], original["skills/packages/first.enc"])
            self.assertEqual(stored["skills/packages/second.enc"], original["skills/packages/second.enc"])
            self.assertEqual(stored["crypto.json"], original["crypto.json"])
            self.assertEqual(json.loads(cloud.config_path.read_text(encoding="utf-8"))["webdav"]["encryptionPassphraseHash"], old_hash)

    def test_control_auth_rejects_wrong_password_tampering_and_expired_cookie(self):
        salt = new_control_password_salt()
        auth = monitor_dashboard.ControlAuth({"passwordHash": hash_control_password("123456", salt), "passwordSalt": salt, "cookieSecret": "a" * 32})
        token = auth.create_token(now=100)

        self.assertTrue(auth.password_matches("123456"))
        self.assertFalse(auth.password_matches("654321"))
        self.assertTrue(auth.token_is_valid(token, now=100 + monitor_dashboard.CONTROL_COOKIE_MAX_AGE_SECONDS))
        self.assertFalse(auth.token_is_valid(token + "x", now=101))
        self.assertFalse(auth.token_is_valid(token, now=101 + monitor_dashboard.CONTROL_COOKIE_MAX_AGE_SECONDS))
        changed_salt = new_control_password_salt()
        self.assertFalse(monitor_dashboard.ControlAuth({"passwordHash": hash_control_password("changed", changed_salt), "passwordSalt": changed_salt, "cookieSecret": "a" * 32}).token_is_valid(token, now=101))
        auth.update({"passwordHash": hash_control_password("changed", changed_salt), "passwordSalt": changed_salt, "cookieSecret": "a" * 32})
        self.assertTrue(auth.password_matches("changed"))
        self.assertFalse(auth.token_is_valid(token, now=101))

        compromised = monitor_dashboard.ControlAuth({"passwordHash": hash_control_password("legacy", new_control_password_salt()), "cookieSecret": "a" * 32})
        self.assertTrue(compromised.is_compromised())
        self.assertFalse(compromised.is_configured())

    def test_initial_control_password_setup_is_loopback_only(self):
        self.assertTrue(monitor_dashboard.client_host_is_loopback("127.0.0.1"))
        self.assertTrue(monitor_dashboard.client_host_is_loopback("::1"))
        self.assertFalse(monitor_dashboard.client_host_is_loopback("192.168.1.2"))
        self.assertFalse(monitor_dashboard.client_host_is_loopback("invalid"))

    def test_unverified_conditional_writes_do_not_block_usage_sync(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            self.addCleanup(cloud.operation_queue.close)
            cloud._config["webdav"].update(enabled=True, allowOptimisticWrites=False)
            cloud._state["conditionalWritesVerified"] = False
            cloud._usage_data = object()
            with mock.patch.object(cloud, "_connection", return_value=(SimpleNamespace(transfers=[]), object())), \
                    mock.patch("monitor_packages.sync", return_value={}) as publish:
                cloud.sync_usage_data()
            publish.assert_called_once()
            self.assertIsNotNone(cloud._state["usage"]["lastSuccessAt"])

    def test_skill_scan_is_cached_until_explicit_refresh(self):
        with self.account_directory() as directory:
            codex_home = directory / "codex"
            first = codex_home / "skills" / "first"
            first.mkdir(parents=True)
            (first / "SKILL.md").write_text("first", encoding="utf-8")
            manager = self.skill_manager(codex_home, directory / "private", directory / "gemini")

            self.assertEqual([item["name"] for item in manager.scan()], ["first"])
            second = codex_home / "skills" / "second"
            second.mkdir()
            (second / "SKILL.md").write_text("second", encoding="utf-8")
            self.assertEqual([item["name"] for item in manager.scan()], ["first"])
            self.assertEqual([item["name"] for item in manager.scan(refresh=True)], ["first", "second"])

    def test_skill_auto_push_waits_for_two_minutes_of_stable_content(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._config["webdav"]["enabled"] = True
            cloud._state["skills"]["localSha256"] = {"alpha": "base"}
            cloud._last_auto_fetch_at = 1000

            with mock.patch.object(skills, "content_hashes", return_value={"alpha": "base"}):
                cloud.maintenance_tick(now=0)
            with mock.patch.object(skills, "content_hashes", return_value={"alpha": "modified"}) as hashes, mock.patch.object(cloud, "upload_skills", return_value={"changed": True}) as push:
                cloud.maintenance_tick(now=1)
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS)
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + 1)

            push.assert_called_once_with({"alpha"})
            self.assertEqual(hashes.call_args_list[-1], mock.call({"alpha"}))

    def test_skill_auto_push_tracks_each_skill_stability_window_separately(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._config["webdav"]["enabled"] = True
            cloud._state["skills"]["localSha256"] = {"alpha": "base-a", "beta": "base-b"}
            cloud._last_auto_fetch_at = 1000

            with mock.patch.object(skills, "content_hashes", side_effect=({"alpha": "base-a", "beta": "base-b"}, {"alpha": "new-a", "beta": "base-b"}, {"alpha": "new-a", "beta": "new-b"}, {"alpha": "new-a", "beta": "new-b"}, {"alpha": "new-a", "beta": "new-b"}, {"alpha": "new-a", "beta": "new-b"})), mock.patch.object(cloud, "upload_skills", return_value={"changed": True}) as upload:
                cloud.maintenance_tick(now=0)
                cloud.maintenance_tick(now=1)
                cloud.maintenance_tick(now=3)
                cloud.maintenance_tick(now=6)

            upload.assert_called_once_with({"alpha"})
            self.assertEqual(cloud._pending_skill_pushes["beta"]["nextAttemptAt"], 3 + AUTO_PUSH_STABLE_SECONDS)

    def test_skill_auto_push_respects_skills_auto_upload_setting(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._config["webdav"].update({"enabled": True, "skillsAutoUpload": False})
            cloud._state["skills"]["localSha256"] = {"alpha": "base"}
            cloud._observed_skill_hashes = {"alpha": "base"}
            cloud._last_auto_fetch_at = 1000

            with mock.patch.object(skills, "content_hashes", return_value={"alpha": "modified"}) as hashes, mock.patch.object(cloud, "upload_skills") as push:
                cloud.maintenance_tick(now=1)
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + 1)

            hashes.assert_not_called()
            push.assert_not_called()
            self.assertEqual(cloud._pending_skill_pushes, {})

    def test_skill_auto_push_retries_without_limit_then_clears_failure_on_success(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, SimpleNamespace(lock=threading.RLock(), manifest={"cloudBindingEnabled": True, "accounts": []}))
            cloud._config["webdav"]["enabled"] = True
            cloud._observed_skill_hashes = {"alpha": "modified"}
            cloud._pending_skill_pushes = {"alpha": {"hash": "modified", "since": 0, "nextAttemptAt": AUTO_PUSH_STABLE_SECONDS, "attempts": 0}}
            cloud._last_auto_fetch_at = 1000

            with mock.patch.object(skills, "content_hashes", return_value={"alpha": "modified"}), mock.patch.object(cloud, "upload_skills", side_effect=CloudError("offline")) as push:
                for attempt in range(6):
                    cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + AUTO_PUSH_RETRY_SECONDS * attempt)
                    cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + AUTO_PUSH_RETRY_SECONDS * (attempt + 1) - 1)

            self.assertEqual(push.call_count, 6)
            self.assertEqual(cloud._pending_skill_pushes["alpha"]["attempts"], 6)
            self.assertEqual(cloud.redacted_status()["autoSync"]["failure"]["message"], "offline")
            def recovered(names):
                cloud._state["skills"]["localSha256"]["alpha"] = "modified"
                return {"changed": True}
            with mock.patch.object(skills, "content_hashes", return_value={"alpha": "modified"}), mock.patch.object(cloud, "upload_skills", side_effect=recovered) as push:
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + AUTO_PUSH_RETRY_SECONDS * 6)
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS + AUTO_PUSH_RETRY_SECONDS * 7)
            push.assert_called_once_with({"alpha"})
            self.assertNotIn("alpha", cloud._pending_skill_pushes)
            self.assertIsNone(cloud.redacted_status()["autoSync"]["failure"])

    def test_skill_edit_during_failed_upload_restarts_stability_window(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, SimpleNamespace(lock=threading.RLock(), manifest={"cloudBindingEnabled": True, "accounts": []}))
            cloud._config["webdav"]["enabled"] = True
            cloud._observed_skill_hashes = {"alpha": "before"}
            cloud._pending_skill_pushes = {"alpha": {"hash": "before", "since": 0, "nextAttemptAt": AUTO_PUSH_STABLE_SECONDS, "attempts": 0}}
            cloud._last_auto_fetch_at = 1000

            with mock.patch.object(skills, "content_hashes", side_effect=({"alpha": "before"}, {"alpha": "after"})), mock.patch.object(cloud, "upload_skills", side_effect=CloudError("editing")):
                cloud.maintenance_tick(now=AUTO_PUSH_STABLE_SECONDS)

            self.assertEqual(cloud._pending_skill_pushes["alpha"]["hash"], "after")
            self.assertEqual(cloud._pending_skill_pushes["alpha"]["attempts"], 0)
            self.assertEqual(cloud._pending_skill_pushes["alpha"]["nextAttemptAt"], AUTO_PUSH_STABLE_SECONDS * 2)

    def test_periodic_auto_fetch_refreshes_skills_and_account_candidates(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._last_auto_fetch_at = 0

            with mock.patch.object(cloud, "fetch", return_value={}) as fetch:
                self.assertTrue(cloud._auto_fetch_if_due(AUTO_FETCH_INTERVAL_SECONDS))

            fetch.assert_called_once_with(include_usage=False)

    def test_periodic_auto_fetch_waits_for_interval(self):
        with self.account_directory() as directory:
            skills = self.skill_manager(directory / "codex", directory / "private", directory / "gemini")
            cloud = CloudManager(directory / "private", skills, None)
            cloud._last_auto_fetch_at = 0

            with mock.patch.object(cloud, "fetch") as fetch:
                self.assertFalse(cloud._auto_fetch_if_due(AUTO_FETCH_INTERVAL_SECONDS - 1))

            fetch.assert_not_called()

    def test_account_binding_allows_matching_normal_identity_as_a_separate_profile(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            data = json.dumps(self.account_auth("acct-a", "remote-refresh")).encode()
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "local-refresh")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            local_data = auth_path.read_bytes()
            cloud = SimpleNamespace(
                begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), machine_id="machine", delete_account_payloads=mock.Mock(),
                bind_account=mock.Mock(return_value=({"accountKey": "key-a", "accountId": "acct-a", "label": "A"}, data, '"etag"'))
            )

            status = manager.bind_cloud_account(cloud, "key-a")

            bound_record = manager._find_cloud_key("key-a")
            bound = next(account for account in status["items"] if account["id"] == bound_record["id"])
            self.assertNotEqual(bound["id"], "ppl-pro")
            self.assertEqual(manager._find(bound["id"])["identity"]["accountId"], "acct-a")
            self.assertEqual(json.loads(manager._account_path(bound["id"]).read_text(encoding="utf-8"))["tokens"]["refresh_token"], "remote-refresh")
            cloud.delete_account_payloads.assert_called_once_with("key-a", '"etag"')
            cloud.clear_account_transition.assert_called_once_with()
            self.assertNotIn("state", manager.active_account()["cloud"])
            self.assertEqual(auth_path.read_bytes(), local_data)

    def test_account_binding_still_blocks_a_duplicate_api_key(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            cloud = SimpleNamespace(
                begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), machine_id="machine", delete_account_payloads=mock.Mock(),
                bind_account=mock.Mock(return_value=({"accountKey": "key-api", "accountType": "api", "label": "API"}, auth_path.read_bytes(), '"etag"')),
            )

            with self.assertRaises(AccountError) as raised:
                manager.bind_cloud_account(cloud, "key-api")

            self.assertEqual(raised.exception.status, 409)
            self.assertIn("already linked as Current account", str(raised.exception))
            cloud.begin_account_transition.assert_not_called()
            cloud.delete_account_payloads.assert_not_called()

    def test_api_share_copies_profile_and_retains_local_credentials(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            data = json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}).encode()
            auth_path.write_bytes(data)
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.active_account()["label"] = "API profile"
            manager.active_account()["configHeaderToml"] = 'model_provider = "custom"\n'
            identity = auth_identity(parse_auth_bytes(data))
            cloud = SimpleNamespace(
                find_remote_api_accounts=mock.Mock(return_value=[]), api_account_key=mock.Mock(return_value=api_identity_id(identity)), release_account=mock.Mock(return_value={}),
            )

            status = manager.share_cloud_account(cloud, "ppl-pro")

            self.assertTrue(auth_path.exists())
            self.assertTrue(manager._account_path("ppl-pro").exists())
            self.assertEqual(status["activeAccountId"], "ppl-pro")
            cloud.find_remote_api_accounts.assert_called_once_with(api_identity_id(identity))
            self.assertEqual(cloud.release_account.call_args.args[:4], (api_identity_id(identity), data, identity, "API profile"))
            self.assertEqual(cloud.release_account.call_args.kwargs["config_header_toml"], 'model_provider = "custom"\n')
            self.assertTrue(cloud.release_account.call_args.kwargs["reject_existing"])
            self.assertEqual(manager.active_account()["cloud"], {"accountKey": api_identity_id(identity), "keyType": "api-identity"})

    def test_api_share_rejects_an_existing_remote_identity_without_upload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            cloud = SimpleNamespace(find_remote_api_accounts=mock.Mock(return_value=[{"accountKey": "legacy-key"}]), release_account=mock.Mock())

            with self.assertRaises(AccountError) as raised:
                manager.share_cloud_account(cloud, "ppl-pro")

            self.assertEqual(raised.exception.status, 409)
            self.assertIn("already shared", str(raised.exception))
            cloud.release_account.assert_not_called()

    def test_api_link_copies_profile_settings_and_retains_remote_payload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            data = json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}).encode()
            state = {"accountKey": "api-key", "keyType": "api-identity", "accountType": "api", "label": "Remote API", "configHeaderToml": 'model_provider = "custom"\n'}
            cloud = SimpleNamespace(bind_account=mock.Mock(return_value=(state, data, '"etag"')), cache_remote_account=mock.Mock(), delete_account_payloads=mock.Mock())

            status = manager.link_cloud_account(cloud, "api-key")

            linked = manager._find_cloud_key("api-key")
            self.assertEqual(next(account for account in status["items"] if account["id"] == linked["id"])["label"], "Remote API")
            self.assertEqual(linked["configHeaderToml"], 'model_provider = "custom"\n')
            self.assertEqual(manager._account_path(linked["id"]).read_bytes(), data)
            cloud.cache_remote_account.assert_called_once_with(state, '"etag"', data)
            cloud.delete_account_payloads.assert_not_called()

    def test_api_link_rejects_a_duplicate_local_key_without_deleting_remote(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            data = auth_path.read_bytes()
            cloud = SimpleNamespace(bind_account=mock.Mock(return_value=({"accountKey": "legacy-api", "accountType": "api", "label": "API"}, data, '"etag"')), cache_remote_account=mock.Mock(), delete_account_payloads=mock.Mock())

            with self.assertRaises(AccountError) as raised:
                manager.link_cloud_account(cloud, "legacy-api")

            self.assertEqual(raised.exception.status, 409)
            self.assertIn("already linked", str(raised.exception))
            cloud.cache_remote_account.assert_not_called()
            cloud.delete_account_payloads.assert_not_called()

    def test_account_binding_rejects_an_account_key_already_managed_locally(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.active_account()["cloud"] = {"state": "bound-local", "accountKey": "key-a"}
            cloud = SimpleNamespace(bind_account=mock.Mock())

            with self.assertRaises(AccountError) as raised:
                manager.bind_cloud_account(cloud, "key-a")

            self.assertEqual(raised.exception.status, 409)
            cloud.bind_account.assert_not_called()

    def test_account_bind_cleanup_failure_keeps_the_verified_local_profile_and_pending_transition(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "local-refresh")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            data = json.dumps(self.account_auth("acct-a", "remote-refresh")).encode()
            cloud = SimpleNamespace(
                begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), machine_id="machine",
                delete_account_payloads=mock.Mock(side_effect=CloudError("offline", 502)), bind_account=mock.Mock(return_value=({"accountKey": "key-a", "accountId": "acct-a", "label": "Remote"}, data, '"etag"')),
            )

            with self.assertRaises(AccountError) as raised:
                manager.bind_cloud_account(cloud, "key-a")

            bound = manager._find_cloud_key("key-a")
            self.assertEqual(raised.exception.status, 502)
            self.assertIn("safely stored locally", str(raised.exception))
            self.assertIsNotNone(bound)
            self.assertEqual(manager._account_path(bound["id"]).read_bytes(), data)
            cloud.begin_account_transition.assert_called_once_with("bind", accountId=bound["id"], accountKey="key-a", authSha256=hashlib.sha256(data).hexdigest(), etag='"etag"')
            cloud.clear_account_transition.assert_not_called()

    def test_recovered_bind_preserves_cloud_payload_without_replaying_delete(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            data = json.dumps(self.account_auth("acct-a", "refresh-a")).encode()
            auth_path.write_bytes(data)
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            manager.active_account()["cloud"] = {"state": "bound-local", "accountKey": "profile-key", "keyType": "opaque", "boundMachineId": "machine"}
            manager._save_manifest()
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), manager)
            cloud._state["pendingAccountOperation"] = {"operation": "bind", "accountId": "ppl-pro", "accountKey": "profile-key", "revisionId": hashlib.sha256(data).hexdigest(), "etag": '"etag"'}

            with mock.patch.object(cloud, "delete_account_payloads", return_value={"deleted": True}) as delete:
                self.assertEqual(cloud.recover_account_transition(), "bind")

            delete.assert_not_called()
            self.assertIsNone(cloud._state["pendingAccountOperation"])

    def test_recovered_precommit_bind_does_not_replay_cloud_operation(self):
        with self.account_directory() as directory:
            accounts = SimpleNamespace(lock=threading.RLock(), manifest={"accounts": []}, bind_cloud_account=mock.Mock())
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), accounts)
            cloud._state["pendingAccountOperation"] = {"operation": "bind", "accountId": "intended-slot", "accountKey": "profile-key", "revisionId": "revision", "etag": '"etag"'}

            self.assertEqual(cloud.recover_account_transition(), "bind")

            accounts.bind_cloud_account.assert_not_called()
            self.assertIsNone(cloud._state["pendingAccountOperation"])

    def test_usage_sync_identity_uses_id_token_hash_and_ignores_managed_label(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps({"tokens": {"id_token": "stable-id-token", "refresh_token": "refresh-a"}}), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), manager)
            first = cloud.usage_account_id("ppl-pro")
            manager.active_account()["label"] = "A completely different label"
            cloud._usage_account_ids.clear()

            self.assertEqual(cloud.usage_account_id("ppl-pro"), first)
            self.assertNotIn("stable-id-token", first)
            self.assertEqual(cloud.local_usage_account(first, None, None), ("ppl-pro", "A completely different label"))
            self.assertIsNone(cloud.local_usage_account("unmatched-usage-account", None, None))

    def test_cloud_bind_only_downloads_and_integrity_checks_account_file(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            state = {"version": 1, "accountKey": "key-a", "accountId": "acct-a"}
            client, box = SimpleNamespace(), SimpleNamespace()
            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", return_value=(state, b'{"tokens":{}}', '"etag"')) as download:
                result = cloud.bind_account("key-a")
            download.assert_called_once_with(client, box, "key-a")
            self.assertEqual(result, (state, b'{"tokens":{}}', '"etag"'))


    def test_cloud_release_accepts_matching_identity_on_opaque_binding_key(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            auth_data = json.dumps(self.account_auth("acct-a", "refresh-a")).encode()
            identity = auth_identity(parse_auth_bytes(auth_data))
            key = "opaque-key-from-another-system"
            client = SimpleNamespace(ensure_directories=mock.Mock(), put=mock.Mock(return_value='"etag"'))
            box = SimpleNamespace(account_key=mock.Mock(side_effect=AssertionError("binding key must not be regenerated")), encrypt=lambda _purpose, payload: payload)
            verified = {"version": 1, "accountKey": key, "accountId": "acct-a", "email": "a@example.test", "authSha256": hashlib.sha256(auth_data).hexdigest()}

            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", side_effect=(CloudError("WebDAV GET failed with HTTP 404", 502), (verified, '"etag"'))), mock.patch.object(cloud, "_cache_remote_account"):
                result = cloud.release_account(key, auth_data, identity, "Account A")

            self.assertEqual(result["accountKey"], key)

    def test_cloud_release_creates_verified_remote_copy(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            auth_data = json.dumps(self.account_auth("acct-a", "refresh-a")).encode()
            identity = auth_identity(parse_auth_bytes(auth_data))
            key = "key-a"
            client = SimpleNamespace(ensure_directories=mock.Mock(), put=mock.Mock(return_value='"etag"'))
            box = SimpleNamespace(account_key=mock.Mock(return_value=key), encrypt=lambda _purpose, payload: payload)
            verified = {"version": 1, "accountKey": key, "accountId": "acct-a", "authSha256": hashlib.sha256(auth_data).hexdigest()}

            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", side_effect=(CloudError("WebDAV GET failed with HTTP 404", 502), (verified, '"etag"'))), mock.patch.object(cloud, "_cache_remote_account") as cache:
                result = cloud.release_account(key, auth_data, identity, "Account A")

            state = json.loads(client.put.call_args.args[1])
            self.assertEqual(state["accountId"], "acct-a")
            self.assertNotIn("boundMachineId", state)
            self.assertTrue(client.put.call_args.kwargs["create"])
            cache.assert_called_once_with({key: value for key, value in state.items() if key not in {"auth", "authSize"}}, '"etag"')
            self.assertEqual(result["accountKey"], key)

    def test_cloud_api_account_key_is_deterministic_and_domain_separated(self):
        first = auth_identity({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-first"})
        second = auth_identity({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-second"})

        self.assertEqual(CloudManager.api_account_key(first), CloudManager.api_account_key(first))
        self.assertNotEqual(CloudManager.api_account_key(first), api_identity_id(first))
        self.assertNotEqual(CloudManager.api_account_key(first), CloudManager.api_account_key(second))

    def test_cloud_api_share_writes_opaque_identity_and_rejects_existing_copy(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            auth_data = json.dumps({"auth_mode": "apikey", "OPENAI_API_KEY": "sk-api"}).encode()
            identity = auth_identity(parse_auth_bytes(auth_data))
            identity_id = api_identity_id(identity)
            client = SimpleNamespace(ensure_directories=mock.Mock(), put=mock.Mock(return_value='"etag"'))
            box = SimpleNamespace(encrypt=lambda _purpose, payload: payload)
            verified = {"version": 1, "accountKey": identity_id, "accountId": None, "accountType": "api", "apiIdentityId": identity_id, "authSha256": hashlib.sha256(auth_data).hexdigest()}

            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", side_effect=(CloudError("WebDAV GET failed with HTTP 404", 502), (verified, '"etag"'))), mock.patch.object(cloud, "_cache_remote_account"):
                cloud.release_account(identity_id, auth_data, identity, "API", account_type="api", reject_existing=True)

            state = json.loads(client.put.call_args.args[1])
            self.assertEqual(state["apiIdentityId"], identity_id)
            self.assertNotIn("OPENAI_API_KEY", json.dumps(state))
            self.assertNotIn("boundMachineId", state)

            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", return_value=(state, auth_data, '"etag"')):
                with self.assertRaises(CloudError) as raised:
                    cloud.release_account(identity_id, auth_data, identity, "API", account_type="api", reject_existing=True)

            self.assertEqual(raised.exception.status, 409)
            self.assertIn("already shared", str(raised.exception))

    def test_api_share_identity_scan_removes_stale_remote_cache_entries(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            cloud._state["remote"]["accounts"]["deleted-api"] = {"etag": '"old"', "state": {"accountKey": "deleted-api", "accountType": "api", "_apiIdentityId": "old"}}

            with mock.patch.object(cloud, "list_accounts", return_value=[]):
                self.assertEqual(cloud.find_remote_api_accounts("wanted"), [])

            self.assertEqual(cloud.cached_remote_accounts(), [])

    def test_cloud_release_accepts_empty_opaque_account(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            client = SimpleNamespace(ensure_directories=mock.Mock(), put=mock.Mock(return_value='"etag"'))
            box = SimpleNamespace(account_key=mock.Mock(), encrypt=lambda _purpose, payload: payload)
            verified = {"version": 1, "accountKey": "placeholder-key", "keyType": "opaque", "accountId": None, "ready": False, "authSha256": hashlib.sha256(b"{}").hexdigest()}

            with mock.patch.object(cloud, "_connection", return_value=(client, box)), mock.patch.object(cloud, "_account_with", side_effect=(CloudError("WebDAV GET failed with HTTP 404", 502), (verified, '"etag"'))), mock.patch.object(cloud, "_cache_remote_account"):
                result = cloud.release_account("placeholder-key", b"{}", {"accountId": None, "email": None}, "Empty", ready=False)

            self.assertFalse(result["ready"])
            self.assertEqual(result["keyType"], "opaque")

    def test_recovered_release_finalizes_only_matching_verified_remote_revision(self):
        with self.account_directory() as directory:
            accounts = SimpleNamespace(lock=threading.RLock(), manifest={"accounts": []}, finalize_recovered_release=mock.Mock(), rollback_recovered_release=mock.Mock())
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), accounts)
            data = b"released-auth"
            revision = hashlib.sha256(data).hexdigest()
            cloud._state["pendingAccountOperation"] = {"operation": "release", "accountId": "local-a", "accountKey": "key-a", "revisionId": revision}

            with mock.patch.object(cloud, "bind_account", return_value=({"revisionId": revision}, data, '"etag"')):
                result = cloud.recover_account_transition()

            self.assertEqual(result, "release")
            accounts.finalize_recovered_release.assert_called_once_with("local-a")
            accounts.rollback_recovered_release.assert_not_called()

    def test_account_release_removes_local_after_direct_upload(self):
        with self.account_directory() as directory:
            auth_path = directory / "auth.json"
            auth_path.write_text(json.dumps(self.account_auth("acct-a", "refresh-a")), encoding="utf-8")
            manager = AccountManager(auth_path, root=Path(auth_path).parent / "accounts")
            second_id = manager.create_account("Second")["activeAccountId"]
            auth_path.write_text(json.dumps(self.account_auth("acct-b", "refresh-b")), encoding="utf-8")
            manager.status()
            manager._find("ppl-pro")["cloud"] = {"state": "bound-local", "accountKey": "key-a", "boundMachineId": "machine"}
            manager.manifest["cloudBindingEnabled"] = True
            manager._save_manifest()

            def release_while_local_exists(*_args, **_kwargs):
                self.assertTrue(auth_path.exists())
                self.assertTrue((manager.root / "ppl-pro" / "auth.json").exists())
                return {}

            cloud = SimpleNamespace(begin_account_transition=mock.Mock(), clear_account_transition=mock.Mock(), release_account=mock.Mock(side_effect=release_while_local_exists))

            status = manager.release_cloud_account(cloud, "ppl-pro")

            self.assertEqual([account["id"] for account in status["items"]], [second_id])
            self.assertTrue(auth_path.exists())

    def test_automatic_usage_period_is_thirty_minutes(self):
        self.assertEqual(AUTO_FETCH_INTERVAL_SECONDS, 60 * 60)
        self.assertEqual(USAGE_SYNC_INTERVAL_SECONDS, 30 * 60)

    def test_usage_auto_sync_retries_failure_after_thirty_seconds(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            self.addCleanup(cloud.operation_queue.close)
            cloud._config["webdav"].update({"enabled": True, "usageDataAutoSync": True})
            cloud.configure_usage_sync(SimpleNamespace(buffer_status=lambda: {"nextUploadAt": 0}))
            cloud._next_usage_fetch_at = 0
            with mock.patch.object(cloud, "sync_usage_data", side_effect=CloudError("offline")) as sync:
                self.assertFalse(cloud._auto_usage_sync_if_due(0))
                self.assertEqual(cloud._next_usage_upload_retry_at, 30)
                self.assertFalse(cloud._auto_usage_sync_if_due(29))
                self.assertFalse(cloud._auto_usage_sync_if_due(30))
                self.assertEqual(cloud._next_usage_upload_retry_at, 90)
            self.assertEqual(sync.call_count, 2)

    def test_usage_sync_schedule_checks_buffer_at_startup(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            self.addCleanup(cloud.operation_queue.close)
            cloud._state["usage"].update({"lastSuccessAt": "2030-01-01T00:00:00Z", "lastAttemptAt": "2030-01-01T00:30:00Z"})
            with mock.patch("monitor_cloud.time.monotonic", return_value=1000):
                cloud.configure_usage_sync(SimpleNamespace(buffer_status=lambda: {"nextUploadAt": 0}))
            self.assertEqual(cloud._next_usage_sync_at, 1000)
            self.assertEqual(cloud._next_usage_fetch_at, 1000)
            self.assertEqual(cloud._next_usage_upload_retry_at, 0)

    def test_usage_sync_records_attempt_before_failure(self):
        with self.account_directory() as directory:
            cloud = CloudManager(directory / "private", self.skill_manager(directory / "codex", directory / "private", directory / "gemini"), None)
            cloud._usage_data = object()
            with mock.patch.object(cloud, "_connection", side_effect=CloudError("offline")):
                with self.assertRaises(CloudError):
                    cloud.sync_usage_data()

            self.assertIsNotNone(cloud._state["usage"]["lastAttemptAt"])
            self.assertIsNone(cloud._state["usage"]["lastSuccessAt"])

    def test_raw_ledger_operation_validation(self):
        base = {"schemaVersion": 2, "recordType": "usage", "eventId": "s:1", "sessionId": "s", "occurredAt": "2030-01-01T00:00:00Z", "rawModel": "m", "billingModel": "m", "serviceTier": "default", "tokens": monitor_common.empty_token_totals(), "cost": monitor_common.empty_cost_totals() | {"totalCostUsd": 1}}
        first = monitor_usage_sync.add_record_provenance("tokenLedger", base | {"accountSlotId": "a"}, "machine-a", "v3:usage-a")
        second = monitor_usage_sync.add_record_provenance("tokenLedger", base | {"accountSlotId": "b"}, "machine-b", "v3:usage-a")
        self.assertEqual(monitor_usage_sync.record_key("tokenLedger", first), monitor_usage_sync.record_key("tokenLedger", second))
        operation = {"action": "upsert", "key": monitor_usage_sync.record_key("tokenLedger", first), "record": {"kind": "tokenLedger", "row": first}}
        monitor_usage_sync.validate_sync_operation(operation)
        with self.assertRaises(ValueError):
            monitor_usage_sync.validate_sync_operation(operation | {"record": {"kind": "token", "row": first}})


def sample(checked_at, five_hour=None, seven_day=None, five_hour_reset=None, seven_day_reset=None):
    token_usage = {"totals": empty_token_totals()}
    windows = {}
    if five_hour is not None:
        windows["5h"] = {"usedPercent": five_hour, "resetAt": five_hour_reset, "path": "$.rate_limit.primary_window"}
    if seven_day is not None:
        windows["7d"] = {"usedPercent": seven_day, "resetAt": seven_day_reset, "path": "$.rate_limit.secondary_window"}
    return {"checkedAt": checked_at, "windows": windows, "errors": {}, "tokenUsage": token_usage, "tokenDelta": empty_token_totals()}


def event_sample(checked_at, five_hour=None, seven_day=None, cost=0, plan="unknown", five_hour_reset=None, seven_day_reset=None):
    row = sample(checked_at, five_hour=five_hour, seven_day=seven_day, five_hour_reset=five_hour_reset, seven_day_reset=seven_day_reset)
    for window in row["windows"].values():
        window["plan"] = plan
        window["planMultiplier"] = {"plus": 1.0, "pro_lite": 5.0, "pro": 10.0, "unknown": 1.0}[plan]
    row["cost"] = {"inputCostUsd": 0, "cachedInputCostUsd": 0, "outputCostUsd": 0, "totalCostUsd": cost}
    return row


def remote_identity(user_id, account_id=None, email=None, plan_type="plus"):
    return {"user_id": user_id, "account_id": account_id or user_id, "email": email or f"{user_id}@example.test", "plan_type": plan_type}


if __name__ == "__main__":
    unittest.main()
