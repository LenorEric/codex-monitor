"""Collect Gemini subscription quota through the local Antigravity CLI."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from monitor_accounts import AccountError, normalize_session_refresh
from monitor_common import now_iso, parse_timestamp


ACCOUNT_PREFIX = "v3:antigravity:"
WINDOW_IDS = {"gemini-5h": "5h", "gemini-weekly": "7d"}
WINDOW_SECONDS = {"5h": 18000, "7d": 604800}
AUTHENTICATED = re.compile(rb"\bOAuth: authenticated successfully as ([^\s@,]+@[^\s@,]+)\s*$", re.M)
TIMEOUT = 35
RESET_DELAY = 60
STATE_KEY = "antigravityQuota"


class AntigravityError(RuntimeError):
    pass


def account_id_from_log(path):
    try:
        with path.open("rb") as stream:
            identities = {match.decode("utf-8").strip().casefold() for match in AUTHENTICATED.findall(stream.read(1024 * 1024))}
    except (OSError, UnicodeError):
        return None
    if len(identities) == 1:
        return ACCOUNT_PREFIX + hashlib.sha256(next(iter(identities)).encode()).hexdigest()
    return None


def quota_windows(result):
    command = result.get("command") or {}
    if command.get("name") not in {"usage", "quota"}:
        raise AntigravityError("Antigravity did not return quota data.")
    windows = {}
    for group in (command.get("data") or {}).get("groups") or []:
        for bucket in group.get("buckets") or []:
            label = WINDOW_IDS.get(bucket.get("id"))
            fraction = bucket.get("remaining_fraction")
            if not label or bucket.get("disabled") or type(fraction) not in {int, float} or not 0 <= fraction <= 1:
                continue
            reset = parse_timestamp(bucket.get("reset_time"))
            windows[label] = {"usedPercent": (1 - fraction) * 100, "resetAt": int(reset) if reset and reset > 0 else None, "plan": "unknown"}
    return windows


def find_agy():
    if executable := shutil.which("agy"):
        return executable
    directory = Path(os.environ.get("LOCALAPPDATA", str(Path.home() / "AppData" / "Local"))) if os.name == "nt" else Path.home()
    candidate = directory / ("agy/bin/agy.exe" if os.name == "nt" else ".local/bin/agy")
    if candidate.is_file():
        return str(candidate)
    raise AntigravityError("Antigravity CLI is unavailable. Install agy 1.5.22 or newer and sign in.")


def cli_environment():
    return os.environ | {"AGY_CLI_DISABLE_AUTO_UPDATE": "true"}


def read_quota(executable):
    with tempfile.TemporaryDirectory(prefix="monitor-agy-") as directory:
        log = Path(directory) / "agy.log"
        result = subprocess.run([executable, "--log-file", str(log), "usage", "--json"], cwd=directory, env=cli_environment(),
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=TIMEOUT)
        if result.returncode:
            raise AntigravityError("Antigravity quota query failed. Check that agy 1.5.22 or newer is signed in to a Google subscription account.")
        if not (account_id := account_id_from_log(log)):
            raise AntigravityError("Could not verify the Google account for this quota query.")
        return account_id, quota_windows(json.loads(result.stdout))


def wake_window(executable, expected_account, claim, stopping):
    settings = {"agentMode": "", "toolPermission": "strict", "useG1Credits": False,
                "permissions": {"deny": [f"{action}(*)" for action in ("read_file", "write_file", "read_url", "execute_url", "download_url", "command", "unsandboxed", "mcp")]}}
    with tempfile.TemporaryDirectory(prefix="monitor-agy-") as directory:
        log = Path(directory) / "agy.log"
        with tempfile.TemporaryFile() as output, subprocess.Popen(
            [executable, "--log-file", str(log), "--input-format", "stream-json", "--output-format", "stream-json",
             "--model", "gemini-4-hydrogen-medium", "--settings", json.dumps(settings)], cwd=directory, env=cli_environment(),
            stdin=subprocess.PIPE, stdout=output, stderr=subprocess.DEVNULL,
        ) as proc:
            deadline = time.monotonic() + TIMEOUT
            try:
                while not stopping.is_set() and proc.poll() is None and time.monotonic() < deadline:
                    if identity := account_id_from_log(log):
                        if identity != expected_account or not claim():
                            return False
                        prompt = {"event": "user", "message": {"content": "Reply with OK only. Do not use any tools."}}
                        proc.stdin.write(json.dumps(prompt).encode() + b"\n")
                        proc.stdin.close()
                        if proc.wait(timeout=TIMEOUT):
                            return False
                        output.seek(0)
                        return any(event.get("event") == "result" and (event.get("result") or {}).get("status") == "SUCCESS"
                                   for event in map(json.loads, output))
                    stopping.wait(.2)
                return False
            finally:
                if proc.poll() is None:
                    proc.kill()


class AntigravityQuota:
    def __init__(self, store, lock, signal):
        self.store, self.lock, self.signal = store, lock, signal
        self.event = threading.Event()
        self.manual = False
        self.error = None
        self.refresh_status = None
        self.reset_probes = {}
        with self.store.index.transaction() as db:
            self.data = self.store.index.get(db, STATE_KEY, {"active": None, "profiles": {}})

    def save(self):
        with self.store.index.transaction() as db:
            self.store.index.put(db, STATE_KEY, self.data)

    def map_account(self, account, slot=None, label=None):
        if not str(account).startswith(ACCOUNT_PREFIX):
            return None
        return account, self.data["profiles"].get(account, {}).get("label") or f"Gemini · {account[-8:]}"

    def snapshot(self):
        return {"activeAccountId": self.data["active"] if not self.error else None, "error": self.error, "refreshStatus": self.refresh_status,
                "accounts": [{"id": key, "label": self.map_account(key)[1], "checkedAt": value.get("checkedAt"),
                              "windows": value.get("windows", {}), "sessionRefresh": value.get("sessionRefresh")}
                             for key, value in self.data["profiles"].items()]}

    def request_poll(self):
        with self.lock:
            self.manual = True
            self.event.set()

    def configure(self, account, body):
        from monitor_canonical_store import CanonicalRepository

        with self.lock:
            if account not in self.data["profiles"]:
                raise AccountError("Gemini account has not been observed on this device.", 404)
            profile = self.data["profiles"][account].copy()
            if "label" in body:
                label = body["label"]
                if not isinstance(label, str) or not label.strip() or len(label.strip()) > 80:
                    raise AccountError("Account name must contain 1 to 80 characters.")
                profile["label"] = label.strip()
            if "sessionRefresh" in body:
                profile["sessionRefresh"] = normalize_session_refresh(body["sessionRefresh"])
            updated = self.data | {"profiles": self.data["profiles"] | {account: profile}}
            with self.store.index.transaction() as db:
                if "label" in body:
                    CanonicalRepository.rename_account(db, account, profile["label"])
                self.store.index.put(db, STATE_KEY, updated)
            self.data = updated
            self.signal()
            self.event.set()

    def accept(self, account, windows, now):
        with self.lock:
            profile = self.data["profiles"].setdefault(account, {"sessionRefresh": normalize_session_refresh(None), "boundaries": {}, "attempted": {}})
            if self.data["active"] != account:
                self.refresh_status = None
            self.data["active"] = account
            for label, window in windows.items():
                reset = window["resetAt"]
                if window["usedPercent"] > 0 and reset is not None and reset > now:
                    profile["boundaries"][label] = reset
            checked_at = now_iso()
            if windows:
                from monitor_usage_sync import add_record_provenance
                sample = {"checkedAt": checked_at, "accountSlotId": account, "accountLabel": self.map_account(account)[1], "windows": windows}
                self.store.record_quota(add_record_provenance("quota", sample, self.store.machine_id, account))
            profile.update(checkedAt=checked_at, windows=windows)
            self.error = None
            self.save()
            self.signal()

    def candidates(self, account, now):
        profile = self.data["profiles"].get(account, {})
        for label, boundary in profile.get("boundaries", {}).items():
            options = profile["sessionRefresh"].get("fiveHour" if label == "5h" else "sevenDay", {})
            if not options.get("enabled") or profile["attempted"].get(label) == boundary or now >= boundary + WINDOW_SECONDS[label]:
                continue
            due = boundary + RESET_DELAY
            ranges = options.get("windowsUtc") or []
            if ranges:
                midnight = now - now % 86400
                blocks = [(midnight + day + int(start[:2]) * 3600 + int(start[3:]) * 60,
                           midnight + day + int(end[:2]) * 3600 + int(end[3:]) * 60)
                          for day in (0, 86400) for start, end in ((item["start"], item["end"]) for item in ranges)]
                due = min((max(now, due, start) for start, end in blocks if max(now, due, start) < end), default=due)
            yield label, boundary, due

    def refresh(self, executable, account, windows, stopping):
        with self.lock:
            now = time.time()
            due = {label: boundary for label, boundary, scheduled in self.candidates(account, now)
                   if scheduled <= now and label in windows and windows[label]["usedPercent"] == 0
                   and (windows[label]["resetAt"] is None or windows[label]["resetAt"] > boundary)}
        if not due:
            return

        def claim():
            with self.lock:
                now = time.time()
                valid = {label: boundary for label, boundary, scheduled in self.candidates(account, now) if scheduled <= now and due.get(label) == boundary}
                if stopping.is_set() or self.data["active"] != account or not valid:
                    return False
                self.data["profiles"][account]["attempted"].update(valid)
                self.refresh_status = "Starting the Gemini quota window…"
                self.save()
                self.signal()
                return True

        completed = wake_window(executable, account, claim, stopping)
        if stopping.is_set():
            return
        observed_account, observed = read_quota(executable)
        self.accept(observed_account, observed, time.time())
        confirmed = completed and observed_account == account and all(
            observed.get(label, {}).get("usedPercent", 0) > 0 and (observed[label]["resetAt"] or 0) > boundary for label, boundary in due.items())
        with self.lock:
            if observed_account == account:
                self.refresh_status = "Gemini quota window restarted." if confirmed else "Gemini quota window restart could not be confirmed."
            self.signal()

    def run(self, stopping, interval):
        regular_at = 0
        while not stopping.is_set():
            with self.lock:
                self.event.clear()
                manual, self.manual = self.manual, False
                now = time.time()
                active = self.data["active"]
                pending = [(label, boundary, due) for label, boundary, due in self.candidates(active, now)
                           if self.reset_probes.get((active, label)) != boundary]
                reset_at = min((due for _, _, due in pending), default=float("inf"))
            monotonic = time.monotonic()
            if not manual and monotonic < regular_at and now < reset_at:
                self.event.wait(min(regular_at - monotonic, reset_at - now))
                continue
            if monotonic >= regular_at:
                regular_at = monotonic + interval
            # A stale reset triggers one extra query. Regular samples can still confirm it.
            self.reset_probes.update({(active, label): boundary for label, boundary, due in pending if due <= now})
            try:
                executable = find_agy()
                account, windows = read_quota(executable)
                if not stopping.is_set():
                    self.accept(account, windows, time.time())
                    self.refresh(executable, account, windows, stopping)
            except (AntigravityError, OSError, subprocess.SubprocessError, ValueError, TypeError, AttributeError, OverflowError) as exc:
                with self.lock:
                    self.error = str(exc) if isinstance(exc, AntigravityError) else "Antigravity quota or refresh request failed."
                    if self.refresh_status == "Starting the Gemini quota window…":
                        self.refresh_status = "Gemini quota window restart could not be confirmed."
                    self.signal()
