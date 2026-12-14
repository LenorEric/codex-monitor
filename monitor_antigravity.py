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
from monitor_common import DEFAULT_RETRY_LIMIT, REQUEST_RETRY_DELAY_SECONDS, SESSION_REFRESH_FAILURE_RETRY_SECONDS, SESSION_REFRESH_MAX_ATTEMPTS, now_iso, parse_timestamp
from monitor_refresh_prompts import next_refresh_prompt


ACCOUNT_PREFIX = "v3:antigravity:"
WINDOW_IDS = {"gemini-5h": "5h", "gemini-weekly": "7d"}
WINDOW_SECONDS = {"5h": 18000, "7d": 604800}
AUTHENTICATED = re.compile(rb"\bOAuth: authenticated successfully as ([^\s@,]+@[^\s@,]+)\s*$", re.M)
NETWORK_FAILURE = re.compile(
    rb":\s*(?:unexpected )?eof\b"
    rb"|\bunexpected\s+eof\b"
    rb"|eof occurred in violation of protocol"
    rb"|timed?\s*out|\btimeout\b|deadline exceeded"
    rb"|connection (?:refused|reset|aborted|closed)"
    rb"|no such host|network is unreachable|temporary failure in name resolution|broken pipe"
    rb"|proxyconnect|bad gateway|gateway timeout|service unavailable"
    rb"|\b(?:tls|ssl)\b[^.\r\n]{0,60}(?:handshake|eof|reset|aborted|closed|timeout|timed?\s*out|failure|error)"
    rb"|remote error:\s*tls"
    rb"|dial tcp\b|wsarecv|wsasend|forcibly closed|no route to host|host is unreachable"
    rb"|server closed idle connection|http2:\s*client connection lost|code\s*=\s*unavailable\b",
    re.I,
)
TIMEOUT = 35
RESET_DELAY = 60
UNSTARTED_RESET_AGE_SECONDS = 365 * 86400
TRANSCRIPT_SCAN_SECONDS = 2
ACTIVITY_HOLD_SECONDS = 120
STATE_KEY = "antigravityQuota"


class AntigravityError(RuntimeError):
    pass


class AntigravityNetworkError(AntigravityError):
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
            if not label or bucket.get("disabled"):
                continue
            reset = parse_timestamp(bucket.get("reset_time"))
            used = (1 - fraction) * 100 if type(fraction) in {int, float} and 0 <= fraction <= 1 else None
            if used is not None or reset is not None:
                windows[label] = {"usedPercent": used, "resetAt": reset, "plan": "unknown"}
    return windows


def reset_needs_start(reset_at, now):
    return reset_at is not None and reset_at < now - UNSTARTED_RESET_AGE_SECONDS


def window_needs_refresh(window, now):
    return window.get("usedPercent") == 0 and reset_needs_start(window.get("resetAt"), now)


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


def transcript_stamps(gemini_home):
    stamps = {}
    for app in ("antigravity", "antigravity-cli"):
        for path in (gemini_home / app / "brain").glob("*/.system_generated/logs/transcript.jsonl"):
            try:
                stat = path.stat()
            except OSError:
                continue
            stamps[path] = stat.st_mtime_ns, stat.st_size
    return stamps


def _is_network_failure(stderr, stdout, log):
    if NETWORK_FAILURE.search(stderr) or NETWORK_FAILURE.search(stdout):
        return True
    try:
        with log.open("rb") as stream:
            return bool(NETWORK_FAILURE.search(stream.read(1024 * 1024)))
    except OSError:
        return False


def read_quota(executable):
    with tempfile.TemporaryDirectory(prefix="monitor-agy-", ignore_cleanup_errors=True) as directory:
        log = Path(directory) / "agy.log"
        try:
            result = subprocess.run([executable, "--log-file", str(log), "usage", "--json"], cwd=directory, env=cli_environment(),
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=TIMEOUT)
        except subprocess.TimeoutExpired as exc:
            raise AntigravityNetworkError("Antigravity quota query timed out.") from exc
        if result.returncode:
            if _is_network_failure(result.stderr, result.stdout, log):
                raise AntigravityNetworkError("Antigravity quota query failed due to a network error.")
            raise AntigravityError("Antigravity quota query failed. Check that agy 1.5.22 or newer is signed in to a Google subscription account.")
        if not (account_id := account_id_from_log(log)):
            raise AntigravityError("Could not verify the Google account for this quota query.")
        return account_id, quota_windows(json.loads(result.stdout))


def poll_quota(executable, stopping):
    for attempt in range(DEFAULT_RETRY_LIMIT + 1):
        try:
            return read_quota(executable)
        except AntigravityNetworkError:
            if attempt == DEFAULT_RETRY_LIMIT or stopping.wait(REQUEST_RETRY_DELAY_SECONDS):
                raise


def wake_window(executable, expected_account, claim, stopping, ignore_conversation):
    settings = {"agentMode": "", "toolPermission": "strict", "useG1Credits": False,
                "permissions": {"deny": [f"{action}(*)" for action in ("read_file", "write_file", "read_url", "execute_url", "download_url", "command", "unsandboxed", "mcp")]}}
    with tempfile.TemporaryDirectory(prefix="monitor-agy-", ignore_cleanup_errors=True) as directory:
        log = Path(directory) / "agy.log"
        with tempfile.TemporaryFile() as output, subprocess.Popen(
            [executable, "--log-file", str(log), "--input-format", "stream-json", "--output-format", "stream-json",
             "--model", "gemini-4-hydrogen-low", "--settings", json.dumps(settings)], cwd=directory, env=cli_environment(),
            stdin=subprocess.PIPE, stdout=output, stderr=subprocess.DEVNULL,
        ) as proc:
            deadline = time.monotonic() + TIMEOUT
            try:
                while not stopping.is_set() and proc.poll() is None and time.monotonic() < deadline:
                    if identity := account_id_from_log(log):
                        if identity != expected_account or not claim():
                            return False
                        prompt = {"event": "user", "message": {"content": next_refresh_prompt()}}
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
                    proc.wait()
                output.seek(0)
                for line in output:
                    try:
                        event = json.loads(line)
                        conversation = event.get("conversation_id") or (event.get("result") or {}).get("conversation_id")
                    except (ValueError, AttributeError):
                        continue
                    if isinstance(conversation, str) and conversation:
                        ignore_conversation(conversation)


class AntigravityQuota:
    def __init__(self, store, lock, signal):
        self.store, self.lock, self.signal = store, lock, signal
        self.event = threading.Event()
        self.manual = False
        self.error = None
        self.refresh_status = None
        self.reset_probes = {}
        self.refresh_conversations = set()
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
        return {"activeAccountId": self.data["active"], "error": self.error, "refreshStatus": self.refresh_status,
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
            profile = self.data["profiles"].setdefault(account, {"sessionRefresh": normalize_session_refresh(None), "boundaries": {}})
            attempts = profile.setdefault("refreshAttempts", {})
            if self.data["active"] != account:
                self.refresh_status = None
            self.data["active"] = account
            pending = []
            visible_windows = {}
            for label, window in windows.items():
                reset = window["resetAt"]
                if reset_needs_start(reset, now):
                    if window_needs_refresh(window, now):
                        pending.append(label)
                    window = window | {"resetAt": None}
                elif reset is not None and reset > now:
                    profile["boundaries"][label] = reset
                if label not in pending and reset is not None and window.get("usedPercent") is not None:
                    attempts.pop(label, None)
                visible_windows[label] = window
            checked_at = now_iso()
            if visible_windows:
                from monitor_sampling import WINDOWS
                from monitor_usage_sync import add_record_provenance
                sample = {"checkedAt": checked_at, "accountSlotId": account, "accountLabel": self.map_account(account)[1], "windows": visible_windows}
                self.store.record_quota(add_record_provenance("quota", sample, self.store.machine_id, account))
                point = self.store.quota_preprocessor.observations.get(account, {})
                with self.store.index.transaction() as db:
                    state = self.store.index.get(db, f"samplingState:local:{account}", {"windows": {}})
                for name, (label, _) in WINDOWS.items():
                    if (label in visible_windows and visible_windows[label].get("usedPercent") is not None
                            and not point.get(name, {}).get("accepted", True) and name in state.get("windows", {})):
                        visible_windows[label] = visible_windows[label] | {
                            "usedPercent": state["windows"][name]["raw"],
                            "resetAt": state["windows"][name]["resetAt"],
                        }
            profile.update(checkedAt=checked_at, windows=visible_windows, pendingResets=pending)
            self.error = None
            self.save()
            self.signal()

    def candidates(self, account, now):
        profile = self.data["profiles"].get(account, {})
        boundaries = profile.get("boundaries", {})
        pending = set(profile.get("pendingResets", []))
        for label in boundaries.keys() | pending:
            # Keep the retry budget associated with the last observed real window.
            boundary = boundaries.get(label, 0)
            options = profile["sessionRefresh"].get("fiveHour" if label == "5h" else "sevenDay", {})
            if not options.get("enabled"):
                continue
            if label not in pending and now >= boundary + WINDOW_SECONDS[label]:
                continue
            due = now if label in pending else boundary + RESET_DELAY
            attempt = profile.get("refreshAttempts", {}).get(label, {})
            if attempt.get("boundary") == boundary:
                due = max(due, attempt.get("retryAt", 0))
            ranges = options.get("windowsUtc") or []
            if ranges:
                midnight = now - now % 86400
                blocks = [(midnight + day + int(start[:2]) * 3600 + int(start[3:]) * 60,
                           midnight + day + int(end[:2]) * 3600 + int(end[3:]) * 60)
                          for day in (0, 86400) for start, end in ((item["start"], item["end"]) for item in ranges)]
                due = min((max(now, due, start) for start, end in blocks if max(now, due, start) < end), default=due)
            yield label, boundary, due

    def refresh(self, executable, account, windows, stopping):
        while not stopping.is_set():
            with self.lock:
                now = time.time()
                due = {label: boundary for label, boundary, scheduled in self.candidates(account, now)
                       if scheduled <= now and window_needs_refresh(windows.get(label, {}), now)}
            if not due:
                return

            claimed = {}

            def claim():
                with self.lock:
                    now = time.time()
                    if stopping.is_set() or self.data["active"] != account:
                        return False
                    valid = {label: boundary for label, boundary, scheduled in self.candidates(account, now) if scheduled <= now and due.get(label) == boundary}
                    if not valid:
                        return False
                    attempts = self.data["profiles"][account].setdefault("refreshAttempts", {})
                    for label, boundary in valid.items():
                        previous = attempts.get(label, {})
                        continuing = previous.get("boundary") == boundary and not previous.get("retryAt")
                        count = (previous["count"] if continuing else 0) + 1
                        retry_at = now + SESSION_REFRESH_FAILURE_RETRY_SECONDS if count >= SESSION_REFRESH_MAX_ATTEMPTS else 0
                        attempts[label] = {"boundary": boundary, "count": count, "retryAt": retry_at}
                        if retry_at:
                            self.reset_probes.pop((account, label), None)
                    self.refresh_status = "Starting the Gemini quota window…"
                    self.save()
                    claimed.update(valid)
                    self.signal()
                    return True

            try:
                wake_window(executable, account, claim, stopping, self.refresh_conversations.add)
            except (OSError, subprocess.SubprocessError, ValueError):
                if not claimed:
                    raise
            if not claimed or stopping.is_set():
                return
            observed_account, windows = poll_quota(executable, stopping)
            checked_at = time.time()
            self.accept(observed_account, windows, checked_at)
            if observed_account != account:
                return
            with self.lock:
                still_pending = [label for label in claimed if window_needs_refresh(windows.get(label, {}), checked_at)]
                unknown = any(windows.get(label, {}).get(key) is None for label in claimed for key in ("usedPercent", "resetAt"))
                attempts = self.data["profiles"][account]["refreshAttempts"]
                cooling = [label for label in still_pending if attempts[label]["retryAt"]]
                if cooling:
                    for label in cooling:
                        attempts[label]["retryAt"] = checked_at + SESSION_REFRESH_FAILURE_RETRY_SECONDS
                    self.save()
                    self.refresh_status = f"Gemini quota window still needs a restart after {SESSION_REFRESH_MAX_ATTEMPTS} attempts. Retrying after the cooldown."
                elif still_pending:
                    self.refresh_status = "Gemini quota window still needs a restart."
                elif unknown:
                    self.refresh_status = "Gemini quota window restart could not be confirmed."
                else:
                    self.refresh_status = "Gemini quota window no longer needs a restart."
                self.signal()

    def run(self, stopping, idle_interval, active_interval):
        gemini_home = Path.home() / ".gemini"
        previous_transcripts = transcript_stamps(gemini_home)
        scan_at = time.monotonic() + TRANSCRIPT_SCAN_SECONDS
        last_poll = -float("inf")
        last_activity = -float("inf")
        network_failed = False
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
            if monotonic >= scan_at:
                transcripts = transcript_stamps(gemini_home)
                if any(previous_transcripts.get(path) != stamp and path.parents[2].name not in self.refresh_conversations
                       for path, stamp in transcripts.items()):
                    last_activity = monotonic
                previous_transcripts = transcripts
                scan_at = monotonic + TRANSCRIPT_SCAN_SECONDS
            period = active_interval if monotonic < last_activity + ACTIVITY_HOLD_SECONDS or network_failed else idle_interval
            due = last_poll + period
            if not manual and monotonic < due and now < reset_at:
                self.event.wait(min(due - monotonic, reset_at - now, scan_at - monotonic))
                continue
            # A stale reset triggers one extra query. Regular samples can still confirm it.
            self.reset_probes.update({(active, label): boundary for label, boundary, due in pending if due <= now})
            try:
                executable = find_agy()
                account, windows = poll_quota(executable, stopping)
                network_failed = False
                if not stopping.is_set():
                    self.accept(account, windows, time.time())
                    self.refresh(executable, account, windows, stopping)
            except (AntigravityError, OSError, subprocess.SubprocessError, ValueError, TypeError, AttributeError, OverflowError) as exc:
                network_failed = isinstance(exc, AntigravityNetworkError)
                with self.lock:
                    self.error = str(exc) if isinstance(exc, AntigravityError) else "Antigravity quota or refresh request failed."
                    if self.refresh_status == "Starting the Gemini quota window…":
                        self.refresh_status = "Gemini quota window restart could not be confirmed."
                    self.signal()
            finally:
                last_poll = time.monotonic()
