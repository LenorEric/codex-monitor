import json
import threading
import time
import uuid

from monitor_accounts import AccountError, auth_fingerprint, parse_auth_bytes
from monitor_common import (
    DEFAULT_REQUEST_TIMEOUT_SECONDS, USAGE_ENDPOINT, UsageError, UsageHttpError, auth_account_id, console_log,
    parse_timestamp, refresh_access_token, request_json, resets_match, write_json,
)
from monitor_quota import compact_quota

BANKED_RESETS_ENDPOINT = USAGE_ENDPOINT.rsplit("/", 1)[0] + "/rate-limit-reset-credits"
QUIET_SECONDS = 15 * 60
EXPIRING_SECONDS = 60 * 60
FINAL_SECONDS = 5 * 60
MAX_SAMPLE_GAP = 4 * 60
WEEK_SECONDS = 7 * 24 * 60 * 60


def read_credits(payload):
    if not isinstance(payload, dict) or type(payload.get("available_count")) is not int or payload["available_count"] < 0:
        raise UsageError("Invalid banked reset count")
    rows = payload.get("credits")
    if not isinstance(rows, list):
        raise UsageError("Invalid banked reset list")
    credits = {}
    full_ids = []
    for row in rows:
        if not isinstance(row, dict):
            raise UsageError("Invalid banked reset entry")
        if row.get("status") == "available" and row.get("reset_type") == "codex_rate_limits":
            credit_id, expires_at = row.get("id"), row.get("expires_at")
            if not isinstance(credit_id, str) or not credit_id or (expires_at is not None and type(expires_at) not in (str, int, float)):
                raise UsageError("Invalid banked reset details")
            expires = parse_timestamp(expires_at)
            if expires_at is not None and expires is None:
                raise UsageError("Invalid banked reset expiry")
            if expires is not None:
                credits[credit_id] = expires
                if isinstance(row.get("title"), str) and "Full" in row["title"]:
                    full_ids.append(credit_id)
    return (credits, full_ids) if payload["available_count"] else ({}, [])


class BankedResets:
    def __init__(self, state, path, clock=time.time):
        self.state, self.path, self.clock = state, path, clock
        self.accounts = state.accounts
        self.event = threading.Event()
        self.observations = {}
        try:
            self.records = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(self.records, dict) or any(not isinstance(value, dict) for value in self.records.values()):
                raise ValueError("Invalid banked reset state")
        except FileNotFoundError:
            self.records = {}
        except (OSError, ValueError):
            console_log("Could not load banked reset settings. Auto reset is off.", level="error")
            self.records = {}

    def enabled(self, identity):
        with self.accounts.lock:
            return self.records.get(identity, {}).get("enabled") is True

    def full_reset_expiries(self):
        with self.accounts.lock:
            now = self.clock()
            result = {}
            for profile in self._profiles():
                identity = self._eligible_identity(profile)
                if not identity or identity in result:
                    continue
                record = self.records.get(identity, {})
                credits = record.get("credits", {})
                if expiries := sorted({credits[credit] for credit in record.get("fullResetCreditIds", []) if credits.get(credit, 0) > now}):
                    result[identity] = expiries
            return result

    def _save(self, identity, record):
        records = self.records | {identity: record}
        write_json(self.path, records)
        self.records = records

    def _profiles(self):
        manifest = self.accounts.manifest
        order = {slot: index for index, slot in enumerate(manifest.get("slotOrder", []))}
        return sorted(manifest["accounts"], key=lambda profile: (profile["id"] != manifest.get("activeAccountId"), order.get(profile["id"], len(order))))

    def _identity(self, profile):
        if profile and profile.get("ready") and profile.get("accountType") != "api" and (profile.get("identity") or {}).get("accountId"):
            return self.state.cloud.usage_account_id(profile["id"])
        return None

    def _eligible_identity(self, profile):
        if profile and not self.state.cloud.account_transition_targets(profile["id"]):
            return self._identity(profile)
        return None

    def configure(self, slot, enabled):
        if type(enabled) is not bool:
            raise AccountError("Auto reset enabled must be a boolean", 400)
        with self.accounts.lock:
            profile = self.accounts._find(slot)
            identity = self._identity(profile)
            if identity is None:
                raise AccountError("Auto reset requires a signed-in OpenAI account", 409)
            self._save(identity, self.records.get(identity, {}) | {"enabled": enabled})
            if not enabled:
                self.observations.pop(identity, None)
        self.event.set()
        return {"enabled": enabled}

    def _headers(self, slot, identity, *, force_refresh=False, require_enabled=True):
        # Serialize credential refresh with switches and validate both the slot and live login.
        with self.accounts.lock:
            profile = self.accounts._find(slot)
            if self._eligible_identity(profile) != identity or (require_enabled and not self.enabled(identity)):
                raise UsageError("Account changed")
            path = self.accounts.auth_path if slot == self.accounts.manifest.get("activeAccountId") else self.accounts._account_path(slot)
            data = path.read_bytes()
            auth = parse_auth_bytes(data)
            account_id = auth_account_id(auth)
            if not account_id or account_id != profile["identity"]["accountId"]:
                raise UsageError("Credential identity changed")
            fingerprint = auth_fingerprint(data)

            def commit():
                nonlocal fingerprint
                updated = (json.dumps(auth, indent=2) + "\n").encode("utf-8")
                if not self.accounts.commit_polled_credentials(slot, fingerprint, updated):
                    raise UsageError("Credential changed during refresh")
                fingerprint = auth_fingerprint(updated)

            token = refresh_access_token(auth, self.state.opener, None, DEFAULT_REQUEST_TIMEOUT_SECONDS, 0, refreshed_callback=commit, force_refresh=force_refresh)
            return {"Authorization": f"Bearer {token}", "ChatGPT-Account-Id": account_id, "Accept": "application/json", "User-Agent": "codex-cli"}, fingerprint

    def _request(self, method, url, headers, body=None):
        return request_json(self.state.opener, method, url, headers, body, retries=0, retry_network_errors_forever=False)[1]

    def _poll(self, identity, slot, label):
        try:
            with self.accounts.lock:
                force_refresh = self.records.get(identity, {}).get("forceRefresh", False)
            headers, _ = self._headers(slot, identity, force_refresh=force_refresh, require_enabled=False)
            credits, full_ids = read_credits(self._request("GET", BANKED_RESETS_ENDPOINT, headers))
        except (UsageError, OSError, ValueError) as exc:
            with self.accounts.lock:
                if self._eligible_identity(self.accounts._find(slot)) != identity:
                    return
                record = self.records.get(identity, {})
                failures = record.get("failures", 0) + 1
                self._save(identity, record | {"failures": failures % 3, "nextPoll": self.clock() + (15 if failures < 3 else 12 * 3600),
                                             "forceRefresh": isinstance(exc, UsageHttpError) and exc.is_expired_token()})
            if failures == 3:
                console_log(f"Banked reset reads failed for {label!r} after three attempts.", level="warning")
            return
        with self.accounts.lock:
            if self._eligible_identity(self.accounts._find(slot)) != identity:
                return
            now = self.clock()
            record = self.records.get(identity, {})
            attempts = {key: value for key, value in record.get("attempts", {}).items() if value["expires"] > now}
            self._save(identity, record | {"lastSuccess": now, "nextPoll": now + 24 * 3600, "failures": 0, "forceRefresh": False,
                                         "credits": credits, "fullResetCreditIds": full_ids, "attempts": attempts})

    def observe(self, identity, windows, checked_at):
        with self.accounts.lock:
            if not self.enabled(identity) or not checked_at:
                return
            weekly = windows.get("7d") or {}
            label = "7d" if (windows.get("5h") or {}).get("unavailable") else "5h"
            tracked = windows.get(label) or {}
            previous = self.observations.get(identity)
            if previous and previous["at"] >= checked_at:
                return
            marker = (label, tracked.get("usedPercent"), tracked.get("resetAt"))
            valid = weekly.get("usedPercent") is not None and tracked.get("usedPercent") is not None
            if not valid:
                self.observations.pop(identity, None)
            else:
                unchanged = previous and checked_at - previous["at"] <= MAX_SAMPLE_GAP and previous["marker"][:2] == marker[:2] and resets_match(previous["marker"][2], marker[2])
                self.observations[identity] = {"at": checked_at, "since": previous["since"] if unchanged else checked_at, "weekly": weekly, "marker": marker}
        self.event.set()

    @staticmethod
    def _ahead(window, now):
        reset = parse_timestamp(window.get("resetAt"))
        used = window.get("usedPercent")
        return reset is not None and reset > now and used is not None and used > max(0, (1 - (reset - now) / WEEK_SECONDS) * 100)

    def _candidate(self, identity, now):
        observation = self.observations.get(identity)
        if not observation or not 0 <= now - observation["at"] <= MAX_SAMPLE_GAP or not self._ahead(observation["weekly"], now):
            return None, None
        record = self.records[identity]
        for credit, expires in sorted(record.get("credits", {}).items(), key=lambda item: item[1]):
            if expires <= now:
                continue
            attempt = record.get("attempts", {}).get(credit, {})
            if attempt.get("done") or attempt.get("declined") == list(observation["marker"]) + [observation["weekly"]["usedPercent"], observation["weekly"]["resetAt"]]:
                continue
            due = max(expires - EXPIRING_SECONDS, min(expires - FINAL_SECONDS, observation["since"] + QUIET_SECONDS), attempt.get("retryAt", 0))
            return (credit, expires) if due <= now else None, due
        return None, None

    def _redeem(self, identity, slot, label, credit, expires):
        try:
            headers, fingerprint = self._headers(slot, identity)
            compact = compact_quota(self._request("GET", USAGE_ENDPOINT, headers))
        except (UsageError, OSError, ValueError):
            # Wait for another quota observation before attempting another preflight.
            with self.accounts.lock:
                self.observations.pop(identity, None)
            return
        now = self.clock()
        windows = {name: {"usedPercent": row["values"].get("used_percent"), "resetAt": row["values"].get("reset_at"),
                          "unavailable": compact["complete"] and bool(row.get("unavailable"))} for name, row in compact["windows"].items()}
        with self.accounts.lock:
            profile = self.accounts._find(slot)
            path = self.accounts.auth_path if slot == self.accounts.manifest.get("activeAccountId") else self.accounts._account_path(slot)
            if (self._identity(profile) != identity or not self.enabled(identity) or self.state.stop_event.is_set()
                    or self.state.cloud.account_transition_targets(slot) or auth_fingerprint(path.read_bytes()) != fingerprint):
                return
            self.observe(identity, windows, now)
            if not self._ahead(windows["7d"], self.clock()) or self._candidate(identity, self.clock())[0] != (credit, expires):
                return
            record = self.records[identity]
            attempts = dict(record.get("attempts", {}))
            attempt = attempts.get(credit, {})
            count = attempt.get("count", 0) + 1
            key = attempt.get("key") or str(uuid.uuid4())
            pending = {"key": key, "count": count, "expires": expires, "retryAt": now + 15, "done": count >= 2}
            attempts[credit] = pending
            self._save(identity, record | {"attempts": attempts})
            if self.clock() >= expires or self.state.stop_event.is_set():
                return
            try:
                response = self._request("POST", BANKED_RESETS_ENDPOINT + "/consume", headers, {"credit_id": credit, "redeem_request_id": key})
                outcome = response.get("code") if isinstance(response, dict) else None
            except (UsageError, OSError):
                outcome = None
            if outcome in ("reset", "already_redeemed", "no_credit"):
                attempts[credit] = pending | {"done": True}
                self._save(identity, record | {"attempts": attempts, "credits": {item: expiry for item, expiry in record["credits"].items() if item != credit}})
            elif outcome == "nothing_to_reset":
                observation = self.observations[identity]
                attempts[credit] = {"expires": expires, "declined": list(observation["marker"]) + [windows["7d"]["usedPercent"], windows["7d"]["resetAt"]]}
                self._save(identity, record | {"attempts": attempts})
            if outcome in ("reset", "already_redeemed"):
                self.observations.pop(identity, None)
        if outcome in ("reset", "already_redeemed"):
            console_log(f"Banked reset applied for {label!r}.")
            self.state.refresh_quota_after_banked_reset(identity)
        elif outcome is None:
            console_log(f"Banked reset outcome could not be confirmed for {label!r}.", level="warning")

    def tick(self):
        with self.accounts.lock:
            profiles = {}
            for profile in self._profiles():
                identity = self._eligible_identity(profile)
                if identity:
                    profiles.setdefault(identity, (profile["id"], profile["label"]))
            now = self.clock()
            candidates = [(identity, self._candidate(identity, now)) for identity in profiles if self.enabled(identity)]
            poll_times = {identity: self.records.get(identity, {}).get("nextPoll", 0) for identity in profiles}
        due_credits = [(candidate[1], identity, candidate[0]) for identity, (candidate, _) in candidates if candidate]
        if due_credits:
            expires, identity, credit = min(due_credits)
            self._redeem(identity, *profiles[identity], credit, expires)
            return 0
        identity = min(poll_times, key=poll_times.get, default=None)
        if identity is not None and poll_times[identity] <= now:
            self._poll(identity, *profiles[identity])
            return 0
        deadlines = [due for _, (_, due) in candidates if due is not None]
        deadlines.extend(poll_times.values())
        return max(0, min(deadlines, default=now + 30) - self.clock())

    def run(self):
        while not self.state.stop_event.is_set():
            self.event.clear()
            try:
                delay = self.tick()
            except (OSError, UsageError, ValueError):
                console_log("Banked reset worker could not process account state.", level="warning")
                delay = 30
            self.event.wait(min(delay, 30))
