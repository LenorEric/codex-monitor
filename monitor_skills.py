#!/usr/bin/env python3

import hashlib
import json
import os
import re
import shutil
import time
import uuid
import zipfile
from copy import deepcopy
from functools import wraps
from io import BytesIO
from pathlib import Path, PurePosixPath
from threading import RLock

from monitor_accounts import atomic_write_json
from monitor_common import now_iso as _timestamp

MAX_SKILL_FILES = 10000
MAX_SKILL_BYTES = 512 * 1024 * 1024
MANIFEST_FULL_REHASH_SECONDS = 60 * 60
SAFE_SKILL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
WINDOWS_RESERVED_NAMES = {"CON", "PRN", "AUX", "NUL", *(f"COM{number}" for number in range(1, 10)), *(f"LPT{number}" for number in range(1, 10))}
WINDOWS_INVALID_CHARACTERS = set('<>:"/\\|?*')
PROJECTION_COPY_MARKER = ".codex-switch-managed-copy.json"


class SkillError(RuntimeError):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _safe_name(name: str) -> str:
    name = str(name or "")
    if name != name.strip() or name.endswith(".") or not SAFE_SKILL_NAME.fullmatch(name) or name.split(".", 1)[0].upper() in WINDOWS_RESERVED_NAMES:
        raise SkillError("Invalid skill name")
    return name


def _portable_path(value: str) -> PurePosixPath:
    path = PurePosixPath(str(value or ""))
    if path.is_absolute() or path.as_posix() != value or not path.parts or any(
        part in {"", ".", ".."} or part.endswith((" ", ".")) or part.casefold() == PROJECTION_COPY_MARKER.casefold() or part.split(".", 1)[0].upper() in WINDOWS_RESERVED_NAMES
        or any(character in WINDOWS_INVALID_CHARACTERS or ord(character) < 32 for character in part) or len(part.encode("utf-16-le")) // 2 > 255 for part in path.parts
    ):
        raise SkillError("Skill path is not portable across Windows and Linux")
    return path


def _validate_portable_names(names) -> None:
    seen = {}
    for name in names:
        _safe_name(name)
        folded = name.casefold()
        if folded in seen and seen[folded] != name:
            raise SkillError(f"Skill names collide on a case-insensitive filesystem: {seen[folded]} and {name}")
        seen[folded] = name


def _validate_portable_tree_paths(paths) -> None:
    seen, full_paths = {}, set()
    for value in paths:
        path = _portable_path(value)
        if path.as_posix() in full_paths:
            raise SkillError(f"Skill snapshot contains duplicate path: {path.as_posix()}")
        full_paths.add(path.as_posix())
        for length in range(1, len(path.parts) + 1):
            partial = PurePosixPath(*path.parts[:length]).as_posix()
            folded = partial.casefold()
            if folded in seen and seen[folded] != partial:
                raise SkillError(f"Skill paths collide on a case-insensitive filesystem: {seen[folded]} and {partial}")
            seen[folded] = partial


def _is_link(path: Path) -> bool:
    return path.is_symlink() or bool(getattr(path, "is_junction", lambda: False)())


def _unlink_directory_link(path: Path) -> None:
    os.rmdir(path) if getattr(path, "is_junction", lambda: False)() else path.unlink()


def _replace_with_retry(source: Path, target: Path) -> None:
    for attempt in range(5):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempt == 4 or os.name != "nt":
                raise
            time.sleep(0.02 * (attempt + 1))


def _tree_manifest(root: Path, *, legacy_copy: bool = False) -> list[dict]:
    root = root.resolve()
    paths = sorted((path for path in root.rglob("*") if not legacy_copy or path != root / PROJECTION_COPY_MARKER), key=lambda item: item.as_posix().lower())
    _validate_portable_tree_paths(path.relative_to(root).as_posix() for path in paths)
    rows, total = [], 0
    for path in paths:
        if _is_link(path):
            try:
                resolved = path.resolve(strict=True)
            except OSError as exc:
                raise SkillError(f"Broken link in skill: {path.relative_to(root)}") from exc
            try:
                resolved.relative_to(root)
            except ValueError as exc:
                raise SkillError(f"External link in skill: {path.relative_to(root)}") from exc
        if path.is_dir():
            continue
        if not path.is_file():
            raise SkillError(f"Unsupported entry in skill: {path.relative_to(root)}")
        data = path.read_bytes()
        total += len(data)
        if len(rows) >= MAX_SKILL_FILES or total > MAX_SKILL_BYTES:
            raise SkillError("Skill data exceeds the safety limit")
        rows.append({"path": path.relative_to(root).as_posix(), "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    if not any(row["path"] == "SKILL.md" for row in rows):
        raise SkillError("A managed skill must contain SKILL.md")
    return rows


def _copy_verified(source: Path, target: Path) -> list[dict]:
    expected = _tree_manifest(source)
    shutil.copytree(source, target, symlinks=False)
    if _tree_manifest(target) != expected:
        raise SkillError(f"Verification failed while copying {source.name}", 500)
    return expected


def _locked(method):
    @wraps(method)
    def run(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return run


def _present(path: Path) -> bool:
    return path.exists() or _is_link(path)


def _remove(path: Path) -> None:
    if _is_link(path):
        _unlink_directory_link(path)
    elif path.is_dir():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


class SkillManager:
    def __init__(self, codex_home: Path, private_root: Path | None = None, gemini_skills: Path | None = None, *, agents_skills: Path | None = None):
        self.private_root = Path(private_root) if private_root is not None else Path.home() / ".codex-switch"
        self.backup_root = self.private_root / "skills"
        self.skills_root = Path(agents_skills) if agents_skills is not None else Path.home() / ".agents" / "skills"
        self.paths = {"agents": self.skills_root, "codex": Path(codex_home) / "skills",
                      "gemini": Path(gemini_skills) if gemini_skills is not None else Path.home() / ".gemini" / "config" / "skills"}
        self.state_path = self.private_root / "skills.json"
        self.journal_path = self.private_root / "skills-transaction.json"
        self.backup_root.mkdir(parents=True, exist_ok=True)
        self.skills_root.mkdir(parents=True, exist_ok=True)
        if self.skills_root.resolve() == self.backup_root.resolve():
            raise SkillError("Installed and backup skill directories must be distinct", 409)
        self.state = self._load_state()
        self._recover()
        self._lock = RLock()
        self._errors = {}
        self._scan_cache = None
        self._manifest_cache = {}

    def _load_state(self) -> dict:
        if not self.state_path.exists():
            state = {"version": 1, "skills": {}, "deletions": {}}
            atomic_write_json(self.state_path, state)
            return state
        try:
            state = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise SkillError(f"Cannot read skill assignment state: {exc}", 500) from exc
        if not isinstance(state, dict) or state.get("version") != 1 or not isinstance(state.get("skills"), dict):
            raise SkillError("Unsupported skill assignment state", 500)
        if not isinstance(state.get("deletions", {}), dict):
            raise SkillError("Unsupported skill deletion state", 500)
        if "deletions" not in state or any(not isinstance(record, dict) or "shared" not in record for record in state["skills"].values()):
            raise SkillError("Skill assignment state requires data migration", 500)
        return state

    def _recover(self) -> None:
        if not self.journal_path.exists():
            return
        journal = json.loads(self.journal_path.read_text(encoding="utf-8"))
        committed = self.state.get("transaction") == journal["id"]
        for row in reversed(journal["changes"]):
            target, old = Path(row["target"]), Path(row["old"])
            stage = Path(row["stage"]) if row["stage"] else None
            if not committed:
                if _present(old):
                    _remove(target)
                    _replace_with_retry(old, target)
                elif not row["existed"] and stage is not None and not _present(stage):
                    _remove(target)
            _remove(old)
            if stage is not None:
                _remove(stage)
        self.journal_path.unlink()

    def _commit(self, changes: dict, state: dict) -> None:
        self._recover()
        if not changes:
            atomic_write_json(self.state_path, state)
            self.state = state
            self._scan_cache = None
            return
        # A journal protects moves across the installed folder, private store, and old app folders.
        transaction = uuid.uuid4().hex
        rows = [{"target": str(target.absolute()), "stage": str(stage.absolute()) if stage is not None else None,
                 "old": str(target.with_name(f".skill-{transaction}-{index}.old").absolute()), "existed": _present(target)}
                for index, (target, stage) in enumerate(changes.items())]
        atomic_write_json(self.journal_path, {"id": transaction, "changes": rows})
        try:
            for row in rows:
                target = Path(row["target"])
                if row["existed"]:
                    _replace_with_retry(target, Path(row["old"]))
                if row["stage"]:
                    _replace_with_retry(Path(row["stage"]), target)
            state["transaction"] = transaction
            atomic_write_json(self.state_path, state)
            self.state = state
        finally:
            self._recover()
        self._scan_cache = None

    @staticmethod
    def _stage(target: Path, changes: dict) -> Path:
        stage = target.with_name(f".skill-{uuid.uuid4().hex}.tmp")
        changes[target] = stage
        return stage

    def _cleanup(self, changes: dict) -> None:
        if not self.journal_path.exists():
            for stage in changes.values():
                if stage is not None:
                    _remove(stage)

    def _legacy_kind(self, name: str, app: str) -> str | None:
        target = self.paths[app] / name
        if _is_link(target):
            try:
                return "link" if target.resolve(strict=False) == (self.backup_root / name).resolve() else None
            except (OSError, RuntimeError):
                return None
        token = self.state["skills"].get(name, {}).get(f"{app}CopyToken")
        if token and target.is_dir():
            try:
                marker = json.loads((target / PROJECTION_COPY_MARKER).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return None
            if isinstance(marker, dict) and marker.get("token") == token:
                return "copy"
        return None

    @_locked
    def scan(self, refresh: bool = False) -> list[dict]:
        if self._scan_cache is not None and not refresh:
            return self._scan_cache
        found, visited = {}, set()
        for app, root in self.paths.items():
            if root.resolve() in visited or root.resolve() == self.backup_root.resolve() or not root.is_dir():
                continue
            visited.add(root.resolve())
            for path in root.iterdir():
                if path.name.startswith(".") or _is_link(path) or not (path / "SKILL.md").is_file():
                    continue
                if path.name in self.state["skills"]:
                    continue
                item = found.setdefault(path.name, {"name": path.name, "sources": []})
                item["sources"].append(app)
                try:
                    _safe_name(path.name)
                    _tree_manifest(path)
                except (OSError, SkillError) as exc:
                    item["error"] = str(exc)
        self._scan_cache = sorted(found.values(), key=lambda row: row["name"].lower())
        return self._scan_cache

    @staticmethod
    def _file_identity(path: Path) -> tuple:
        stat = path.stat()
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, getattr(stat, "st_ctime_ns", 0)

    def _tree_manifest_cached(self, root: Path) -> list[dict]:
        root = root.resolve()
        previous = self._manifest_cache.get(str(root), {})
        current, rows, total = {}, [], 0
        now = time.monotonic()
        paths = sorted(root.rglob("*"), key=lambda item: item.as_posix().lower())
        _validate_portable_tree_paths(path.relative_to(root).as_posix() for path in paths)
        for path in paths:
            if _is_link(path):
                try:
                    resolved = path.resolve(strict=True)
                except OSError as exc:
                    raise SkillError(f"Broken link in skill: {path.relative_to(root)}") from exc
                try:
                    resolved.relative_to(root)
                except ValueError as exc:
                    raise SkillError(f"External link in skill: {path.relative_to(root)}") from exc
            if path.is_dir():
                continue
            if not path.is_file():
                raise SkillError(f"Unsupported entry in skill: {path.relative_to(root)}")
            relative = path.relative_to(root).as_posix()
            identity = self._file_identity(path)
            cached = previous.get(relative)
            if cached and cached["identity"] == identity and now - cached["verifiedAt"] < MANIFEST_FULL_REHASH_SECONDS:
                sha256 = cached["sha256"]
                verified_at = cached["verifiedAt"]
            else:
                data = path.read_bytes()
                if self._file_identity(path) != identity:
                    raise SkillError(f"Skill changed while reading: {relative}", 409)
                sha256 = hashlib.sha256(data).hexdigest()
                verified_at = now
            total += identity[2]
            if len(rows) >= MAX_SKILL_FILES or total > MAX_SKILL_BYTES:
                raise SkillError("Skill data exceeds the safety limit")
            rows.append({"path": relative, "size": identity[2], "sha256": sha256})
            current[relative] = {"identity": identity, "sha256": sha256, "verifiedAt": verified_at}
        if not any(row["path"] == "SKILL.md" for row in rows):
            raise SkillError("A managed skill must contain SKILL.md")
        self._manifest_cache[str(root)] = current
        return rows

    def _snapshot_files(self, root: Path, manifest: list[dict]) -> dict[str, bytes]:
        root = root.resolve()
        cached = self._manifest_cache.get(str(root), {})
        files = {}
        for row in manifest:
            path = root / row["path"]
            if _is_link(path):
                try:
                    path.resolve(strict=True).relative_to(root)
                except (OSError, ValueError) as exc:
                    raise SkillError(f"Unsafe link in skill: {row['path']}", 409) from exc
            identity = self._file_identity(path)
            data = path.read_bytes()
            if self._file_identity(path) != identity or cached.get(row["path"], {}).get("identity") != identity or len(data) != row["size"] or hashlib.sha256(data).hexdigest() != row["sha256"]:
                raise SkillError(f"Skill changed while packaging: {row['path']}", 409)
            files[row["path"]] = data
        if self._tree_manifest_cached(root) != manifest:
            raise SkillError("Skill changed while packaging", 409)
        return files

    def _validate_targets(self, names) -> None:
        names = set(names)
        folded = {name.casefold() for name in names}
        existing = (path.name for root in (self.skills_root, self.backup_root) for path in root.iterdir() if path.name.casefold() in folded)
        _validate_portable_names([*sorted(names), *existing])

    @_locked
    def manage(self, names: list[str]) -> dict:
        scanned = {row["name"]: row for row in self.scan(refresh=True)}
        results = []
        for raw_name in names:
            name = _safe_name(raw_name)
            self._validate_targets([name])
            item = scanned.get(name)
            if name in self.state["skills"]:
                raise SkillError(f"Managed skill already exists: {name}", 409)
            if not item or item.get("error"):
                raise SkillError(item.get("error") if item else f"Unmanaged skill not found: {name}", 404)
            active, backup = self.skills_root / name, self.backup_root / name
            sources = [self.paths[app] / name for app in item["sources"]]
            expected = _tree_manifest(sources[0])
            if _present(active) and active not in sources:
                raise SkillError(f"Installed skill destination is occupied: {name}", 409)
            if _present(backup) and (_is_link(backup) or not backup.is_dir() or name not in self.state.get("inactiveBackups", {})):
                raise SkillError(f"Private backup destination is occupied: {name}", 409)
            state = deepcopy(self.state)
            state.get("inactiveBackups", {}).pop(name, None)
            state["skills"][name] = {"managedAt": _timestamp(), "sourceApps": item["sources"], "shared": False, "installed": True}
            changes = {}
            try:
                if active not in sources:
                    _copy_verified(sources[0], self._stage(active, changes))
                _copy_verified(sources[0], self._stage(backup, changes))
                if any(_tree_manifest(stage) != expected for stage in changes.values()):
                    raise SkillError(f"Skill changed while installing {name}", 409)
                for source in sources:
                    if _is_link(source) or _tree_manifest(source) != expected:
                        raise SkillError(f"Same-name skill copies differ or changed for {name}", 409)
                    if source != active:
                        changes[source] = None
                self._commit(changes, state)
            finally:
                self._cleanup(changes)
            results.append({"name": name, "managed": True})
        return {"results": results, **self.status()}

    @_locked
    def inventory(self, refresh_scan=False) -> tuple[dict, list[dict]]:
        return self.status(), self.scan(refresh=refresh_scan)

    @_locked
    def set_shared(self, name: str, shared: bool) -> dict:
        name = _safe_name(name)
        if name not in self._installed_names():
            raise SkillError(f"Installed managed skill not found: {name}", 404)
        state = deepcopy(self.state)
        record = state["skills"][name]
        shared = bool(shared)
        if record.get("pendingUnmanage"):
            raise SkillError("Retry Unmanage before changing sharing for this skill", 409)
        changed = bool(record["shared"]) != shared
        if changed:
            record["shared"] = shared
            if shared:
                record["clearedDeletions"] = [row["id"] for row in state["deletions"].get(name, [])]
            else:
                state["deletions"].setdefault(name, []).append({"id": uuid.uuid4().hex, "deletedAt": _timestamp()})
            self._commit({}, state)
        return {"name": name, "shared": shared, "changed": changed, **self.status()}

    @_locked
    def unmanage_local(self, name: str) -> dict | None:
        name = _safe_name(name)
        record = self.state["skills"].get(name)
        if record is None:
            raise SkillError(f"Managed skill not found: {name}", 404)
        return None if record["shared"] else self.unmanage(name)

    @_locked
    def prepare_shared_unmanage(self, name: str) -> tuple[str, bytes]:
        name = _safe_name(name)
        state = deepcopy(self.state)
        record = state["skills"].get(name)
        if not record or not record["shared"]:
            raise SkillError("The skill is no longer shared", 409)
        if not record.get("pendingUnmanage"):
            record["pendingUnmanage"] = {"id": uuid.uuid4().hex, "deletedAt": _timestamp()}
            self._commit({}, state)
        deletion = record["pendingUnmanage"]
        rows = self._merge_deletions({name: state["deletions"].get(name, [])}, {name: [deletion]})
        return deletion["id"], self._build_snapshot({}, {}, rows, {})

    @_locked
    def unmanage(self, name: str, verified_deletions: list[dict] | None = None) -> dict:
        name = _safe_name(name)
        if name not in self.state["skills"]:
            raise SkillError(f"Managed skill not found: {name}", 404)
        state = deepcopy(self.state)
        record = state["skills"].pop(name)
        if record["shared"]:
            pending = record.get("pendingUnmanage", {}).get("id")
            if not pending or not verified_deletions or all(row["id"] != pending for row in verified_deletions):
                raise SkillError("The current WebDAV deletion has not been verified", 409)
            state["deletions"] = self._merge_deletions(state["deletions"], {name: verified_deletions})
        state.setdefault("inactiveBackups", {})[name] = True
        self._commit({}, state)
        self._errors.pop(name, None)
        return {"name": name, "unmanaged": True}

    def _pending_unmanage_names(self) -> set[str]:
        return {name for name, record in self.state["skills"].items() if record.get("pendingUnmanage")}

    @_locked
    def reconcile(self) -> list[dict]:
        names = set(self.state["skills"])
        names.update(path.name for path in self.backup_root.iterdir()
                     if not path.name.startswith(".") and path.name not in self.state.get("inactiveBackups", {}) and (path / "SKILL.md").is_file())
        self._errors.clear()
        for name in sorted(names):
            changes = {}
            try:
                _safe_name(name)
                active, backup = self.skills_root / name, self.backup_root / name
                if self.state["skills"].get(name, {}).get("installed"):
                    continue
                self._validate_targets([name])
                if _is_link(backup):
                    raise SkillError("Legacy backup is a link", 409)
                expected = _tree_manifest(backup)
                if _present(active):
                    if _is_link(active) or _tree_manifest(active) != expected:
                        raise SkillError("Installed folder conflicts with legacy backup", 409)
                else:
                    _copy_verified(backup, self._stage(active, changes))
                visited = {self.skills_root.resolve(), self.backup_root.resolve()}
                for app in ("codex", "gemini"):
                    root = self.paths[app]
                    if root.resolve() in visited:
                        continue
                    visited.add(root.resolve())
                    kind = self._legacy_kind(name, app)
                    if kind == "copy":
                        copied = _tree_manifest(root / name, legacy_copy=True)
                        if copied != expected:
                            raise SkillError(f"Legacy {app} copy has different contents", 409)
                    if kind:
                        changes[root / name] = None
                state = deepcopy(self.state)
                record = state["skills"].setdefault(name, {"shared": True, "managedAt": None})
                record["installed"] = True
                for app in ("codex", "gemini"):
                    for suffix in ("", "Error", "CopyToken", "CopyManifestSha256"):
                        record.pop(app + suffix, None)
                self._commit(changes, state)
            except (OSError, SkillError) as exc:
                self._errors[name] = str(exc)
            finally:
                self._cleanup(changes)
        self._scan_cache = None
        return [{"name": name, "error": error} for name, error in self._errors.items()]

    def _installed_names(self) -> set[str]:
        return {name for name, record in self.state["skills"].items() if record.get("installed")
                and not _is_link(self.skills_root / name) and (self.skills_root / name / "SKILL.md").is_file()}

    @_locked
    def refresh_backups(self) -> None:
        for name in sorted(self._installed_names()):
            active, backup = self.skills_root / name, self.backup_root / name
            changes = {}
            try:
                if _is_link(backup):
                    raise SkillError("Backup destination is a link", 409)
                if not (backup / "SKILL.md").is_file() or self._tree_manifest_cached(active) != self._tree_manifest_cached(backup):
                    _copy_verified(active, self._stage(backup, changes))
                    self._commit(changes, deepcopy(self.state))
                self._errors.pop(name, None)
            except (OSError, SkillError) as exc:
                self._errors[name] = str(exc)
            finally:
                self._cleanup(changes)

    @_locked
    def status(self) -> dict:
        installed = self._installed_names()
        names = installed | self.state["skills"].keys() | self._errors.keys()
        pending = self._pending_unmanage_names()
        return {"version": 1, "privatePath": str(self.backup_root), "items": [
            {"name": name, "installed": name in installed, "shared": bool(self.state["skills"].get(name, {}).get("shared")),
             "unmanagePending": name in pending,
             "errors": {"skill": self._errors.get(name, "Installed managed skill is missing or invalid")} if name in self._errors or name not in installed else {}}
            for name in sorted(names, key=str.lower)]}

    @_locked
    def snapshot(self) -> bytes:
        skills = {}
        files = {}
        for item in self.status()["items"]:
            if not item["installed"]:
                continue
            skills[item["name"]] = self._tree_manifest_cached(self.skills_root / item["name"])
            files[item["name"]] = self._snapshot_files(self.skills_root / item["name"], skills[item["name"]])
        return self._build_snapshot(skills, files, self.state["deletions"], {name: record.get("clearedDeletions", []) for name, record in self.state["skills"].items() if name in skills})

    @_locked
    def skill_snapshots(self, names: set[str] | None = None) -> dict[str, bytes]:
        current = {item["name"] for item in self.status()["items"] if item["shared"] and item["installed"]}
        available = (current | self.state["deletions"].keys()) - self._pending_unmanage_names()
        if names is not None:
            available &= names
        snapshots = {}
        for name in sorted(available):
            manifest = self._tree_manifest_cached(self.skills_root / name) if name in current else None
            snapshots[name] = self._build_snapshot(
                {name: manifest} if manifest is not None else {},
                {name: self._snapshot_files(self.skills_root / name, manifest)} if manifest is not None else {},
                {name: self.state["deletions"].get(name, [])},
                {name: self.state["skills"].get(name, {}).get("clearedDeletions", [])} if manifest is not None else {}
            )
        return snapshots

    def split_snapshot(self, data: bytes) -> dict[str, bytes]:
        manifest, files = self.inspect_snapshot(data)
        return {
            name: self._build_snapshot(
                {name: manifest["skills"][name]} if name in manifest["skills"] else {},
                {name: files[name]} if name in files else {},
                {name: manifest.get("deletions", {}).get(name, [])},
                {name: manifest.get("clearedDeletions", {}).get(name, [])} if name in manifest["skills"] else {}
            )
            for name in sorted(set(manifest["skills"]) | set(manifest.get("deletions", {})))
        }

    def combine_snapshots(self, snapshots: list[bytes]) -> bytes:
        skills, files, deletions, cleared = {}, {}, {}, {}
        for data in snapshots:
            manifest, package_files = self.inspect_snapshot(data)
            skills.update(manifest["skills"])
            files.update(package_files)
            deletions = self._merge_deletions(deletions, manifest.get("deletions", {}))
            for name, values in manifest.get("clearedDeletions", {}).items():
                cleared[name] = sorted(set(cleared.get(name, [])) | set(values))
        return self._build_snapshot(skills, files, deletions, cleared)

    def _build_snapshot(self, skills: dict, files: dict, deletions: dict, cleared_deletions: dict) -> bytes:
        _validate_portable_names(set(skills) | set(deletions) | set(cleared_deletions))
        buffer = BytesIO()
        manifest = {"version": 1, "createdAt": _timestamp(), "skills": skills, "deletions": deletions, "clearedDeletions": cleared_deletions}
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, rows in skills.items():
                for row in rows:
                    archive.writestr(f"skills/{name}/{row['path']}", files[name][row["path"]])
            archive.writestr("manifest.json", json.dumps(manifest, separators=(",", ":"), ensure_ascii=False).encode())
        return buffer.getvalue()

    @_locked
    def content_hashes(self, names: set[str] | None = None) -> dict[str, str]:
        current = {item["name"] for item in self.status()["items"] if item["shared"] and item["installed"]}
        available = (current | self.state["deletions"].keys()) - self._pending_unmanage_names()
        if names is not None:
            available &= names
        hashes = {}
        for name in sorted(available):
            content = {
                "skills": {name: self._tree_manifest_cached(self.skills_root / name)} if name in current else {},
                "deletions": {name: self.state["deletions"].get(name, [])},
                "clearedDeletions": {name: self.state["skills"].get(name, {}).get("clearedDeletions", [])} if name in current else {},
            }
            hashes[name] = hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return hashes

    def skill_package_hash(self, data: bytes) -> str:
        manifest, _ = self.inspect_snapshot(data)
        content = {"skills": manifest["skills"], "deletions": manifest.get("deletions", {}), "clearedDeletions": manifest.get("clearedDeletions", {})}
        return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def snapshot_merged_with_remote(self, remote_data: bytes, local_data: bytes) -> tuple[bytes, list[str], list[str]]:
        remote_manifest, remote_files = self.inspect_snapshot(remote_data)
        local_manifest, local_files = self.inspect_snapshot(local_data)
        deletions = self._merge_deletions(remote_manifest.get("deletions", {}), local_manifest.get("deletions", {}))
        cleared = {name: sorted(set(remote_manifest.get("clearedDeletions", {}).get(name, [])) | set(local_manifest.get("clearedDeletions", {}).get(name, []))) for name in remote_manifest["skills"].keys() | local_manifest["skills"].keys()}
        skills = {**remote_manifest["skills"], **local_manifest["skills"]}
        files = {**remote_files, **local_files}
        deleted = sorted(name for name in skills if self._active_deletion_ids(deletions, name) - set(cleared.get(name, [])))
        for name in deleted:
            skills.pop(name, None)
            files.pop(name, None)
        added = sorted(skills.keys() - remote_manifest["skills"].keys())
        updated = sorted(name for name in skills.keys() & remote_manifest["skills"].keys() if skills[name] != remote_manifest["skills"][name])
        removed = sorted(remote_manifest["skills"].keys() - skills.keys())
        data = self._build_snapshot(skills, files, deletions, {name: cleared.get(name, []) for name in skills})
        self.inspect_snapshot(data)
        return data, added, updated, removed

    @staticmethod
    def _active_deletion_ids(deletions: dict, name: str) -> set[str]:
        return {row["id"] for row in deletions.get(name, [])}

    @staticmethod
    def _merge_deletions(*sources: dict) -> dict:
        merged = {}
        for source in sources:
            for name, rows in source.items():
                known = {row["id"] for row in merged.setdefault(name, [])}
                for row in rows:
                    if row["id"] not in known:
                        merged[name].append(row)
                        known.add(row["id"])
        return merged

    def inspect_snapshot(self, data: bytes) -> tuple[dict, dict[str, dict[str, bytes]]]:
        try:
            archive = zipfile.ZipFile(BytesIO(data))
            manifest = json.loads(archive.read("manifest.json"))
        except (zipfile.BadZipFile, KeyError, json.JSONDecodeError) as exc:
            raise SkillError("Invalid skill snapshot", 400) from exc
        if manifest.get("version") != 1 or not isinstance(manifest.get("skills"), dict):
            raise SkillError("Unsupported skill snapshot", 400)
        if not isinstance(manifest.get("deletions", {}), dict) or not isinstance(manifest.get("clearedDeletions", {}), dict):
            raise SkillError("Invalid skill deletion manifest")
        for name, rows in manifest.get("deletions", {}).items():
            _safe_name(name)
            if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"] or not isinstance(row.get("deletedAt"), str) for row in rows) or len({row["id"] for row in rows}) != len(rows):
                raise SkillError("Invalid skill deletion manifest")
        for name, deletion_ids in manifest.get("clearedDeletions", {}).items():
            _safe_name(name)
            if name not in manifest["skills"] or not isinstance(deletion_ids, list) or any(not isinstance(value, str) for value in deletion_ids):
                raise SkillError("Invalid cleared skill deletions")
        files, total = {}, 0
        expected_paths = {"manifest.json"}
        if len(archive.namelist()) != len(set(archive.namelist())):
            raise SkillError("Skill snapshot contains duplicate paths")
        _validate_portable_names(set(manifest["skills"]) | set(manifest.get("deletions", {})) | set(manifest.get("clearedDeletions", {})))
        for name, rows in manifest["skills"].items():
            _safe_name(name)
            files[name] = {}
            if not isinstance(rows, list):
                raise SkillError("Invalid skill manifest")
            _validate_portable_tree_paths(str(row.get("path", "")) for row in rows if isinstance(row, dict))
            for row in rows:
                if not isinstance(row, dict):
                    raise SkillError("Invalid skill manifest")
                path = _portable_path(str(row.get("path", "")))
                archive_path = f"skills/{name}/{path.as_posix()}"
                expected_paths.add(archive_path)
                info = archive.getinfo(archive_path)
                if info.file_size > MAX_SKILL_BYTES or info.file_size > max(1024 * 1024, info.compress_size * 200):
                    raise SkillError("Skill snapshot exceeds the expansion safety limit")
                content = archive.read(archive_path)
                total += len(content)
                if len(expected_paths) > MAX_SKILL_FILES + 1 or total > MAX_SKILL_BYTES or len(content) != row.get("size") or hashlib.sha256(content).hexdigest() != row.get("sha256"):
                    raise SkillError("Skill snapshot verification failed")
                files[name][path.as_posix()] = content
            if "SKILL.md" not in files[name]:
                raise SkillError("Snapshot skill is missing SKILL.md")
        if set(archive.namelist()) != expected_paths:
            raise SkillError("Skill snapshot contains unexpected files")
        return manifest, files

    def _apply_cloud_changes(self, files: dict, replacements: list[str], deletions: list[str], state: dict) -> None:
        self._validate_targets(replacements)
        installed = self._installed_names()
        changes = {}
        try:
            for name in replacements:
                active, backup = self.skills_root / name, self.backup_root / name
                if name not in installed and (_present(active) or name in self.state["skills"] or
                                               (_present(backup) and name not in self.state.get("inactiveBackups", {}))):
                    raise SkillError(f"Cloud skill conflicts with a local folder: {name}", 409)
                if _is_link(active) or _is_link(backup):
                    raise SkillError(f"Cloud skill destination is a link: {name}", 409)
                stage = self._stage(active, changes)
                for path, content in files[name].items():
                    output = stage / Path(*PurePosixPath(path).parts)
                    output.parent.mkdir(parents=True, exist_ok=True)
                    output.write_bytes(content)
                _copy_verified(stage, self._stage(backup, changes))
                record = state["skills"].setdefault(name, {"managedAt": _timestamp(), "sourceApps": ["cloud"]})
                record.update(shared=True, installed=True)
                state.get("inactiveBackups", {}).pop(name, None)
            for name in deletions:
                active, backup = self.skills_root / name, self.backup_root / name
                if _is_link(backup):
                    raise SkillError(f"Backup destination is a link: {name}", 409)
                _copy_verified(active, self._stage(backup, changes))
                changes[active] = None
                state["skills"].pop(name, None)
                state.setdefault("inactiveBackups", {})[name] = True
            self._commit(changes, state)
        finally:
            self._cleanup(changes)

    @_locked
    def merge(self, data: bytes) -> dict:
        manifest, files = self.inspect_snapshot(data)
        local = {name: self._tree_manifest_cached(self.skills_root / name) for name in self._installed_names()}
        state = deepcopy(self.state)
        pending = self._pending_unmanage_names()
        local_only = {name for name in local if not state["skills"][name]["shared"]} | pending
        state["deletions"] = self._merge_deletions(state["deletions"], manifest.get("deletions", {}))
        remote_cleared = manifest.get("clearedDeletions", {})
        deletions = sorted(name for name in local if name not in local_only and self._active_deletion_ids(state["deletions"], name) - set(state["skills"][name].get("clearedDeletions", [])) - set(remote_cleared.get(name, [])))
        additions = sorted(name for name in files.keys() - local.keys() - pending if not self._active_deletion_ids(state["deletions"], name) - set(remote_cleared.get(name, [])))
        updates = sorted(name for name in files.keys() & local.keys() if name not in local_only and name not in deletions and manifest["skills"][name] != local[name])
        for name in additions + updates:
            if remote_cleared.get(name):
                state["skills"].setdefault(name, {"managedAt": _timestamp(), "sourceApps": ["cloud"]})["clearedDeletions"] = remote_cleared[name]
        if additions or updates or deletions or state != self.state:
            self._apply_cloud_changes(files, additions + updates, deletions, state)
        return {"added": additions, "updated": updates, "deleted": deletions, "projectionErrors": []}

    @_locked
    def restore(self, data: bytes) -> dict:
        _, files = self.inspect_snapshot(data)
        safety_root = self.private_root / "safety-backups"
        safety_root.mkdir(parents=True, exist_ok=True)
        safety_path = safety_root / f"skills-{time.time_ns()}.zip"
        safety_path.write_bytes(self.snapshot())
        installed = self._installed_names()
        shared = {name for name in installed if self.state["skills"][name]["shared"]}
        pending = self._pending_unmanage_names()
        replacements = sorted(files.keys() - (installed - shared) - pending)
        self._apply_cloud_changes(files, replacements, sorted(shared - files.keys() - pending), deepcopy(self.state))
        return {"restored": sorted(files.keys() - pending), "safetyBackup": str(safety_path), "projectionErrors": []}
