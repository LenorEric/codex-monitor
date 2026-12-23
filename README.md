<div align="center">

# Codex Usage Monitor

**A local-first Codex quota, token, cost, account, skill, and encrypted-sync dashboard for VS Code.**

[![Version](https://img.shields.io/badge/version-1.6.14-4f8cff)](#quick-start)
[![Python](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![VS Code](https://img.shields.io/badge/VS%20Code-1.96%2B-007ACC?logo=visualstudiocode&logoColor=white)](https://code.visualstudio.com/)
[![Platforms](https://img.shields.io/badge/platform-Windows%20%7C%20Linux-6b7280)](#requirements)
[![License](https://img.shields.io/badge/license-GPL--3.0-22c55e)](https://www.gnu.org/licenses/gpl-3.0.html)

English · <a href="./README.zh-CN.md">简体中文</a>

</div>

Codex Usage Monitor combines the authoritative 5-hour and 7-day limits reported by the Codex service with locally parsed session tokens and estimated cost.
A lightweight Python service owns the data, dashboard, account vault, managed skills, and optional encrypted WebDAV synchronization; the VS Code extension adds a status-bar summary and opens the same live dashboard.

> [!IMPORTANT]
> The extension does not start the Python monitor. Start `python codex_monitor_daemon.py` first and keep it running.

## Why use it?

| Capability | What you get |
| --- | --- |
| Live quota monitoring | Authoritative 5-hour and 7-day percentages, reset times, plan-aware history curves, and server-pushed live updates. |
| Token and cost analytics | Fresh input, cached input, cache writes, output, cache-hit rate, per-model totals, Standard/Fast attribution, and estimated cost. |
| Multiple Codex accounts | Safe local account switching, login-slot creation, rename/delete controls, identity validation, and per-account history attribution. |
| Skill management | Discover Codex and Gemini skills, install them in the shared agent skills folder, keep private backups, and synchronize changes. |
| Encrypted multi-machine sync | AES-256-GCM WebDAV packages for copied API accounts, moved OpenAI accounts, and incremental usage journals with verified writes. |
| Local-first privacy | Credentials and raw recorder data stay under `~/.codex-switch`; dashboard payloads redact secrets and cloud-downloaded history never contaminates local recorder files. |
| Resilient operation | Atomic local writes, bounded incremental session-log scanning, revision-keyed response caches, conditional cloud updates, rollback-aware key rotation, and extensive unit coverage. |

## How it fits together

```mermaid
flowchart LR
    C[Codex auth and session logs] --> M[Python monitor :8765]
    M --> D[Browser dashboard]
    M --> V[VS Code status bar and webview]
    M --> L[Local vault and history<br/>~/.codex-switch]
    M <--> W[Optional encrypted WebDAV]
```

The monitor is authoritative. The dashboard downloads one gzip-compressed `/api/dashboard` snapshot containing all retained Local and Merged history, grouped by account. `/api/dashboard/live` pushes sequenced changes over a WebSocket on the same port. Filters and time ranges operate locally. Cloud imports send ordinary Merged deltas; reconnects replay retained updates or request a new snapshot. Final delivery rows persist, while complete JSON/gzip snapshots are streamed on demand into shared temporary files. HTTP has no explicit protocol version. The retired `/api/series` and chunk endpoints return 410.

Local and Merged are permanent canonical datasets with the same structure and UI preparation path. Usage sync publishes immutable packages from a durable buffer after its oldest arrival is 30 minutes old; manual Push flushes immediately. Only unseen cloud packages are downloaded, processed in memory, and committed to Merged. Canonical JSONL backups are retired; an optional, disabled-by-default setting logs raw quota API responses only.

## Requirements

- Python 3.12 or newer on Windows and Linux.
- VS Code 1.96 or newer for the extension.
- A working Codex login in the normal `CODEX_HOME`.
- Port `8765` available.
- Python dependencies from `requirements.txt`.
- Network/proxy access compatible with the environment variables recognized by Python and `monitor_common.py`.

## Quick start

### 1. Install the standalone runtime

Use the matching artifacts from `release/`:

1. Copy `release/runtime/` to a permanent location.
2. Open a terminal in that directory.
3. Install the dependency and start the monitor:

```console
python -m pip install -r requirements.txt
python codex_monitor_daemon.py --dashboard
```

Startup checks required Python libraries before loading the application. Missing or unloadable libraries are listed in the console with an installation command, and the program exits. Startup stages are printed before the dashboard URL: instance lock, update check, migrations, processing/backfill, server binding, store initialization/recovery, and background workers.

Without `--dashboard`, the service starts normally but does not open a browser:

```console
python codex_monitor_daemon.py
```

### 2. Install the VS Code extension

Install `release/codex-usage-monitor-1.6.14.vsix` from VS Code:

1. Open **Extensions**.
2. Select **Views and More Actions (…) → Install from VSIX…**.
3. Choose the VSIX and reload VS Code if requested.

The command line is also supported:

```console
code --install-extension release/codex-usage-monitor-1.6.14.vsix
```

### 3. Complete first-run setup

1. Keep the Python monitor running.
2. Open `http://127.0.0.1:8765` or click the Codex status-bar item.
3. Create a control password when prompted. Initial setup is accepted only from the same computer, and `123456` is rejected.
4. Use **Manage skills & accounts** for account, skill, WebDAV, server, and configuration operations.

You now have local quota, token, cost, model, and account history. WebDAV is optional.

## Using the dashboard

The top cards show the latest 5-hour and 7-day usage, reset times, plan, and active account. The charts and selectors provide:

- **Date / 5h / 24h / 7d / 30d / All** time ranges.
- Model filters for token and cost analysis.
- Account filters shared by quota, token, and cost views.
- **Local** and **Merged** quota, token, and cost datasets.
- Separate colored quota curves per selected account.
- Fresh input, cached input, output, cache write, cache-hit rate, and estimated cost. Session counts are no longer displayed.
- A full-width Cost vs Time chart with adaptive whole-minute/hour/day spending bars, a cumulative-cost toggle, 5h/7d usage overlays, and exact event-based account/model filters. Joint idle folding preserves intervals containing spending or usage changes. Older session-only cost baselines are excluded from this chart. Hover shows each model’s bar spending and cumulative cost through the pointer time, summed across selected accounts.

**Local** shows only quota, token, and cost data recorded by this machine. **Merged** extends each local account with synchronized records carrying the same private account identity.
Synchronized records that do not yet match a local account remain in the sync cache but are temporarily excluded; they are included automatically when the corresponding account is created or bound locally.
Merged datasets are materialized when local, synchronized, or account-identity data changes, so switching views only selects an existing dataset.

The extension contributes **Codex Usage Monitor: Show Details**. Opening it fetches the current dashboard, and invoking it again refreshes the same view. The extension shares one live connection, subscribes only to current state while the dashboard is closed, and relays history updates to its webview.

## Managing Codex accounts

The account vault lives in `~/.codex-switch/accounts`. On first startup, the current valid `auth.json` becomes **Current account**.

Codex exclusively owns refresh-token rotation for the active account. The monitor reloads and mirrors Codex's live `auth.json` before polling, uses its access token while valid, and pauses remote quota polling if Codex has not refreshed an expiring token yet. Ready inactive accounts are isolated from Codex and are polled every three minutes; the monitor may rotate those credentials, reports failed inactive polls in the account selector, and never retries an ambiguous rotating-token exchange.

### Create and sign in to another account

1. Open **Manage skills & accounts**.
2. Choose **Create / login** and enter a local label.
3. The monitor securely saves the outgoing account and removes the live `auth.json`.
4. Run the normal Codex login in a new or restarted terminal.
5. The dashboard adopts the completed login automatically.

Restart existing Codex terminals after switching accounts because a running process may retain old credentials.

### Switch, rename, and delete

- **Switch** replaces the live Codex `auth.json` and applies the destination's provider configuration. On Windows, the switch terminates `ChatGPT.exe` and `codex.exe` first. On other platforms, fully quit the desktop before a switch that carries over local projects and chat grouping. ChatGPT cloud projects and chats stay with their owning account.
- **Rename** rewrites the local label across persisted monitor history.
- **Delete** is local-only and cannot delete the active account or the sole remaining local account.
- Before an outgoing signed-in account is saved, its live and vaulted `id_token` and `account_id` must match exactly.
- The same API key cannot occupy two ready local slots. Multiple normal OpenAI credential profiles may use the same authenticated account identity.

### Refresh after reset

Gemini subscription quotas are available on Windows and Linux with Antigravity CLI 1.5.22 or newer. Sign in to `agy` under the OS user running the monitor. The monitor keeps separate Gemini 5h and weekly quota history for each Google account and synchronizes quota records through the existing WebDAV usage sync. A local Desktop or CLI conversation transcript update triggers a quota read and starts or renews a 10-minute active period with 90-second polling. After the active period ends, the next scheduled poll runs as planned and subsequent polls use the 22-minute, 30-second idle interval. In **Manage skills & accounts → Accounts → Gemini quota**, you can refresh readings, rename detected accounts, and optionally start a new window after reset. Starting a window sends a short Gemini request that uses subscription quota.

Each normal OpenAI account has an **Auto refresh** editor with independent 5h and 7d automation switches. The 5h automation can be limited to one or more daily time windows by painting the 24-hour bar in ten-minute steps or entering minute-precise start and end times; overlapping entries are merged and cross-midnight entries are split automatically. Leaving the list empty allows refresh all day.

The monitor checks signed-in OpenAI accounts for banked resets every 24 hours after a successful read. The dashboard marks the earliest available full reset that expires before the displayed account's natural quota reset on each applicable time bar. Hover over the marker to see when the credit expires, and hold it to preview the time bar with the earlier reset.

**Auto reset** is a separate, opt-in setting for signed-in OpenAI accounts. In the last hour before expiry, it can use a reset when weekly usage is ahead of elapsed time and 5h usage has been stable for 15 minutes. It uses weekly usage to track stability on accounts without a 5h quota and waives the quiet period in the final five minutes. OpenAI determines whether the reset can be applied.

The editor displays times in the browser's current time zone and shows the detected zone and UTC offset. On save, the browser converts each range to a fixed, timezone-free backend day position; the monitor stores neither the time zone nor its offset and compares those positions directly with the current timestamp. Any browser converts the saved positions through its own current offset for display. Consequently, switching users, travel, or daylight-saving changes can alter the displayed local hours without changing the saved execution windows. A 5h reset detected outside the allowed ranges remains queued until the next range opens, while 7d automation runs immediately after its reset.

### Transfer accounts between machines

Normal OpenAI accounts use move semantics:

- **Release** uploads and verifies the newest local account payload, then removes the local vault record.
- **Bind** downloads and integrity-checks a released payload, commits it locally, then removes and verifies removal of the cloud copy.

API accounts use copy semantics:

- **Share** uploads and verifies the API key, display name, and account-specific header settings while retaining the local copy.
- **Link** downloads and integrity-checks the API profile while retaining the cloud copy.
- API-key equality defines account equality. When the key already exists at the destination, the account is already shared or linked and no duplicate transfer action is shown.
- Later local name or header edits remain local; they do not create a second API account or automatically overwrite the other copy.

**Push** and **Fetch** never transfer account credentials. Local and cloud **Delete** actions remove only the selected copy, and Rename never mutates a cloud payload. At least one verified copy is preserved when a Bind or Release operation fails. Empty awaiting-login OpenAI slots can also be released and bound.

## Managing skills

The backend scans `~/.agents/skills`, `CODEX_HOME/skills`, and `~/.gemini/config/skills` for directories containing `SKILL.md`.

1. Open **Manage skills & accounts**. The monitor discovers unmanaged skills automatically.
2. Select skills and choose **Manage selected**.
3. Select **Shared** for skills that should synchronize through WebDAV.

The monitor installs one copy per skill in `~/.agents/skills`, which Codex and Gemini can both discover on Windows and Linux. It keeps a private backup in `~/.codex-switch/skills` and removes the old app folders after verifying both copies. During upgrade, it removes existing monitor-owned links and fallback copies after a successful installation. If same-name copies differ, it keeps both and reports a conflict.

Newly managed skills are local-only by default. Existing managed skills retain their previous shared behavior when `skills.json` is upgraded. Cloud behavior is name-based for shared skills:

- **Push:** local same-name content wins, remote-only skills remain, and accounts are never included.
- **Fetch:** remote same-name shared content wins, local-only skills remain, and existing assignments are preserved.
- **Unshare / Unmanage:** publishes a durable tombstone so stale machines remove the shared skill instead of uploading it again. Unsharing keeps the managed source on the initiating machine; unmanaging leaves the installed folder and private backup in place.
- **Restore:** exact API restore creates a local safety ZIP before replacing the shared managed set; local-only managed skills remain untouched.

Changed shared skills and pending share-deletion tombstones receive independent two-minute stability windows. Stable content is uploaded automatically with unlimited retries, with 30 seconds between failures.
The five-second observer hashes incrementally and performs a bounded full verification; disabling `skillsAutoUpload` disables this observation.

## Automatic runtime updates

Enable **Automatically update Codex Monitor** on the management Config page to check the published `release/runtime` manifest before data migrations and dashboard startup, then every hour in the background. The initial check finishes before normal startup continues; a failed check is reported and startup continues. Console messages show the check result and download/verification progress. A newer verified runtime replaces only files named by the release manifest and then restarts the same entry command with the same arguments; failed checks leave the running installation unchanged. Before restarting, the updater installs the new requirements with the running Python interpreter. If package installation fails, runtime files are restored and the update reports failure; pip changes to the Python environment are not rolled back.

## WebDAV and encrypted synchronization

Open **Manage skills & accounts → Config file**. Configure the remote without manually editing secrets unless recovery requires it.

| Setting | Purpose |
| --- | --- |
| Enabled | Turns WebDAV-backed features on or off. |
| Base URL | HTTPS WebDAV endpoint. Plain HTTP is allowed only for literal loopback development URLs. |
| Username / password | WebDAV credentials. The login password must remain locally recoverable because it is sent to the server. |
| Remote root | Isolated directory used by this application. |
| Encryption passphrase | Optional second-layer AES-256-GCM encryption. Every machine must use the same normalized URL, username, and passphrase. |
| Skills auto upload | Watches stable managed-skill changes and uploads only changed packages. |
| Usage data auto sync | Synchronizes the encrypted incremental usage journal every 60 minutes. |
| Allow optimistic writes | Permits servers that ignore conditional writes; account exclusivity then becomes best-effort. |

Use **Test WebDAV** before Push. Jianguoyun/Nutstore users can use `https://dav.jianguoyun.com/dav/` with an application password.

The sync root has one global cloud data contract in `data-contract.json`. Every operation claims the root’s `sync-lock.json` using a native file lock and an atomic ETag-based owner claim. Its `writing` flag becomes 1 before writes and returns to 0 before unlock; readers claim the same file for consistency. Folder locking is unnecessary, and infinite file locks are supported. Only cloud contract 5 is supported; older contracts are rejected without conversion, and newer versions block access until the local script is updated. Optimistic writes cannot bypass coordination; interrupted ownership requires explicit recovery. Update all participating clients. See [cloud contract and recovery details](cloud-data-contract.md).

Manual and automatic WebDAV operations share a server-side queue and run one at a time. The management page shows a spinner and the running-plus-waiting count in the bottom-right corner. Click it to inspect operations or remove waiting work.
Share and Unshare apply local changes when the queued operation starts. Unmanage is immediate for local-only skills. A shared skill stays managed until its queued WebDAV deletion is verified, and a failed deletion can be retried. Each operation has one queued/start notification and one outcome notification, including skipped, cancelled, and partially completed work.
The queue survives page reloads and closed tabs, but waiting operations are discarded when the monitor stops. Targets and configuration are revalidated before execution. Identical adjacent sync requests and compatible automatic skill uploads can share work; other actions retain their order.

Queued management POSTs return HTTP `202` with `operationId` and `sessionId`. Authenticated clients read progress and recent results from `GET /api/manage/cloud/queue` and remove waiting work with `POST /api/manage/cloud/queue/cancel` and an `operationId` JSON field.

Manual **Push** always publishes managed-skill changes and local recorded usage data. Manual **Fetch** always refreshes remote-account metadata, merges managed-skill changes, and downloads recorded usage data from other machines. These manual transfers run even when their automatic options are disabled. Account credentials are transferred only through explicit **Share**, **Link**, **Release**, and **Bind** actions.

The encryption passphrase is converted with scrypt and immediately cleared from the staging field. Its deterministic salt is derived from the normalized WebDAV URL and username so another machine can derive the same key.
Changing an existing passphrase downloads, authenticates, re-encrypts, uploads, and verifies every known encrypted object; local configuration is committed only after the whole remote rotation succeeds, and partial remote writes are rolled back on failure.

If authentication works but decryption fails, the management page can reload local configuration and retry or overwrite the inaccessible cloud root from local data. Overwrite permanently removes cloud-only skills, released accounts, and usage history.

### Usage-data synchronization

Automatic usage synchronization supplements the directional manual Push and Fetch actions:

- Automatic uploads become due 30 minutes after the oldest buffered arrival, independently of UTC boundaries. Startup schedules overdue buffers; manual Upload/Sync Now flushes immediately.
- Ingestion continues during uploads. Success clears only the published prefix; failures retain the buffer and retry after 30 seconds with exponential backoff capped at 15 minutes.
- Each machine publishes encrypted, compressed, immutable content-addressed packages. Descriptors contain counts and actual time bounds, without day/month ownership.
- Downloads run independently every 30 minutes and fetch only unseen package IDs. Payloads are interpreted in memory, then Merged canonical changes and receipts commit together. Missing cloud packages never remove saved history.
- Preprocessed quota and token records are synchronized. Credentials, skills, raw response diagnostics, prepared UI data and runtime state are excluded.
- Stable account/event identities prevent duplicate token accounting. Recorded costs are preserved when cloud data is imported.
- Local and Merged share the same canonical schema and UI preparation implementation; the WebUI retains its dataset switch.

Periodic account/skill Fetch remains separate from usage package synchronization.

## Data and privacy

The canonical data root is `~/.codex-switch`:

| Path | Contents | Cloud synchronized? |
| --- | --- | --- |
| `config.json` | Server and auto-update settings, plaintext WebDAV login password, cookie secret, password verifier, and derived encryption key | No |
| `accounts/` | Sensitive Codex account vault and manifest | Explicit API Share/Link or OpenAI Release/Bind only |
| `skills/` | Private skill backups | Optional encrypted packages |
| `usage_monitor_quota_readings.jsonl` | Retired recorder; existing files remain untouched | No |
| `usage_monitor_token_events.jsonl` | Retired recorder; existing files remain untouched | No |
| `usage_monitor_quota_api_responses.jsonl` | Optional raw quota API responses with capture/account/status metadata; disabled by default | No |
| `usage_monitor_state.json` | Compatibility status output; SQLite owns restart state | Never |
| `webdav.log` | Local WebDAV operation and HTTP diagnostics, capped at 5 MB (5,000,000 bytes); oldest complete entries are removed when full | Never |
| `usage_monitor_sync_cache-v4.sqlite3` | Permanent Local/Merged canonical data, upload buffer, package receipts, parser checkpoints and prepared UI data | Never uploaded as a database |

Each token event stores its cost calculated using the price effective at the event time. Stored costs remain authoritative after pricing changes, and source checkpoints prevent historical usage from being replayed.

In the cloud sync root, each account is one encrypted `accounts/<account-key>.enc` file containing metadata and credentials together. Metadata responses never include credential bytes. Separate cloud state and revision files are retired; cloud deployments follow cloud contract 5.

SQLite permanently stores both canonical datasets and recorded token costs in typed `canonical_quota` and `canonical_tokens` tables selected by `dataset`. The shared reader and UI preparation implementation serve both datasets; core business values are SQL columns, with JSON reserved for unknown metadata and serialization boundaries. Ingestion commits Local, corresponding Merged changes, upload-buffer entries and parser checkpoints atomically. Session files are read incrementally while their consumed prefix is unchanged; replacement, truncation or changed prefixes trigger reparsing with identity deduplication, preserving committed history. Raw cloud payloads and intermediate parsed events have no persistent queue.

Canonical JSONL backups are retired. Enable `saveRawQuotaResponses` explicitly to log quota API response bodies, including invalid responses, with capture time/account/status metadata. Token events, costs, processed records and authentication headers are never included; logging failures do not block ingestion. Local data contract 27 validates runtime compatibility on startup without automatic compaction, and cloud contract 5 uses immutable packages while rejecting older or incompatible cloud roots.

> [!WARNING]
> Protect the whole `~/.codex-switch` directory. Never commit it, place it in support bundles, log it, or share screenshots of its contents. Losing the encryption passphrase makes encrypted remote data unrecoverable.

For WebDAV failures, inspect `webdav.log` as JSON lines: Unix timestamps and operation IDs link queued/running/completed operations to individual requests, HTTP statuses, durations, byte counts, retries, and allowlisted response headers
(including `Retry-After`, rate-limit headers, and server request IDs). Credentials, authorization/cookie/lock headers, and request/response bodies are omitted. Treat remote paths and diagnostic error messages as private.
Logging is automatic; a full log drops its oldest entries, and a logging I/O failure does not interrupt synchronization.

Dashboard snapshots (`/api/dashboard`), live WebSocket streams (`/api/dashboard/live`), and status (`/api/status`) are intentionally readable from the configured server address. Every account, skill, WebDAV, cloud, server, and configuration mutation requires the control password.
Control requests are accepted through public addresses and reverse proxies without an origin restriction so cloud deployments retain all dashboard features.

First-time control-password setup is loopback-only. If you do not need LAN or WAN access, change the server host to `127.0.0.1` and restart the monitor.
The default `0.0.0.0` listens on all interfaces and permits full password-protected dashboard use through the request's LAN or public IP address when the network routes port 8765 to the monitor.
Direct public-IP access uses unencrypted HTTP, so prefer a trusted VPN or an HTTPS reverse proxy rather than exposing port 8765 directly to the Internet.

## Command-line reference

The daemon polls the active account's remote quota every 90 seconds.

```console
python codex_monitor_daemon.py --help
```

| Option | Description |
| --- | --- |
| `--dashboard` | Open the dashboard after the server starts. |
| `--codex-home PATH` | Use a different Codex home containing `sessions/` and usually `auth.json`. |
| `--auth PATH` | Override the live authentication file. |
| `--database PATH` | Open the SQLite usage database at this path. Defaults to `~/.codex-switch/usage_monitor_sync_cache-v4.sqlite3`. |
| `--raw-quota-log PATH` | Override the raw quota-response log path; enable logging in management settings. |

If you previously used a custom `--quota-history` path such as `quota.jsonl`, point `--database` to the existing SQLite file, such as `quota.sync-cache-v4.sqlite3`. Remove `--token-ledger` and its value from startup commands.

## Troubleshooting

### The VS Code status bar cannot connect

- Confirm `python codex_monitor_daemon.py` is still running.
- Confirm `http://127.0.0.1:8765/api/status` opens locally.
- Check whether another process owns port `8765`.
- The extension always connects to `127.0.0.1:8765`, even when the server also listens on the LAN.

### The dashboard is waiting for login

- Complete the normal Codex login in a new or restarted terminal.
- Confirm the expected `CODEX_HOME/auth.json` exists.
- Do not manually copy credentials between managed account slots.

### A control password is reported as compromised

A nonempty `passwordHash` without its separate valid `passwordSalt` is rejected. Stop the monitor, remove only `control.passwordHash` from `~/.codex-switch/config.json`, restart, and create a new password locally. Do not reuse `123456`.

### WebDAV authentication works but encrypted data does not open

- Verify the normalized base URL, username, remote root, and passphrase match the other machine.
- Reload configuration and retry before choosing overwrite.
- Treat overwrite as destructive to cloud-only data.

### A skill cannot be assigned

- Inspect `~/.agents/skills` and the status shown in skill management.
- Selecting **link to** replaces any existing same-name target skill; scanning alone reports the conflict without replacing it or recording a projection error.

## Development

Run from the repository root:

```console
python -m pip install -r requirements.txt
python -m unittest discover -p "test_*.py"
npm run check
python codex_monitor_daemon.py --help
```

Build a reproducible deployment bundle:

```console
python build_release.py
```

or:

```console
npm run release
```

The builder increments the patch version in `package.json`, recreates generated files in `release/`, packages the pinned VSCE version, copies the standalone runtime and GPL license, removes obsolete versioned VSIX files, creates `release_pack/code-monitor-v<VERSION>.zip`, stages the complete working tree, and creates a Git commit named `v<VERSION>`. It runs only when explicitly invoked with one of the commands above.
Credentials, local history, caches, tests, reference sources, and development-only material are excluded.

### Repository layout

| Path | Responsibility |
| --- | --- |
| `codex_monitor_daemon.py` | Canonical CLI entry point, monitor startup, automatic update coordination, and restart. |
| `monitor_codex_usage.py` | Compatibility wrapper for the former entry command. |
| `monitor_auto_update.py` | Verified background runtime updater. |
| `monitor_migrations.py` | Local data contract (27) startup validation and downgrade guard. |
| `monitor_cloud_contract.py` | Current cloud contract validation and empty-root initialization. |
| `monitor_dashboard.py` | Polling loops, dashboard/API server, response caches, control authorization, and UI datasets. |
| `monitor_accounts.py` | Local credential vault, identity-safe switching, API copy transfer, and OpenAI move transfer. |
| `monitor_cloud.py` | Configuration, WebDAV, encryption, serialized cloud operations, packages, and transfer diagnostics. |
| `monitor_canonical.py` / `monitor_canonical_ingestion.py` | Shared canonical datasets, upload buffering and incremental session ingestion. |
| `monitor_packages.py` | Immutable usage publication, unseen-package downloads and receipts. |
| `monitor_sources.py` / `monitor_sqlite.py` | Shared file notifications, synchronization and SQLite maintenance. |
| `monitor_skills.py` | Skill discovery, managed storage, validation, assignments, and projections. |
| `monitor_tokens.py` | Incremental session-log parsing, token aggregation, Fast attribution, and cost calculation. |
| `monitor_token_ledger.py` | Current token/cost ledger and derived session totals. |
| `monitor_events.py` / `monitor_quota.py` | Remote usage interpretation, reset handling, and delta validation. |
| `monitor_history.py` / `monitor_usage_sync.py` | Local persistence, compaction, provenance, synchronized cache, and merged datasets. |
| `extension.js` / `package.json` | Thin VS Code extension host and manifest. |
| `dashboard.html` / `management.html` | Local user interfaces. |
| `build_release.py` | Reproducible VSIX and standalone-runtime builder. |

## License

Codex Usage Monitor is free software licensed under the <a href="./LICENSE">GNU General Public License version 3</a>.

### Quota sampling and raw history

SQLite stores canonical quota decisions, ranges and per-account/window protection state. Late observations split affected ranges using integer Unix seconds; explicit points take precedence and the first committed explicit value wins conflicts. Both datasets use the same rules. Quota charts show exact backend values without rate filtering, smoothing or averaging.

Only `reset_at` determines resets; `reset_after_seconds` is ignored. Every decrease is rejected unless its reset timestamp moves forward and is strictly later than the last accepted sample time plus the window period (5h or 7d). A rejected decrease establishes a protection baseline: the next equal or higher reading is accepted; a lower reading is rejected and replaces the baseline. Accepted readings clear protection. Missing windows retain their state, plans establish fresh baselines, and 5h/7d windows are independent. Rejected points are never accepted retroactively.

Existing quota and token JSONL files remain untouched. They are neither written nor used as runtime ingestion or recovery inputs. Raw quota-response logging is a separate, opt-in diagnostic setting.

Local contract 27 removes redundant `canonical_seen` storage and uses the canonical token primary key atomically, preserving first-committed costs. Display delivery streams directly from final `delivery_items` rows without intermediate preparation copies or permanent full snapshots. Published token groups remain fixed; quota changes update only usage/attribution, and ordinary updates do not build full snapshots or replay canonical history. See [delivery details](dashboard-delivery.md). Cloud contract 5 is unchanged.
