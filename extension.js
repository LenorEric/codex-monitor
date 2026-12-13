const fs = require("fs");
const http = require("http");
const path = require("path");
const zlib = require("zlib");
const vscode = require("vscode");
const WebSocket = require("ws");

const TOOLTIP_HOVER_DELAY_SECONDS = 3;
const DASHBOARD_URL = new URL("http://127.0.0.1:8765/");
const MANAGEMENT_URL = new URL("http://127.0.0.1:8765/manage");
const STATUS_API_URL = new URL("http://127.0.0.1:8765/api/status");
const DASHBOARD_API_URL = new URL("http://127.0.0.1:8765/api/dashboard");
const ACCOUNT_CREATE_URL = new URL("http://127.0.0.1:8765/api/accounts");
const ACCOUNT_SWITCH_URL = new URL("http://127.0.0.1:8765/api/accounts/switch");
const ACCOUNT_RENAME_URL = new URL("http://127.0.0.1:8765/api/accounts/rename");
const ACCOUNT_DELETE_URL = new URL("http://127.0.0.1:8765/api/accounts/delete");
const CONTROL_LOGIN_URL = new URL("http://127.0.0.1:8765/api/control/login");
const CONTROL_SETUP_URL = new URL("http://127.0.0.1:8765/api/control/setup");
const ACCOUNT_ACTION_TIMEOUT_MS = 300000;
const PAGE_ALLOWLIST = Object.freeze({ dashboard: { url: DASHBOARD_URL, asset: "dashboard.html", title: "Codex Usage Details" }, manage: { url: MANAGEMENT_URL, asset: "management.html", title: "Codex Monitor Management" } });
const MANAGEMENT_ACTION_ALLOWLIST = new Map([
    ["/api/manage/cloud/queue", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/queue"), method: "GET" }],
    ["/api/manage/cloud/queue/cancel", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/queue/cancel"), method: "POST" }],
    ["/api/manage/accounts/delete-remote", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/delete-remote"), method: "POST" }],
    ["/api/control/login", { url: CONTROL_LOGIN_URL, method: "POST" }],
    ["/api/control/setup", { url: CONTROL_SETUP_URL, method: "POST" }],
    ["/api/manage/status", { url: new URL("http://127.0.0.1:8765/api/manage/status"), method: "GET" }],
    ["/api/manage/status?scan=1", { url: new URL("http://127.0.0.1:8765/api/manage/status?scan=1"), method: "GET" }],
    ["/api/manage/status?remote=1", { url: new URL("http://127.0.0.1:8765/api/manage/status?remote=1"), method: "GET" }],
    ["/api/manage/skills/manage", { url: new URL("http://127.0.0.1:8765/api/manage/skills/manage"), method: "POST" }],
    ["/api/manage/skills/unmanage", { url: new URL("http://127.0.0.1:8765/api/manage/skills/unmanage"), method: "POST" }],
    ["/api/manage/skills/assign", { url: new URL("http://127.0.0.1:8765/api/manage/skills/assign"), method: "POST" }],
    ["/api/manage/skills/share", { url: new URL("http://127.0.0.1:8765/api/manage/skills/share"), method: "POST" }],
    ["/api/manage/cloud/test", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/test"), method: "POST" }],
    ["/api/manage/cloud/fetch", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/fetch"), method: "POST" }],
    ["/api/manage/cloud/fetch-all", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/fetch-all"), method: "POST" }],
    ["/api/manage/cloud/push", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/push"), method: "POST" }],
    ["/api/manage/cloud/push-all", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/push-all"), method: "POST" }],
    ["/api/manage/cloud/restore", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/restore"), method: "POST" }],
    ["/api/manage/cloud/overwrite", { url: new URL("http://127.0.0.1:8765/api/manage/cloud/overwrite"), method: "POST" }],
    ["/api/manage/accounts/bind", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/bind"), method: "POST" }],
    ["/api/manage/accounts/link", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/link"), method: "POST" }],
    ["/api/manage/accounts/release", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/release"), method: "POST" }],
    ["/api/manage/accounts/share", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/share"), method: "POST" }],
    ["/api/manage/accounts/header", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/header"), method: "POST" }],
    ["/api/manage/accounts/common-header", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/common-header"), method: "POST" }],
    ["/api/manage/accounts/common", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/common"), method: "POST" }],
    ["/api/manage/accounts/migrate-sessions", { url: new URL("http://127.0.0.1:8765/api/manage/accounts/migrate-sessions"), method: "POST" }],
    ["/api/manage/accounts/delete", { url: ACCOUNT_DELETE_URL, method: "POST" }],
    ["/api/manage/server", { url: new URL("http://127.0.0.1:8765/api/manage/server"), method: "POST" }],
    ["/api/manage/config", { url: new URL("http://127.0.0.1:8765/api/manage/config"), method: "POST" }],
    ["/api/manage/config/reload", { url: new URL("http://127.0.0.1:8765/api/manage/config/reload"), method: "POST" }],
    ["/api/manage/update/check", { url: new URL("http://127.0.0.1:8765/api/manage/update/check"), method: "POST" }],
    ["/api/accounts", { url: ACCOUNT_CREATE_URL, method: "POST" }],
    ["/api/accounts/switch", { url: ACCOUNT_SWITCH_URL, method: "POST" }],
    ["/api/accounts/rename", { url: ACCOUNT_RENAME_URL, method: "POST" }],
    ["/api/accounts/session-refresh", { url: new URL("http://127.0.0.1:8765/api/accounts/session-refresh"), method: "POST" }],
    ["/api/accounts/auto-reset", { url: new URL("http://127.0.0.1:8765/api/accounts/auto-reset"), method: "POST" }],
    ["/api/manage/antigravity/refresh", { url: new URL("http://127.0.0.1:8765/api/manage/antigravity/refresh"), method: "POST" }],
    ["/api/manage/antigravity/account", { url: new URL("http://127.0.0.1:8765/api/manage/antigravity/account"), method: "POST" }],
    ["/api/accounts/device-code", { url: new URL("http://127.0.0.1:8765/api/accounts/device-code"), method: "POST" }],
]);

class PythonMonitor {
    constructor(statusBar) {
        this.statusBar = statusBar;
        this.pendingStatusRequest = null;
        this.pendingDashboardRequests = new Map();
        this.cachedStatus = null;
        this.statusEtag = null;
        this.stream = null;
        this.retryTimer = null;
        this.retryDelay = 1000;
        this.subscription = { type: "subscribe", epoch: null, cursors: { state: 0 } };
        this.disposed = false;
        this.onDashboardPacket = null;
        this.streamStatusReceived = false;
        this.lastTooltip = null;
    }

    start() {
        this.statusBar.text = "$(plug) Codex usage unavailable";
        this.statusBar.tooltip = "Start the monitor with: python codex_monitor_daemon.py";
        this.statusBar.show();
        this.update();
        this.connectStream();
    }

    async getStatusResponse() {
        if (this.pendingStatusRequest) return this.pendingStatusRequest;
        this.pendingStatusRequest = requestJson(STATUS_API_URL, { etag: this.statusEtag, responseMetadata: true }).then(response => {
            if (this.streamStatusReceived && this.cachedStatus) return { ...response, payload: this.cachedStatus };
            if (response.notModified) {
                if (!this.cachedStatus) throw new Error("Python monitor returned 304 before a status snapshot was available");
                return { ...response, payload: this.cachedStatus };
            }
            this.cachedStatus = response.payload;
            this.statusEtag = response.etag;
            return response;
        }).finally(() => {
            this.pendingStatusRequest = null;
        });
        return this.pendingStatusRequest;
    }

    async getStatus() {
        return (await this.getStatusResponse()).payload;
    }

    async getDashboard() {
        const key = "bulk";
        if (!this.pendingDashboardRequests.has(key)) this.pendingDashboardRequests.set(key, requestJson(DASHBOARD_API_URL, { timeoutMs: 60000 }).then(bulk => {
            if (bulk.state) { this.cachedStatus = bulk.state; this.update(); }
            return bulk;
        }).finally(() => this.pendingDashboardRequests.delete(key)));
        return this.pendingDashboardRequests.get(key);
    }

    subscribeDashboard(epoch, cursors, listener) {
        this.onDashboardPacket = listener;
        this.subscription = { type: "subscribe", epoch, cursors: { ...cursors } };
        if (this.stream?.readyState === WebSocket.OPEN) this.stream.send(JSON.stringify(this.subscription));
    }

    unsubscribeDashboard() {
        this.onDashboardPacket = null;
        this.subscription = { type: "subscribe", epoch: null, cursors: { state: 0 } };
        if (this.stream?.readyState === WebSocket.OPEN) this.stream.send(JSON.stringify(this.subscription));
    }

    connectStream() {
        if (this.disposed) return;
        const socket = new WebSocket("ws://127.0.0.1:8765/api/dashboard/live", { perMessageDeflate: false, maxPayload: 4 * 1024 * 1024 });
        this.stream = socket;
        socket.on("open", () => { this.retryDelay = 1000; socket.send(JSON.stringify(this.subscription)); });
        socket.on("message", data => {
            try {
                const packet = JSON.parse(data.toString());
                if (packet.type === "state" || packet.channel === "state") {
                    this.streamStatusReceived = true;
                    this.cachedStatus = packet.data;
                    this.update();
                }
                if (packet.type === "state") return;
                if (packet.type === "refresh" && !this.onDashboardPacket) { this.unsubscribeDashboard(); return; }
                if (packet.seq) this.subscription.cursors[packet.stream] = packet.seq;
                this.onDashboardPacket?.(packet);
            } catch { socket.close(); }
        });
        socket.on("error", () => {});
        socket.on("close", () => {
            if (this.disposed || this.stream !== socket) return;
            this.statusBar.text = "$(plug) Codex usage unavailable";
            this.retryTimer = setTimeout(() => this.connectStream(), this.retryDelay);
            this.retryDelay = Math.min(30000, this.retryDelay * 2);
        });
    }

    async update() {
        try {
            const status = this.cachedStatus || await this.getStatus();
            const display = status.display || {};
            this.statusBar.text = `$(pulse) ${display.statusBarText || `Codex 5h ${status.lastSample?.windows?.["5h"]?.usedPercent ?? "-"}% · 7d ${status.lastSample?.windows?.["7d"]?.usedPercent ?? "-"}%`}`;
            const tooltip = stableTooltip(status);
            if (tooltip !== this.lastTooltip) {
                this.lastTooltip = tooltip;
                this.statusBar.tooltip = tooltip;
            }
            this.statusBar.show();
        } catch (error) {
            this.statusBar.text = "$(plug) Codex usage unavailable";
            const tooltip = error.message || String(error);
            if (tooltip !== this.lastTooltip) {
                this.lastTooltip = tooltip;
                this.statusBar.tooltip = tooltip;
            }
            this.statusBar.show();
        }
    }

    dispose() {
        this.disposed = true;
        clearTimeout(this.retryTimer);
        this.stream?.close();
    }
}

function secondsAgo(value) {
    const timestamp = typeof value === "number" ? value * 1000 : Date.parse(value || "");
    return Number.isFinite(timestamp) ? `${Math.max(0, Math.floor((Date.now() - timestamp) / 1000) + TOOLTIP_HOVER_DELAY_SECONDS)}s ago` : "-";
}

function remainingTime(value) {
    const seconds = Math.max(0, Math.floor(((value == null ? NaN : value * 1000) - Date.now()) / 1000));
    if (!Number.isFinite(seconds)) return "-";
    const days = Math.floor(seconds / 86400), hours = Math.floor(seconds % 86400 / 3600), minutes = Math.floor(seconds % 3600 / 60);
    return days ? `${days}d ${hours}h` : hours ? `${hours}h ${minutes}m` : `${minutes}m`;
}

function stableTooltip(status) {
    const display = status.display || {};
    const windows = display.windows || {};
    const sampleWindows = status.lastSample?.windows || {};
    const resetText = label => sampleWindows[label]?.resetAt ? `${new Date(sampleWindows[label].resetAt * 1000).toLocaleString()} (${remainingTime(sampleWindows[label].resetAt)} remaining)` : windows[label]?.resetText || "-";
    return [
        "Codex Usage",
        `5h: ${windows["5h"]?.usageText || `${sampleWindows["5h"]?.usedPercent ?? "-"}%`} used, resets ${resetText("5h")}`,
        `7d: ${windows["7d"]?.usageText || `${sampleWindows["7d"]?.usedPercent ?? "-"}%`} used, resets ${resetText("7d")}`,
        `Last update ${secondsAgo(status.lastSample?.percentCheckedAt ?? status.lastSample?.checkedAt ?? display.percentCheckedAt)}`,
    ].join("\n");
}

function requestJson(url, options = {}) {
    return new Promise((resolve, reject) => {
        const body = options.body === undefined ? undefined : JSON.stringify(options.body);
        const request = http.request(url, {
            method: options.method || "GET",
            headers: {
                Accept: "application/json",
                "Accept-Encoding": "gzip",
                ...(options.etag ? { "If-None-Match": options.etag } : {}),
                ...(options.cookie ? { Cookie: options.cookie } : {}),
                ...(body === undefined ? {} : { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) }),
            },
        }, response => {
            const chunks = [];
            response.on("data", chunk => chunks.push(Buffer.from(chunk)));
            response.on("end", () => {
                const etag = response.headers.etag || options.etag || null;
                if (response.statusCode === 304) {
                    resolve(options.responseMetadata ? { payload: null, etag, notModified: true } : null);
                    return;
                }
                let payload;
                try {
                    const setCookie = response.headers["set-cookie"]?.[0]?.split(";", 1)[0];
                    if (setCookie) options.onSetCookie?.(setCookie);
                    const encoded = Buffer.concat(chunks);
                    payload = JSON.parse((response.headers["content-encoding"] === "gzip" ? zlib.gunzipSync(encoded) : encoded).toString("utf8"));
                } catch (error) {
                    const responseError = new Error(response.statusCode !== 200 ? `Python monitor returned HTTP ${response.statusCode}` : `Invalid Python monitor response: ${error.message}`);
                    responseError.statusCode = response.statusCode;
                    reject(responseError);
                    return;
                }
                if (response.statusCode !== 200) {
                    const error = new Error(payload.error || `Python monitor returned HTTP ${response.statusCode}`);
                    error.statusCode = response.statusCode;
                    error.details = payload.details;
                    error.decryptFailed = payload.decryptFailed;
                    error.preparing = payload.preparing;
                    reject(error);
                }
                else resolve(options.responseMetadata ? { payload, etag, notModified: false } : payload);
            });
        });
        request.setTimeout(options.timeoutMs ?? 10000, () => request.destroy(new Error("Python monitor request timed out")));
        request.on("error", error => reject(new Error(`Cannot connect to the manually started Python monitor: ${error.message}`)));
        if (body !== undefined) request.write(body);
        request.end();
    });
}

function requestText(url) {
    return new Promise((resolve, reject) => {
        const request = http.get(url, { headers: { Accept: "text/html" } }, response => {
            let body = "";
            response.setEncoding("utf8");
            response.on("data", chunk => {
                body += chunk;
            });
            response.on("end", () => response.statusCode === 200 ? resolve(body) : reject(new Error(`Python monitor returned HTTP ${response.statusCode}`)));
        });
        request.setTimeout(2000, () => request.destroy(new Error("Python dashboard request timed out")));
        request.on("error", reject);
    });
}

function addWebviewCsp(html, webview) {
    const csp = `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src ${webview.cspSource} 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:;">`;
    return html.replace('<meta charset="utf-8">', `<meta charset="utf-8">\n${csp}`);
}

async function detailsHtml(context, webview, page = "dashboard") {
    const definition = PAGE_ALLOWLIST[page];
    if (!definition) throw new Error("Unknown bundled page");
    try {
        return addWebviewCsp(await requestText(definition.url), webview);
    } catch {
        return addWebviewCsp(fs.readFileSync(path.join(context.extensionPath, definition.asset), "utf8"), webview);
    }
}

function activate(context) {
    const statusBar = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Right, 100);
    statusBar.command = "codexUsageMonitor.showDetails";
    const monitor = new PythonMonitor(statusBar);
    let panel;
    let currentPage = "dashboard";
    let controlCookie = context.globalState.get("codexUsageMonitor.controlCookie");
    const controlRequestJson = (url, options = {}) => requestJson(url, {
        ...options,
        cookie: controlCookie,
        onSetCookie: cookie => {
            controlCookie = cookie;
            context.globalState.update("codexUsageMonitor.controlCookie", cookie);
        },
    });
    context.subscriptions.push(
        statusBar,
        vscode.commands.registerCommand("codexUsageMonitor.showDetails", async () => {
            if (panel) {
                panel.reveal();
                return;
            }
            panel = vscode.window.createWebviewPanel("codexUsageDetails", "Codex Usage Details", vscode.ViewColumn.One, {
                enableScripts: true,
                retainContextWhenHidden: true,
            });
            panel.webview.onDidReceiveMessage(async message => {
                const target = panel;
                if (!target) return;
                if (message.type === "subscribeCodexDashboard") {
                    monitor.subscribeDashboard(message.epoch, message.cursors, packet => panel?.webview.postMessage({ type: "codexDashboardLive", packet }));
                    return;
                }
                if (message.type === "getCodexDashboard") {
                    try {
                        target.webview.postMessage({ type: "codexDashboardResponse", requestId: message.requestId, response: await monitor.getDashboard() });
                    } catch (error) {
                        target.webview.postMessage({ type: "codexDashboardResponse", requestId: message.requestId, error: error.message || String(error), preparing: error.preparing });
                    }
                    return;
                }
                if (message.type === "codexUsageNavigate") {
                    if (!PAGE_ALLOWLIST[message.page]) return;
                    if (message.page !== "dashboard") monitor.unsubscribeDashboard();
                    currentPage = message.page;
                    target.title = PAGE_ALLOWLIST[currentPage].title;
                    target.webview.html = await detailsHtml(context, target.webview, currentPage);
                    return;
                }
                if (message.type === "codexUsageManageAction") {
                    try {
                        const action = MANAGEMENT_ACTION_ALLOWLIST.get(message.path);
                        if (!action) throw new Error("Management action is not allowed");
                        const payload = await controlRequestJson(action.url, { method: action.method, body: action.method === "POST" ? message.body || {} : undefined, timeoutMs: ACCOUNT_ACTION_TIMEOUT_MS });
                        target.webview.postMessage({ type: "codexUsageManageResult", requestId: message.requestId, payload });
                    } catch (error) {
                        target.webview.postMessage({ type: "codexUsageManageResult", requestId: message.requestId, error: error.message || String(error), details: error.details, decryptFailed: error.decryptFailed, status: error.statusCode });
                    }
                    return;
                }
                if (message.type === "codexUsageAccountAction") {
                    try {
                        const url = { create: ACCOUNT_CREATE_URL, switch: ACCOUNT_SWITCH_URL, rename: ACCOUNT_RENAME_URL, delete: ACCOUNT_DELETE_URL, login: CONTROL_LOGIN_URL, setup: CONTROL_SETUP_URL }[message.action];
                        if (!url) throw new Error("Unknown account action");
                        const payload = await controlRequestJson(url, { method: "POST", body: message.body || {}, timeoutMs: ACCOUNT_ACTION_TIMEOUT_MS });
                        target.webview.postMessage({ type: "codexUsageAccountAction", requestId: message.requestId, payload });
                    } catch (error) {
                        target.webview.postMessage({ type: "codexUsageAccountAction", requestId: message.requestId, error: error.message || String(error), details: error.details, status: error.statusCode });
                    }
                    return;
                }

            });
            panel.onDidDispose(() => {
                monitor.unsubscribeDashboard();
                panel = undefined;
            });
            const target = panel;
            const html = await detailsHtml(context, target.webview, currentPage);
            if (panel === target) target.webview.html = html;
        }),
        { dispose: () => monitor.dispose() },
    );
    monitor.start();
}

function deactivate() {}

module.exports = { activate, deactivate };
